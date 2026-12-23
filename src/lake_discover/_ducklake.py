"""DuckLake catalog reader (T4): the newest snapshot's tables, schema and live files from a local read-only DuckDB catalog.

A DuckLake catalog is a DuckDB database with the metadata tables of the DuckLake specification (format versions
1.0 and 1.1, schema ``main``). The optional ``ducklake`` extra (DuckDB) opens it read-only with extension
installation and loading, external access and writes disabled: nothing is downloaded or attached, no SQL from
the catalog runs (a view in place of a metadata table is refused) and no file is created or changed; the
``ducklake`` extension itself is never installed or loaded. Every row reaches this module through one
transaction of one connection, so tables, columns and files are one consistent view of the newest snapshot,
and the catalog and its sidecars are observed before and after the read. The connection never touches the path
others write to: the admitted catalog and write-ahead log are copied into a new private directory, the copy is
verified against the bytes read and the source against its size, time and inode before and after the copy, and
only the copy is opened, under the read-only guarantee. Data files are never opened.
Everything outside the documented subset fails closed: Parquet files below the data root with plain relative
paths, flat scalar columns, and no deletes, inlined data, partitions, encryption, column mappings or partial
files. Only fixed SQL statements run (the literals in ``read``: the specification's Get Current Snapshot, List
Schemas and List Tables queries); names from the caller or the catalog are bound as parameters.
"""

from __future__ import annotations

import asyncio
import errno
import fcntl
import fnmatch
import hashlib
import os
import re
import shutil
import stat
import tempfile
from pathlib import Path
from typing import Any

from lake_discover._progress import emit
from lake_discover._store import (
    CONTROL,
    NAME,
    PLAIN_NAME,
    SIGNED_NAME,
    Budget,
    BudgetExhausted,
    OperationFailed,
    _local_root,
    plan_root,
    safe_path,
    unbindable_name,
    validate_budget,
)

VERSIONS = ("1.0", "1.1")
SCHEMA = "main"  # the schema the extension creates its metadata tables in (its METADATA_CATALOG default)
CONFIG = {  # no extension is installed or loaded, no file beyond the catalog is reached, no secret is stored, nothing is written
    "autoinstall_known_extensions": False, "autoload_known_extensions": False, "enable_external_access": False,
    "allow_persistent_secrets": False,  # set when the catalog is opened: no stored secret is read from or written to ~/.duckdb
}
COLUMNS = {  # the metadata tables read and the columns the specification gives them; a catalog without one is not DuckLake 1.x
    "ducklake_metadata": ("key", "value", "scope", "scope_id"),
    "ducklake_snapshot": ("snapshot_id",),
    "ducklake_schema": ("schema_id", "schema_name", "path", "path_is_relative", "begin_snapshot", "end_snapshot"),
    "ducklake_table": ("table_id", "schema_id", "table_name", "path", "path_is_relative", "begin_snapshot", "end_snapshot"),
    "ducklake_column": ("column_id", "column_order", "column_name", "column_type", "nulls_allowed", "parent_column", "begin_snapshot", "end_snapshot"),
    "ducklake_data_file": ("data_file_id", "path", "path_is_relative", "file_format", "partition_id", "encryption_key", "mapping_id", "partial_max", "begin_snapshot", "end_snapshot"),
    "ducklake_delete_file": ("delete_file_id", "begin_snapshot", "end_snapshot"),
    "ducklake_inlined_data_tables": ("table_id",),
}
INLINED_DATA = re.compile(r"^ducklake_inlined_data_([0-9]+)_([0-9]+)$")  # the inlined data tables DuckDB creates, one per table and schema version
INLINED_DELETE = re.compile(r"^ducklake_inlined_delete_([0-9]+)$")  # its inlined deletion tables, one per table
INLINED_ANY = re.compile(r"^ducklake_inlined_(?!(?:data|delete)_[0-9])")  # any other inlined table: DuckDB names its own with the table id
INLINED_OURS = re.compile(r"^ducklake_inlined_(?:data|delete)_[0-9]")
DECIMAL = re.compile(r"^decimal\(([0-9]{1,2}),([0-9]{1,2})\)$")
SCALARS = {
    "boolean": "Boolean", "int8": "Integer", "int16": "Integer", "int32": "Integer", "int64": "Integer",
    "uint8": "Integer", "uint16": "Integer", "uint32": "Integer", "uint64": "Integer",
    "float32": "Float", "float64": "Float", "date": "Date", "time": "Time",
    "timestamp": "DateTime", "timestamptz": "DateTimeTz", "varchar": "String",
}


class Unsupported(Exception):
    """Outside the supported subset or contradicting the catalog; the finding is blocked with this reason."""


class Halted(Exception):
    """The catalog could not be read; the finding or search is incomplete (or blocked) with this reason."""

    def __init__(self, status: str, reason: str):
        super().__init__(reason)
        self.status, self.reason = status, reason


class NotRegular(Exception):
    """The catalog, its write-ahead log or another sidecar is a symbolic link or not a regular file: nothing is read."""

    def __init__(self, what: str):
        super().__init__(what)
        self.what = what


class Changed(Exception):
    """The admitted file is not the one observed, or changed while it was copied, or the copy does not read back."""

    def __init__(self, what: str, why: str):
        super().__init__(f"{what} {why}")
        self.what, self.why = what, why


class InUse(Exception):
    """Another process holds the catalog for writing: the shared record lock a second DuckDB reader takes is refused."""


class Abandoned(Exception):
    """The caller stopped waiting: the copy ends here and leaves nothing behind."""


class Failed(Exception):
    """DuckDB refused or could not read the catalog; its text may carry paths, so only the class is kept."""

    def __init__(self, stage: str, error: Exception):
        super().__init__(type(error).__name__)
        self.stage, self.kind, self.text = stage, type(error).__name__, str(error)

    def halted(self) -> tuple[str, str]:
        if self.stage != "open":
            return "incomplete", f"reading the catalog failed ({self.kind})"
        if "lock" in self.text.lower():
            return "incomplete", "the catalog is in use by another process: close its writer first"
        if "not a valid duckdb database" in self.text.lower():
            return "blocked", "format conflict: the catalog is not a DuckDB database file"
        return "incomplete", f"the catalog could not be opened ({self.kind})"


def shown(value: Any) -> str:
    """A name, type, number or path from the catalog for a reason: plain text as written, anything else withheld."""
    if type(value) is int:
        return str(value)
    if not isinstance(value, str):
        return "<name withheld>"
    segments = value.split("/")
    if len(segments) > 1:
        return "/".join(s if PLAIN_NAME.fullmatch(s) else "<name withheld>" for s in segments)
    return repr(value) if PLAIN_NAME.fullmatch(value) else "<name withheld>"


def map_datatype(kind: str) -> str | None:
    """O1 type mapping from a DuckLake column type (``int64``, ``decimal(12,2)``); ``None`` for 128-bit integers,
    other time and timestamp widths, binary, uuid, json, interval, nested, variant, geometry and anything else."""
    if kind in SCALARS:
        return SCALARS[kind]
    m = DECIMAL.fullmatch(kind)
    if m and 1 <= int(m[1]) <= 38 and int(m[2]) <= int(m[1]):
        return "Decimal"
    return None


def reader() -> Any:
    """The optional DuckDB module of the ``ducklake`` extra; a missing extra raises ImportError before any access."""
    try:
        import duckdb
    except ImportError:
        raise ImportError(
            'DuckLake needs the optional extra: uv sync --extra ducklake '
            '(or pip install "lake-discover[ducklake]")'
        ) from None
    return duckdb


def catalog_path(catalog: Any) -> Path:
    """A local catalog file as given: absolute or against the working directory, without symbolic links on the way."""
    if not isinstance(catalog, str) or not catalog:
        raise ValueError("catalog must be a local DuckDB file path")
    return _local_root(catalog if os.path.isabs(catalog) else os.path.join(os.getcwd(), catalog), what="catalog")


def _path_class(path: Any) -> str:
    """Why a path cannot be bound, as a category that never echoes the path."""
    if not isinstance(path, str):
        return "not a string"
    if not path:
        return "empty"
    if "\\" in path:
        return "backslash separator"
    if "%" in path:
        return "percent-encoded"
    if ":" in path:
        return "scheme or drive"
    if any(SIGNED_NAME.search(s) for s in path.split("/")):
        return "signed query string"
    if any(CONTROL.search(s) for s in path.split("/")):
        return "control characters"
    if any(s in ("", ".", "..") for s in path.split("/")):
        return "empty, current or parent directory segment"
    return "characters outside the plain alphabet"


def _relative(path: Any, what: str) -> str:
    """A stored relative path as plain slash-separated segments with a trailing slash; '' (a catalog migrated
    from 0.1) and './x/' are accepted, anything else that is not plain is rejected by category."""
    if not isinstance(path, str):
        raise Unsupported(f"{what} rejected (not a string)")
    text = path.removeprefix("./").removesuffix("/")
    if (text and not safe_path(text, directory=False)) or any(c in path for c in "%\\"):
        raise Unsupported(f"{what} rejected ({_path_class(path)}): only plain relative paths are supported")
    return text + "/" if text else ""


def _absolute(path: Any, what: str) -> str:
    """A stored absolute path as a plain local path with a trailing slash; a scheme, drive or encoded path is rejected."""
    if not isinstance(path, str) or not path.startswith("/") or not safe_path(path[1:].rstrip("/"), directory=False) or any(c in path for c in "%\\:"):
        raise Unsupported(f"{what} rejected ({_path_class(path)}): an absolute path must be a plain local path")
    return path if path.endswith("/") else path + "/"


class Locator:
    """Resolves the paths the catalog stores into paths relative to the data root."""

    def __init__(self, root: str):
        self.root = root.rstrip("/") or "/"
        self.prefix = self.root if self.root.endswith("/") else self.root + "/"

    def relative(self, chain: list[tuple[Any, Any]], *, directory: bool, what: str) -> str:
        """``chain`` holds the stored (path, path_is_relative) of the catalog's data path, the schema, the table
        and, for a file, the file, outermost first. A relative path hangs below its parent and an absolute one
        replaces it; the catalog's relative data path hangs below the data root. The result is a plain relative
        path below the root (a directory with a trailing slash, or ``.``) or Unsupported by category: the
        segments of a rejected path never enter a reason."""
        base: str | None = None  # the absolute path once one is known
        below: list[str] = []  # relative parts collected before that
        for path, is_relative in chain:
            if is_relative is True:
                part = _relative(path, what)
                if base is None:
                    below.append(part)
                else:
                    base += part
            elif is_relative is False:
                base = _absolute(path, what)
            else:
                raise Unsupported(f"{what} has no path_is_relative flag")
        real = os.path.realpath(base if base is not None else self.root + "/" + "".join(below))  # resolves links: a link out of the root lies outside it
        if real == self.root:
            rel = ""
        elif real.startswith(self.prefix):
            rel = real[len(self.prefix) :]
        else:
            raise Unsupported(f"{what} outside the data root (resolved from an {'absolute' if base is not None else 'relative'} path)")
        if not rel:
            if not directory:
                raise Unsupported(f"{what} is the data root itself: a file must lie below it")
            return "."
        if not safe_path(rel, directory=False) or any(c in rel for c in "%\\"):
            raise Unsupported(f"{what} rejected ({_path_class(rel)})")
        return rel + "/" if directory else rel


def _live(begin: Any, end: Any, snapshot: int, what: str) -> bool:
    """Whether a row with ``begin_snapshot``/``end_snapshot`` belongs to the snapshot, as the specification's queries filter."""
    if type(begin) is not int or (end is not None and type(end) is not int):
        raise Unsupported(f"format conflict: a begin or end snapshot of a {what} is not an integer")
    return begin <= snapshot and (end is None or end > snapshot)


def metadata(rows: list[tuple[Any, ...]]) -> dict[str, str]:
    """The global key/value pairs of ``ducklake_metadata``; schema and table settings are write-side options a
    reader of the file set does not need. A repeated global key is not one value."""
    tags: dict[str, str] = {}
    for key, value, scope, _ in rows:
        if scope is not None:
            continue
        if not isinstance(key, str) or not isinstance(value, str) or key in tags:
            raise Unsupported("format conflict: ducklake_metadata holds a non-string key or value or a repeated global key")
        tags[key] = value
    version = tags.get("version")
    if version not in VERSIONS:
        raise Unsupported(f"unsupported DuckLake format version {shown(version)}: supported are 1.0 and 1.1")
    if tags.get("encrypted") == "true":
        raise Unsupported("unsupported feature: the catalog encrypts its data files")
    if not isinstance(tags.get("data_path"), str) or not tags["data_path"]:
        raise Unsupported("format conflict: the catalog stores no data path")
    return tags


class View:
    """The catalog at its newest snapshot: the schemas and tables the specification's queries list for it."""

    def __init__(self, rows: dict[str, Any]):
        self.tags = metadata(rows["metadata"])
        latest = rows["snapshot"][0][0] if rows["snapshot"] else None
        if type(latest) is not int or latest < 0:
            raise Unsupported("the catalog has no snapshot: an empty DuckLake is not bound")
        self.snapshot = latest
        self.data_path: tuple[str, bool] = (self.tags["data_path"], not self.tags["data_path"].startswith("/"))
        schemas: dict[Any, tuple[str, Any, bool]] = {}
        for schema_id, name, path, flag, begin, end in rows["schema"]:
            if _live(begin, end, self.snapshot, "schema"):
                if schema_id in schemas:
                    raise Unsupported("table conflict: a schema id is live twice")
                schemas[schema_id] = (name, path, flag)
        self.tables: list[tuple[int, str, str, list[tuple[Any, Any]]]] = []  # (table id, schema name, table name, the stored paths down to the table)
        for table_id, schema_id, name, path, flag, begin, end in rows["table"]:
            if _live(begin, end, self.snapshot, "table"):
                if schema_id not in schemas:
                    raise Unsupported("table conflict: a table is live without its schema")
                self.tables.append((table_id, schemas[schema_id][0], name, [self.data_path, (schemas[schema_id][1], schemas[schema_id][2]), (path, flag)]))

    def select(self, schema: str, table: str) -> tuple[int, str, str, list[tuple[Any, Any]]]:
        """The one live table of that name in that schema; nothing else is chosen for the caller."""
        found = [t for t in self.tables if t[1] == schema and t[2] == table]
        if len(found) != 1:
            raise Unsupported(f"no table {shown(table)} in schema {shown(schema)} at snapshot {self.snapshot}")
        return found[0]


def columns(rows: list[tuple[Any, ...]], snapshot: int) -> list[dict[str, Any]]:
    """The live top-level columns of the table in column order; a nested column has no Ossie datatype."""
    out: list[tuple[int, dict[str, Any]]] = []
    ids: set[int] = set()
    orders: set[int] = set()
    names: set[str] = set()
    for column_id, order, name, kind, nullable, parent, begin, end in rows:
        if not _live(begin, end, snapshot, "column"):
            continue
        if parent is not None:
            raise Unsupported("schema conflict: the table has nested columns")
        if type(column_id) is not int or column_id in ids or type(order) is not int or order in orders:
            raise Unsupported("schema conflict: a column id or column order is not a unique integer")
        ids.add(column_id)
        orders.add(order)
        if not isinstance(name, str) or unbindable_name(name):
            raise Unsupported("schema conflict: a column name is empty, too long, carries control characters or a signature")
        if name.lower() in names:
            raise Unsupported(f"schema conflict: duplicate column {shown(name)}")
        names.add(name.lower())
        if not isinstance(kind, str) or type(nullable) is not bool:
            raise Unsupported("schema conflict: a column has no plain type or nulls flag")
        datatype = map_datatype(kind)
        if datatype is None:
            raise Unsupported(f"schema conflict: column {name!r} has type {shown(kind)}, which has no Ossie datatype")
        out.append((order, {"name": name, "physical": kind, "logical": None, "nullable": nullable, "datatype": datatype}))
    if not out:
        raise Unsupported("schema conflict: the table has no columns")
    return [field for _, field in sorted(out, key=lambda pair: pair[0])]


def check_inlined(rows: dict[str, Any], table_id: int) -> None:
    """Inlined data lives in the catalog itself, not in files below the root: a registration, a data table or a
    deletion table of this table blocks, and so does an inlined table of a shape this reader cannot attribute."""
    if rows["registered"]:
        raise Unsupported("unsupported feature: inlined data is not supported")
    for name in rows["inlined"]:
        data, delete = INLINED_DATA.fullmatch(name), INLINED_DELETE.fullmatch(name)
        if (data and int(data[1]) == table_id) or (delete and int(delete[1]) == table_id):
            raise Unsupported("unsupported feature: inlined data is not supported")
        if not data and not delete:
            raise Unsupported(f"unsupported feature: an inlined data table of an unknown name ({shown(name)}) is not supported")


def files(rows: list[tuple[Any, ...]], snapshot: int, locator: Locator, chain: list[tuple[Any, Any]], table_path: str) -> list[str]:
    """The live data files of the table at the snapshot, resolved below the root and below the table's path; a
    file the snapshot has ended is not live, whatever still lies on disk."""
    live: dict[str, None] = {}
    for _, path, flag, file_format, partition_id, encryption_key, mapping_id, partial_max, begin, end in rows:
        if not _live(begin, end, snapshot, "data file"):
            continue
        if file_format is not None and (not isinstance(file_format, str) or file_format.lower() != "parquet"):
            raise Unsupported(f"unsupported data format {shown(file_format)}: only Parquet data files are supported")
        for value, feature in ((partition_id, "partitioned data files"), (encryption_key, "encrypted data files"), (mapping_id, "column name mappings"), (partial_max, "partial data files")):
            if value is not None:
                raise Unsupported(f"unsupported feature on a data file: {feature} are not supported")
        rel = locator.relative([*chain, (path, flag)], directory=False, what="data file")
        base = "" if table_path == "." else table_path
        if not rel.startswith(base):
            raise Unsupported("table conflict: a data file lies outside the table's data path")
        if rel in live:
            raise Unsupported(f"table conflict: {shown(rel)} is live twice")
        live[rel] = None
    if not live:
        raise Unsupported("the table has no active file: an empty table is not bound")
    return sorted(live)


def read(path: str, want: tuple[str, str] | None, live: dict[str, Any]) -> dict[str, Any]:
    """One worker thread: the catalog read-only, every row of one transaction, then closed. ``want`` (schema,
    table) adds the tables of that one table; ``live`` receives the connection for ``interrupt`` from a caller
    that stops waiting. Raises Unsupported (blocked) or Failed (incomplete); DuckDB's own text never leaves."""
    duckdb = reader()
    try:
        con = live["connection"] = duckdb.connect(path, read_only=True, config=CONFIG)
    except duckdb.Error as e:
        raise Failed("open", e) from e
    try:
        if live.get("abandoned"):  # the caller stopped waiting before the connection existed: nothing is read
            return {}
        con.execute("BEGIN TRANSACTION")
        # the system functions are named with their catalog: a macro stored in the catalog shadows an unqualified name
        # (``max``, ``current_database``, ``duckdb_columns``) and would run its SQL in place of the function
        names = {r[0] for r in con.execute("SELECT table_name FROM system.main.duckdb_tables() WHERE schema_name = 'main' AND database_name = system.main.current_database()").fetchall()}
        views = {r[0] for r in con.execute("SELECT view_name FROM system.main.duckdb_views() WHERE schema_name = 'main' AND database_name = system.main.current_database() AND NOT internal").fetchall()}
        present: dict[str, set[str]] = {}
        generated: set[str] = set()
        for table, column, is_generated in con.execute("SELECT table_name, column_name, is_generated FROM system.main.duckdb_columns() WHERE schema_name = 'main' AND database_name = system.main.current_database()").fetchall():
            present.setdefault(table, set()).add(column)
            if is_generated:
                generated.add(table)
        for table, needed in COLUMNS.items():
            if table not in names:
                raise Unsupported(f"format conflict: not a DuckLake catalog: {table} is {'a view, not a table' if table in views else 'missing'} in schema {SCHEMA}")
            missing = [c for c in needed if c not in present.get(table, ())]
            if missing:
                raise Unsupported(f"format conflict: {table} has no column {missing[0]}: not a DuckLake 1.x catalog")
            if table in generated:  # D4: a generated column runs SQL stored in the catalog whenever the table is read
                raise Unsupported(f"format conflict: {table} has a generated column: its stored SQL would run when the table is read")
        rows: dict[str, Any] = {
            "metadata": con.execute("SELECT key, value, scope, scope_id FROM main.ducklake_metadata").fetchall(),
            "snapshot": con.execute("SELECT system.main.max(snapshot_id) FROM main.ducklake_snapshot").fetchall(),
            "schema": con.execute("SELECT schema_id, schema_name, path, path_is_relative, begin_snapshot, end_snapshot FROM main.ducklake_schema").fetchall(),
            "table": con.execute("SELECT table_id, schema_id, table_name, path, path_is_relative, begin_snapshot, end_snapshot FROM main.ducklake_table").fetchall(),
        }
        if want is not None:  # the tables of the one selected table, by its id
            table_id = View(rows).select(*want)[0]
            rows["column"] = con.execute("SELECT column_id, column_order, column_name, column_type, nulls_allowed, parent_column, begin_snapshot, end_snapshot FROM main.ducklake_column WHERE table_id = ?", [table_id]).fetchall()
            rows["file"] = con.execute("SELECT data_file_id, path, path_is_relative, file_format, partition_id, encryption_key, mapping_id, partial_max, begin_snapshot, end_snapshot FROM main.ducklake_data_file WHERE table_id = ?", [table_id]).fetchall()
            rows["delete"] = con.execute("SELECT delete_file_id, begin_snapshot, end_snapshot FROM main.ducklake_delete_file WHERE table_id = ?", [table_id]).fetchall()
            rows["registered"] = con.execute("SELECT table_name FROM main.ducklake_inlined_data_tables WHERE table_id = ?", [table_id]).fetchall()
        rows["inlined"] = sorted(n for n in names if n != "ducklake_inlined_data_tables" and (INLINED_OURS.match(n) or INLINED_ANY.match(n)))
        con.execute("ROLLBACK")
    except duckdb.Error as e:
        raise Failed("read", e) from e
    finally:
        live["closed"] = True
        con.close()
    return rows


CHUNK = 1 << 20
PRIVATE = "lake-discover-ducklake-"  # the prefix of the private directory a copy lives in, under the system's temporary directory


def _copy_file(source: Path, target: Path, admitted: tuple[int, int], what: str, lock: bool, live: dict[str, Any]) -> None:
    """One admitted regular file into the private directory, as read-only as the original is for this process.
    The source is opened read-only and without following links; the catalog takes the shared record lock a
    second DuckDB reader would take, so a writer holding it is refused and none starts writing during the copy.
    A file that is not the admitted one before the copy (size, modification time), one that is not the file read
    after it (inode, size, time, still a regular file at that name) or a copy that does not read back as the bytes
    read is Changed; the admitted size is the byte count the copy must have."""
    try:
        fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)  # a named pipe swapped in after the observation opens at once instead of waiting for a writer, and fstat refuses it below; a regular file reads the same
    except OSError as e:
        if e.errno == errno.ELOOP:
            raise NotRegular(what) from e
        if e.errno == errno.ENOENT:
            raise Changed(what, "is no longer there") from e
        raise
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode):
            raise NotRegular(what)
        if (opened.st_size, opened.st_mtime_ns) != admitted:
            raise Changed(what, "is not the file that was observed")
        if lock:
            try:
                fcntl.lockf(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except OSError as e:
                raise InUse from e
        out = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
        try:
            digest, total = hashlib.sha256(), 0
            while chunk := os.read(fd, CHUNK):
                if live.get("abandoned"):
                    raise Abandoned
                written = 0
                while written < len(chunk):
                    written += os.write(out, chunk[written:])
                digest.update(chunk)
                total += len(chunk)
        finally:
            os.close(out)
        after = os.fstat(fd)
    finally:
        os.close(fd)
    _verify(source, target, admitted, (opened.st_dev, opened.st_ino), after, total, digest, what)


def _verify(source: Path, target: Path, admitted: tuple[int, int], identity: tuple[int, int], after: os.stat_result, total: int, digest: Any, what: str) -> None:
    """After the copy: the source still names the regular file that was read, with the admitted size and time; the
    copy reads back as exactly the bytes that were read."""
    named = os.stat(source, follow_symlinks=False)
    if not stat.S_ISREG(named.st_mode) or (named.st_dev, named.st_ino, named.st_size, named.st_mtime_ns) != (*identity, after.st_size, after.st_mtime_ns):
        raise Changed(what, "is no longer the file that was copied")
    if total != admitted[0] or (after.st_size, after.st_mtime_ns) != admitted:
        raise Changed(what, "changed while it was copied")
    copied, size = hashlib.sha256(), 0
    with open(target, "rb") as handle:
        for chunk in iter(lambda: handle.read(CHUNK), b""):
            copied.update(chunk)
            size += len(chunk)
    if copied.digest() != digest.digest() or size != total:
        raise Changed(f"the private copy of {what}", "does not read back as the bytes copied")


def copied_name(catalog: Path, name: str) -> bool:
    """D4: of everything named like the catalog only the catalog and its write-ahead log travel into the private copy;
    the other sidecars are observed (a change is incomplete) but never copied and never charged."""
    return name in (catalog.name, catalog.name + ".wal")


def copy(catalog: Path, admitted: dict[str, tuple[int, int] | None], live: dict[str, Any]) -> Path:
    """One worker thread: the admitted regular files (the catalog and its write-ahead log; directory sidecars stay
    where they are) copied into a new private directory. Returns it; ``live["private"]`` names it from the moment it
    exists so the caller can remove it. Nothing is left behind: an abandoned or failed copy removes it itself."""
    private = Path(tempfile.mkdtemp(prefix=PRIVATE))
    live["private"] = private
    try:
        if live.get("abandoned"):
            raise Abandoned
        for name, entry in admitted.items():
            if entry is not None and copied_name(catalog, name):
                _copy_file(catalog.parent / name, private / name, entry, "the catalog" if name == catalog.name else "the write-ahead log", name == catalog.name, live)
        if live.get("abandoned"):  # the caller stopped waiting meanwhile: a copy nobody reads is removed here, not left behind
            raise Abandoned
        return private
    except BaseException:
        shutil.rmtree(private, ignore_errors=True)
        raise


def _discard(live: dict[str, Any]) -> None:
    """The private directory of a copy nobody will read, when the copy may have ended already."""
    if "private" in live:
        shutil.rmtree(live["private"], ignore_errors=True)


async def _observe(catalog: Path) -> dict[str, tuple[int, int] | None]:
    """The catalog and its sidecars (``name.wal``, ``name.tmp/``) as its directory shows them: (size, mtime) per file.
    Nothing is followed: the catalog and its write-ahead log must be regular files, any other sidecar a regular
    file or a directory, and a symbolic link or special file anywhere is refused before a byte is charged."""
    entries: dict[str, tuple[int, int] | None] = {}
    wal = catalog.parent / (catalog.name + ".wal")  # the path DuckDB itself asks for
    try:
        wal_id = (lambda info: (info.st_dev, info.st_ino))(os.stat(wal, follow_symlinks=False))
    except FileNotFoundError:
        wal_id = None
    with os.scandir(catalog.parent) as children:
        for child in children:
            if child.name == catalog.name or child.name.startswith(catalog.name + "."):
                info = child.stat(follow_symlinks=False)
                regular, directory = stat.S_ISREG(info.st_mode), stat.S_ISDIR(info.st_mode)
                # a case-insensitive file system lists NAME.WAL for the file that NAME.wal names: what the path of the log
                # resolves to, without following a link, is the log, whatever the listing spells; on a case-sensitive one
                # NAME.WAL is another file
                is_wal = child.name == catalog.name + ".wal" or (wal_id is not None and child.name.casefold() == wal.name.casefold() and (info.st_dev, info.st_ino) == wal_id)
                key = wal.name if is_wal else child.name
                what = "the catalog" if child.name == catalog.name else "the write-ahead log" if is_wal else "a sidecar of the catalog"
                if stat.S_ISLNK(info.st_mode) or not (regular or directory) or (what != "a sidecar of the catalog" and not regular):
                    raise NotRegular(what)
                entries[key] = None if directory else (info.st_size, info.st_mtime_ns)
    if catalog.name not in entries:
        raise FileNotFoundError(catalog.name)
    return entries


async def consistent(catalog: Path, budget: Budget, limits: dict[str, Any], want: tuple[str, str] | None) -> dict[str, Any]:
    """The rows of one read of the local catalog: the catalog and its sidecars are observed before it (their size
    must fit ``max_metadata_bytes``, or nothing is read) and again after it, so a catalog that changed meanwhile is
    incomplete. The admitted bytes are copied once, into a private directory, and only that copy is opened: a
    catalog that is not the observed file by then, or changes during the copy, is incomplete (a link swapped in:
    blocked) without a connection. Raises Halted; the copy and the read are two budgeted operations, the copy
    charges the admitted bytes, the read of the private copy none of the source."""
    try:
        before = await budget.run(_observe, catalog)
    except NotRegular as e:
        raise Halted("blocked", f"format conflict: {e.what} is not a regular file (a symbolic link, a directory or a special file): nothing is read") from e
    except OperationFailed as e:
        raise Halted("incomplete", f"the catalog cannot be observed ({e.status}): {e.message}") from e
    size = sum(entry[0] for name, entry in before.items() if entry is not None and copied_name(catalog, name))
    if size > limits["max_metadata_bytes"]:
        raise Halted("incomplete", f"metadata budget {limits['max_metadata_bytes']} exhausted before the catalog was read: {size} bytes")
    live: dict[str, Any] = {}
    copied = False
    try:
        private = await budget.run(lambda: asyncio.to_thread(copy, catalog, before, live), charge=size)  # the admitted bytes, read once from the source
        copied = True
    except BudgetExhausted as e:
        raise Halted("incomplete", f"budget exhausted before the catalog could be copied: {e}") from e
    except OperationFailed as e:
        raise Halted("incomplete", f"copying the catalog failed ({e.status}): {e.message}") from e
    except NotRegular as e:
        raise Halted("blocked", f"format conflict: {e.what} is not a regular file (a symbolic link, a directory or a special file): nothing is read") from e
    except InUse:
        raise Halted("incomplete", "the catalog is in use by another process: close its writer first") from None
    except Changed as e:
        raise Halted("incomplete", f"the catalog changed before it could be read: {e.what} {e.why}") from e
    finally:
        if not copied:  # refused, failed or stopped waiting: the copy ends as soon as it notices and leaves nothing behind
            live["abandoned"] = True
            _discard(live)
    try:
        rows = await budget.run(lambda: asyncio.to_thread(read, str(private / catalog.name), want, live))
    except BudgetExhausted as e:
        raise Halted("incomplete", f"budget exhausted before the catalog could be read: {e}") from e
    except OperationFailed as e:
        raise Halted("incomplete", f"reading the catalog failed ({e.status}): {e.message}") from e
    except Failed as e:
        raise Halted(*e.halted()) from e
    except Unsupported as e:
        raise Halted("blocked", str(e)) from e
    finally:
        if not live.get("closed"):  # the caller stopped waiting: the thread reads nothing more than it must
            live["abandoned"] = True
            if "connection" in live:
                live["connection"].interrupt()
        shutil.rmtree(live["private"], ignore_errors=True)  # the private copy has served its one read
    try:
        after = await budget.run(_observe, catalog)
    except NotRegular as e:  # swapped for a link while it was read: what was read is no longer what the directory names
        raise Halted("incomplete", f"the catalog changed during the inspection: {e.what} is now a symbolic link or not a regular file") from e
    except BudgetExhausted as e:
        raise Halted("incomplete", f"budget exhausted before the catalog could be observed again: {e}") from e
    except OperationFailed as e:
        raise Halted("incomplete", f"the catalog cannot be observed again ({e.status}): {e.message}") from e
    if after != before:
        raise Halted("incomplete", "the catalog changed during the inspection: its size, modification time or sidecars differ from before the read")
    return rows


def _match(locator: Locator, schema: Any, table: Any, chain: list[tuple[Any, Any]], evidence: list[str]) -> tuple[dict[str, Any], bool]:
    """One live table as a search match and whether a name of it was withheld: a data path that cannot be resolved
    below the root is blocked by category, and a schema or table name outside the identifier alphabet (terminal
    controls included) is never shown: it is omitted, counted and blocks the match."""
    reasons: list[str] = []  # a blocked match carries its reasons; a candidate the catalog line it was read from
    data_path = "."
    try:
        data_path = locator.relative(chain, directory=True, what="table data path")
    except Unsupported as e:
        reasons.append(str(e))
    shown: dict[str, Any] = {}
    withheld = False
    for label, value in (("schema", schema), ("table", table)):
        if isinstance(value, str) and NAME.fullmatch(value):
            shown[label] = value
        else:
            withheld = True
            reasons.append(f"the {label} name is outside the identifier alphabet and is withheld")
    return {"path": data_path, "kind": "ducklake", "status": "blocked" if reasons else "candidate", "schema": shown.get("schema"), "table": shown.get("table"), "evidence": reasons or evidence}, withheld


async def search(root: str, catalog: Any, *, name: str | None, max_metadata_bytes: int, **connection_and_limits: Any) -> dict[str, Any]:
    """F1 for a DuckLake catalog: the live tables of its newest snapshot, by name glob; the root is never listed."""
    path = catalog_path(catalog)
    reader()
    if type(max_metadata_bytes) is not int or max_metadata_bytes < 1:
        raise ValueError("max_metadata_bytes must be an integer >= 1")
    limits = {key: connection_and_limits[key] for key in ("max_calls", "max_depth", "deadline_s", "call_timeout_s", "concurrency")}
    validate_budget(**limits)
    spec = plan_root(root, **{k: v for k, v in connection_and_limits.items() if k not in limits})
    if spec.local is None:
        raise ValueError("a DuckLake catalog needs a local root: its data files are resolved below the root")
    budget = Budget(limits["max_calls"], limits["deadline_s"], limits["call_timeout_s"])
    out: dict[str, Any] = {"version": 1, "type": "search", "root": spec.root, "catalog": str(path), "snapshot_id": None, "unvisited": [], "matches": []}
    try:
        rows = await consistent(path, budget, limits | {"max_metadata_bytes": max_metadata_bytes}, None)
        view = View(rows)
        emit("catalog", snapshot=view.snapshot, tables=len(view.tables), calls=budget.calls)
        locator, matches, withheld = Locator(spec.root), [], 0
        for _, schema, table, chain in view.tables:
            if name is None or (isinstance(table, str) and fnmatch.fnmatchcase(table, name)):
                match, omitted = _match(locator, schema, table, chain, [f"catalog format version {view.tags['version']}, snapshot {view.snapshot}"])
                matches.append(match)
                withheld += omitted
    except Halted as h:
        return out | {"status": "incomplete", "reason": h.reason, "used": budget.used()}
    except Unsupported as e:
        return out | {"status": "incomplete", "reason": str(e), "used": budget.used()}
    if withheld:  # a name the document cannot show is a coverage gap, like a listing name that cannot be represented
        return out | {"snapshot_id": view.snapshot, "status": "incomplete", "reason": f"{withheld} table name(s) outside the identifier alphabet are withheld; the search is incomplete", "used": budget.used(), "matches": matches}
    return out | {"snapshot_id": view.snapshot, "status": "complete", "reason": None, "used": budget.used(), "matches": matches}


async def bind(catalog: Path, root: str, schema: str, table: str, budget: Budget, limits: dict[str, Any]) -> tuple[str, list[str], list[dict[str, Any]], dict[str, Any]]:
    """T4 and T5 for one table: (data path, files, fields, binding) from one consistent read of the catalog."""
    rows = await consistent(catalog, budget, limits, (schema, table))
    view = View(rows)
    table_id, _, _, chain = view.select(schema, table)
    data_path = Locator(root).relative(chain, directory=True, what="table data path")
    for _, begin, end in rows["delete"]:
        if _live(begin, end, view.snapshot, "delete file"):
            raise Unsupported("unsupported feature: delete files are not supported")
    check_inlined(rows, table_id)
    emit("catalog", snapshot=view.snapshot, tables=1, calls=budget.calls)
    return data_path, files(rows["file"], view.snapshot, Locator(root), chain, data_path), columns(rows["column"], view.snapshot), {
        "format": "ducklake", "path": data_path, "schema": schema, "table": table, "table_id": table_id, "snapshot_id": view.snapshot,
    }
