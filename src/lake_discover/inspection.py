"""Inspection v1 (`inspect`): re-list the one chosen path and read only Parquet footer ranges (I1–I4).

The way from the root is listed again under the scan rules before anything is read; a
marker or a changed layout blocks. Per selected file exactly three ranges are read
(magic, trailer, declared footer); the optional decoder only ever sees those bytes.
A group of Parquet files (v2) is a dataset only when the footers read are compatible: the union of
their columns, with the number of files that miss each; a selection by file name and a sample read
fewer files than the folder holds. A Delta table (v2) comes from its log alone, an Iceberg table from the metadata file the
caller confirmed, and a DuckLake table from a local catalog that is read read-only.
"""

from __future__ import annotations

import datetime as dt
import fnmatch
import json
import os
import re
import struct
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from lake_discover import _delta, _ducklake, _iceberg
from lake_discover._progress import emit
from lake_discover._store import (
    DEFAULT_MAX_METADATA_BYTES,
    GUID,
    LIMITS,
    NAME,
    PLAIN_NAME,
    Budget,
    BudgetExhausted,
    OperationFailed,
    decimal_capacity,
    lsd,
    plan_root,
    pooled,
    ranged,
    representable,
    safe_path,
    unbindable_name,
    validate_budget,
)
from lake_discover.documents import _pairs, exact_keys, expect, string_list
from lake_discover.inventory import (
    HIVE_SEGMENT,
    MARKER_DIRS,
    SIDECARS,
    TABLE_KINDS,
    _unwrap,
    base_name,
    check_connection,
    check_root,
    classify,
    is_ducklake_file,
    is_parquet,
    name_families,
    select_candidate,
    validate_inventory,
)

MAGIC = b"PAR1"
DEFAULT_MAX_FOOTER_BYTES = 16777216
TABLES = ("delta", "iceberg", "ducklake")  # the table kinds: their files come from metadata, never from a footer
TABLE_TYPES = {"delta": _delta, "iceberg": _iceberg, "ducklake": _ducklake}  # where a table kind maps its column types
FINDING_KEYS = (
    "version", "type", "generated", "root", "connection", "path", "kind", "name",
    "status", "reason", "budget", "used", "partition_keys", "files", "fields",
)
FIELD_KEYS = ("name", "physical", "logical", "nullable", "datatype")
MAX_SAMPLE = 1000
UNIT = {"milliseconds": "MILLIS", "microseconds": "MICROS", "nanoseconds": "NANOS"}
PLAIN = {"BOOLEAN": "Boolean", "INT32": "Integer", "INT64": "Integer", "FLOAT": "Float", "DOUBLE": "Float"}
ANNOTATED = {"STRING": "String", "DECIMAL": "Decimal", "INTEGER": "Integer", "DATE": "Date", "TIME": "Time"}
LOGICAL = re.compile(r"^([A-Z0-9_]+)(?:\((.*)\))?$")
PHYSICAL = re.compile(r"^(?:INT32|INT64|INT96|BOOLEAN|FLOAT|DOUBLE|BYTE_ARRAY)$|^FIXED_LEN_BYTE_ARRAY\([1-9][0-9]{0,9}\)$")
LISTING_NAME = PLAIN_NAME  # a plain name; anything else is withheld from reasons
TYPE_LOGICAL = re.compile(r"^[A-Z][A-Z0-9_]*(?:\([A-Za-z0-9_=,.\-]*\))?$")  # an annotation as a footer reports it; only what a type name may hold


class _Halt(Exception):
    """The first hindering observation ends the inspection with this status and safe reason."""

    def __init__(self, status: str, reason: str, conflicts: list[dict[str, Any]] | None = None):
        super().__init__(reason)
        self.status, self.reason, self.conflicts = status, reason, conflicts or []


def map_datatype(physical: str, logical: str | None) -> str | None:
    """O1 type mapping from exact Parquet notation; ``None`` when the combination cannot be released.

    Both types must be written in full canonical syntax (``FIXED_LEN_BYTE_ARRAY(6)``, never
    ``FIXED_LEN_BYTE_ARRAY(6`` or ``DECIMAL(12,2,3)``). The logical annotation has priority but
    must fit the physical type as the Parquet format prescribes it (DATE on INT32, INTEGER widths
    8/16/32 on INT32 and 64 on INT64, decimal precision within the physical capacity, TIME unit
    against the physical type). A pure string function: export re-validates findings with it.
    """
    if not PHYSICAL.fullmatch(physical):
        return None
    base = physical.split("(")[0]
    if logical is None:
        return PLAIN.get(base)
    m = LOGICAL.fullmatch(logical)
    if not m:
        return None
    kind, argstr = m.group(1), m.group(2) or ""
    args = argstr.split(",") if argstr else []
    numeric = [int(a) if a.isdecimal() else None for a in args]
    if kind == "DECIMAL":
        capacity = decimal_capacity(physical)  # None for BYTE_ARRAY: no cap
        if len(args) != 2 or not all(a.isdecimal() for a in args):
            return None
        precision, scale = int(args[0]), int(args[1])
        if capacity == 0 or precision < 1 or not 0 <= scale <= precision:
            return None
        return "Decimal" if capacity is None or precision <= capacity else None
    widths = {"INT32": (8, 16, 32), "INT64": (64,)}
    units = {"INT32": ("unit=MILLIS",), "INT64": ("unit=MICROS", "unit=NANOS")}
    units_any = ("unit=MILLIS", "unit=MICROS", "unit=NANOS")
    flags = ("isAdjustedToUTC=true", "isAdjustedToUTC=false")
    fits = {
        "STRING": base == "BYTE_ARRAY",
        "INTEGER": len(args) == 2 and args[1] in ("true", "false") and numeric[0] in widths.get(base, ()),
        "DATE": base == "INT32" and not args,
        "TIME": len(args) == 2 and args[0] in flags and args[1] in units.get(base, ()),
        "TIMESTAMP": base == "INT64" and len(args) == 2 and args[0] in flags and args[1] in units_any,
    }.get(kind, False)
    if not fits:
        return None
    if kind == "TIMESTAMP":
        return "DateTimeTz" if args[0] == "isAdjustedToUTC=true" else "DateTime"
    return ANNOTATED[kind]


def withheld(name: str) -> str:
    """A plain listing name as a quoted string; anything else (a signed URL, control characters,
    separators) is withheld so that it never reaches a persisted reason or stderr."""
    return repr(name) if LISTING_NAME.fullmatch(name) else "<name withheld>"


def shown(path: str) -> str:
    """A listing-derived path for a reason: every segment outside the plain-name alphabet is withheld."""
    if path in ("", "."):
        return path
    return "/".join(s if not s or LISTING_NAME.fullmatch(s) else "<name withheld>" for s in path.split("/"))


def _logical(lt: Any) -> str | None:
    """Parquet notation with parameters from the decoder's logical type, or None."""
    if lt is None:
        return None
    try:
        d = json.loads(lt.to_json())
    except ValueError as e:
        raise _Halt("blocked", "format conflict: a logical type annotation is not readable") from e
    flag = lambda k: str(d[k]).lower()  # noqa: E731
    return {
        "None": lambda: None,
        "Decimal": lambda: f"DECIMAL({d['precision']},{d['scale']})",
        "String": lambda: "STRING",
        "Int": lambda: f"INTEGER({d['bitWidth']},{flag('isSigned')})",  # PyArrow reports the INTEGER annotation under "Int"
        "Date": lambda: "DATE",
        "Time": lambda: f"TIME(isAdjustedToUTC={flag('isAdjustedToUTC')},unit={UNIT[d['timeUnit']]})",
        "Timestamp": lambda: f"TIMESTAMP(isAdjustedToUTC={flag('isAdjustedToUTC')},unit={UNIT[d['timeUnit']]})",
    }.get(d["Type"], lambda: d["Type"].upper())()


def _empty(meta: Any, column: int) -> bool | None:
    """E1: True when the footer statistics of every row group show that all values of the column are null
    (``null_count == num_values``; ``num_values`` counts the nulls), False when one shows a value, None when
    a statistic is missing or the file has no row group. Only the footer is read, never a row."""
    if meta.num_row_groups == 0:
        return None
    empty = True
    for g in range(meta.num_row_groups):
        chunk = meta.row_group(g).column(column)
        stats = chunk.statistics
        if stats is None or not stats.has_null_count:
            return None
        empty = empty and stats.null_count == chunk.num_values
    return empty


def _decoder() -> Callable[..., list[dict[str, Any]]]:
    """The optional footer decoder: PyArrow on an isolated in-memory buffer, never on a store or path.
    Each field also carries ``empty`` (E1): True, False, or None when the footer has no statistic. With ``empties``
    (a Parquet group) a column that is empty and has no Ossie mapping is returned with ``datatype`` None, since
    its type says nothing (E3); a column with values or no statistic and no mapping blocks as everywhere."""
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        raise ImportError(
            'Parquet inspection needs the optional extra: uv sync --extra parquet '
            '(or pip install "lake-discover[parquet]")'
        ) from None

    def read(buffer: bytes, partition_keys: list[str], empties: bool = False) -> list[dict[str, Any]]:
        try:
            meta = pq.ParquetFile(pa.BufferReader(buffer)).metadata
            schema = meta.schema
        except Exception as e:  # ArrowInvalid, NotImplemented, OSError: damaged, truncated or encrypted
            raise _Halt("blocked", f"format conflict: the footer is not decodable ({type(e).__name__})") from e
        if len(schema) == 0:
            raise _Halt("blocked", "schema conflict: the footer declares no columns")
        fields: list[dict[str, Any]] = []
        seen = {k.lower() for k in partition_keys}
        for i in range(len(schema)):
            c = schema.column(i)
            plain = repr(c.name) if PLAIN_NAME.fullmatch(c.name) else f"column {i + 1}"  # only a plain name reaches a reason
            if c.name != c.path:
                raise _Halt("blocked", f"schema conflict: nested {plain}")
            if c.max_repetition_level > 0:
                raise _Halt("blocked", f"schema conflict: repeated {plain}")
            problem = unbindable_name(c.name)
            if problem:
                raise _Halt("blocked", f"name conflict: column {i + 1} {problem}")
            if c.name.lower() in seen:
                raise _Halt("blocked", f"name conflict: column {plain} collides with another column or a partition key")
            seen.add(c.name.lower())
            physical = c.physical_type + (f"({c.length})" if c.physical_type == "FIXED_LEN_BYTE_ARRAY" else "")
            logical = _logical(c.logical_type)
            datatype, empty = map_datatype(physical, logical), _empty(meta, i)
            if datatype is None and not (empties and empty is True):  # E1: where emptiness is read, a column without a single value needs no mapping
                raise _Halt("blocked", f"schema conflict: column {plain} has type {physical} {logical or 'without annotation'}, which has no Ossie datatype")
            fields.append({"name": c.name, "physical": physical, "logical": logical, "nullable": c.max_definition_level > 0, "datatype": datatype, "empty": empty})
        return fields

    return read


def _checkpoint_decoder() -> Callable[[bytes], dict[str, list[dict[str, Any]]]]:
    """The classic checkpoint decoder: PyArrow on an isolated in-memory buffer, each column as its rows."""
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        raise ImportError(
            'Delta checkpoints are Parquet and need the optional extra: uv sync --extra parquet '
            '(or pip install "lake-discover[parquet]")'
        ) from None

    def read(buffer: bytes) -> dict[str, list[dict[str, Any]]]:
        table = pq.ParquetFile(pa.BufferReader(buffer)).read()
        return {name: [row for row in table.column(name).to_pylist() if row is not None] for name in table.column_names}

    return read


async def _list(store: Any, prefix: str, rel: str, budget: Budget, local: Path | None, depth: int, max_depth: int) -> tuple[list[dict[str, Any]], list[str]]:
    if depth > max_depth:
        raise _Halt("incomplete", f"depth budget {max_depth} reached at {shown(rel) or '.'}; the selection lies deeper")
    try:
        objs, dirs = await budget.run(lsd, store, prefix)
    except BudgetExhausted as e:
        raise _Halt("incomplete", f"budget exhausted before {shown(rel) or '.'} could be listed: {e}") from e
    except OperationFailed as e:
        raise _Halt("incomplete", f"listing {shown(rel) or '.'} failed ({e.status}): {e.message}") from e
    objs, dirs, dropped = representable(objs, dirs, prefix, local)
    if dropped:
        raise _Halt("incomplete", f"{dropped} child name(s) at {shown(rel) or '.'} are not safely representable or symlinks; the selection cannot be verified")
    return objs, dirs


async def _way(store: Any, directories: list[str], budget: Budget, max_depth: int, local: Path | None) -> tuple[str, str]:
    """List the root and every ancestor on the way under S1/S2; returns (store prefix, root-relative path) of the last one.

    ``directories`` are the directory segments from the root down to (and including) the
    directory that holds the selection. Any table evidence on the way — a marker directory, two
    markers, a direct ``*.metadata.json`` — blocks, whether or not a confirmation would be needed.
    """
    prefix, rel = "", ""
    for depth, segment in enumerate(directories):  # the ancestor at ``rel`` (the root first) holds ``segment"
        objs, dirs = await _list(store, prefix, rel, budget, local, depth, max_depth)
        emit("way", step=depth + 1, total=len(directories) + 1, calls=budget.calls)
        kind, _, evidence, _, _, expand = classify([o["name"] for o in objs], dirs)
        if kind in TABLE_KINDS:
            raise _Halt("blocked", f"marker found on the way at {shown(rel) or '.'}: {evidence[0]}")
        if segment + "/" not in dirs:
            raise _Halt("incomplete", f"source missing: {shown(rel + segment)}/ is no longer a directory below the root")
        if not expand:
            raise _Halt("blocked", f"layout conflict on the way at {shown(rel) or '.'}: it is now {kind}")
        prefix, rel = prefix + segment + "/", rel + segment + "/"
    return prefix, rel


async def _walk(store: Any, directories: list[str], budget: Budget, max_depth: int, local: Path | None, *, marker: str | None = None) -> tuple[str, list[dict[str, Any]], list[str]]:
    """The way (see ``_way``) and then the selection directory itself; returns its listing.

    "marker`` is the one table marker the selection is expected to hold (``delta``: its own
    ``_delta_log/``; ``iceberg``: ``metadata/`` or a direct ``*.metadata.json``): any other table
    evidence there blocks, and so does its absence.
    """
    prefix, rel = await _way(store, directories, budget, max_depth, local)
    objs, dirs = await _list(store, prefix, rel, budget, local, len(directories), max_depth)
    kind, _, evidence, _, _, _ = classify([o["name"] for o in objs], dirs)
    if marker and kind == marker:
        return rel, objs, dirs
    if kind in TABLE_KINDS:
        raise _Halt("blocked", f"marker found at {shown(rel) or '.'}: {evidence[0]}")
    if marker:
        name = "a Delta" if marker == "delta" else "an Iceberg"
        raise _Halt("blocked", f"layout conflict at {shown(rel) or '.'}: the selection is now {kind}, not {name} table")
    return rel, objs, dirs


async def _enumerate(store: Any, rel: str, root_depth: int, objs: list[dict[str, Any]], dirs: list[str], budget: Budget, concurrency: int, max_depth: int, local: Path | None, *, pydala: bool = False) -> tuple[list[tuple[str, dict[str, Any]]], list[str]]:
    """I2: every branch only hive segments, every leaf only Parquet files, one key sequence, one depth.

    ``root_depth`` is the depth of the selection directory below the scan root (for the depth
    budget). Per level at most ``concurrency`` listings are scheduled at once, admitted in path
    order, and all directories are checked before the caller reads a footer.
    """
    keys: dict[int, str] = {}  # level below the selection -> the one key observed there
    leaves: list[tuple[str, list[dict[str, Any]]]] = []
    leaf_level: int | None = None
    pending = [(rel, root_depth, (objs, dirs))]  # the selection root is already listed

    async def branch(item: tuple) -> Any:
        rel, depth, pre = item
        try:
            return (rel, depth, pre or await _list(store, rel, rel, budget, local, depth, max_depth))
        except _Halt as h:
            return h

    while pending:
        level, pending = sorted(pending, key=lambda t: t[1]), []
        emit("enumerating", level=level[0][1] - root_depth, directories=len(level), calls=budget.calls)
        for item in await pooled(concurrency, level, branch):
            if isinstance(item, _Halt):
                raise item
            rel, depth, (objs, dirs) = item
            here = depth - root_depth  # levels count from the selection root
            if pydala and here == 0:
                objs = [o for o in objs if o["name"] not in SIDECARS]
            if any(is_ducklake_file(o["name"]) for o in objs):  # D1: before the sidecars are set aside and before any footer is read
                raise _Halt("blocked", f"DuckLake data file names found below the selection at {shown(rel)}: the files of a table of a catalog, not loose files; read the table through its catalog (--as ducklake --catalog FILE)")
            markers = [m for m in MARKER_DIRS if m in dirs]
            if markers:
                raise _Halt("blocked", f"marker {markers[0]} found below the selection at {shown(rel)}")
            if objs and dirs:
                raise _Halt("blocked", f"layout conflict at {shown(rel)}: files beside directories")
            if objs:
                if here == 0:
                    raise _Halt("blocked", f"layout conflict at {shown(rel)}: the selection now holds files, not hive branches")
                foreign = [o["name"] for o in objs if not o["name"].lower().endswith(".parquet")]
                if foreign:
                    raise _Halt("blocked", f"layout conflict at {shown(rel)}: non-Parquet file {withheld(foreign[0])} beside the data files")
                if leaf_level is None:
                    leaf_level = here
                elif leaf_level != here:
                    raise _Halt("blocked", f"layout conflict: leaves at depth {leaf_level} and at depth {here} ({shown(rel)})")
                leaves.append((rel, objs))
                continue
            if not dirs:
                raise _Halt("blocked", f"layout conflict at {shown(rel)}: empty branch")
            below = here + 1
            for d in dirs:
                name = d[:-1]
                if not HIVE_SEGMENT.fullmatch(name):
                    raise _Halt("blocked", f"layout conflict at {shown(rel)}: directory {withheld(name)} is not key=value")
                key = name.split("=")[0]
                if keys.setdefault(below, key) != key:
                    raise _Halt("blocked", f"layout conflict at level {below}: keys {withheld(keys[below])} and {withheld(key)}")
                if key in (keys[i] for i in range(1, below)):
                    raise _Halt("blocked", f"layout conflict: repeated key {withheld(key)}")
            if depth >= max_depth:
                raise _Halt("incomplete", f"depth budget {max_depth} reached at {shown(rel)}; branches below are not listed")
            pending.extend((rel + d, depth + 1, None) for d in dirs)
    files = sorted(((rel + o["name"], o) for rel, objs in leaves for o in objs), key=lambda f: f[0])
    emit("files", total=len(files), calls=budget.calls)  # enumeration is over: progress is files checked from here
    return files, [keys[i] for i in sorted(keys)]


def identity(obj: dict[str, Any]) -> tuple[Any, Any, Any, Any]:
    """What a listing or a GET response says about an object: size, ETag, modification time, version.

    S3 listings report milliseconds where the response header has whole seconds, so the time is
    compared at the coarser precision; a change that keeps size and ETag within the same second is
    not observable on S3 (local ETags encode nanoseconds).
    """
    mtime = obj.get("last_modified")
    return (obj.get("size"), obj.get("e_tag"), mtime.replace(microsecond=0) if isinstance(mtime, dt.datetime) else mtime, obj.get("version"))


async def _schema(store: Any, path: str, listed: dict[str, Any], keys: list[str], budget: Budget, max_footer_bytes: int, decoder: Callable[..., list[dict[str, Any]]], empties: bool = False) -> list[dict[str, Any]]:
    """I3: three ranges per file; every response must show the listed identity, the requested range and length."""
    shown_path = shown(path)

    async def rng(start: int, end: int) -> bytes:
        try:
            data, meta, got = await budget.run(ranged, store, path, start, end, charge=end - start)
        except BudgetExhausted as e:
            raise _Halt("incomplete", f"budget exhausted while reading {shown_path}: {e}") from e
        except OperationFailed as e:
            raise _Halt("incomplete", f"range read on {shown_path} failed ({e.status}): {e.message}") from e
        if identity(meta) != identity(listed):
            raise _Halt("incomplete", f"source changed while reading {shown_path}: size, ETag, modification time or version differ from the listing")
        if got != (start, end) or len(data) != end - start:
            raise _Halt("incomplete", f"wrong response range for {shown_path}: requested [{start}, {end}) and received [{got[0]}, {got[1]}) with {len(data)} bytes")
        return data

    size = listed["size"]
    if size < 12:
        raise _Halt("blocked", f"format conflict: {shown_path} is only {size} bytes, not a Parquet file")
    if await rng(0, 4) != MAGIC:
        raise _Halt("blocked", f"format conflict: {shown_path} does not start with PAR1")
    trailer = await rng(size - 8, size)
    if trailer[4:] != MAGIC:
        raise _Halt("blocked", f"format conflict: {shown_path} does not end with PAR1; not a Parquet file")
    (length,) = struct.unpack("<i", trailer[:4])
    if length <= 0 or length > size - 12:
        raise _Halt("blocked", f"format conflict: {shown_path} declares an impossible footer length {length}")
    if length > max_footer_bytes:
        raise _Halt("incomplete", f"footer of {shown_path} is {length} bytes, above max_footer_bytes {max_footer_bytes}")
    footer = await rng(size - 8 - length, size - 8)
    return decoder(footer + trailer, keys, empties)


async def _log(store: Any, path: str, budget: Budget, limits: dict[str, Any], local: Path | None, decoder: Callable[[bytes], dict[str, list[dict[str, Any]]]]) -> tuple[list[str], list[str], list[dict[str, Any]], dict[str, Any]]:
    """T2: the current Delta state from the log alone, under the cumulative metadata budget.

    Returns (files, partition keys, fields, binding). One listing of ``_delta_log/`` plans the read:
    every needed log object is fetched whole, and only when all of them fit into ``max_metadata_bytes``
    (the bytes are charged to the budget as they are requested); the log is listed again afterwards, so
    a change during the inspection is incomplete. Commits are applied above the newest complete
    checkpoint, never below a gap.
    """
    base = "" if path == "." else path
    segments = [] if path == "." else path[:-1].split("/")
    await _walk(store, segments, budget, limits["max_depth"], local, marker="delta")  # the way and the table root: no other table evidence
    prefix, depth = base + "_delta_log/", len(segments) + 1
    where = f"{shown(base[:-1]) or '.'}/_delta_log"
    objs, dirs = await _list(store, prefix, prefix, budget, local, depth, limits["max_depth"])
    if dirs:
        raise _Halt("blocked", f"unsupported entry below {where}: a directory such as catalog-managed or compacted commits")
    try:
        plan = _delta.plan_log(objs)
    except _delta.Unsupported as e:
        raise _Halt("blocked", str(e)) from None
    needed = plan["checkpoint"] + plan["commits"]
    total = sum(o["size"] for o in needed)
    emit("log", version=plan["version"], objects=len(needed), calls=budget.calls)
    if total > limits["max_metadata_bytes"]:
        raise _Halt("incomplete", f"metadata budget {limits['max_metadata_bytes']} exhausted before the log was read: {total} bytes in {len(needed)} log object(s)")

    async def fetch(entry: dict[str, Any]) -> Any:
        name = f"{where}/{shown(entry['name'])}"
        try:
            data, meta, got = await budget.run(ranged, store, prefix + entry["name"], 0, entry["size"], charge=entry["size"])
        except BudgetExhausted as e:
            return _Halt("incomplete", f"budget exhausted before {name} could be read: {e}")
        except OperationFailed as e:
            return _Halt("incomplete", f"reading {name} failed ({e.status}): {e.message}")
        if identity(meta) != identity(entry) or got != (0, entry["size"]) or len(data) != entry["size"]:
            return _Halt("incomplete", f"source changed while reading {name}: size, ETag, modification time or version differ from the listing")
        return data

    bodies = await pooled(limits["concurrency"], needed, fetch)
    for body in bodies:
        if isinstance(body, _Halt):
            raise body
    state, parts = _delta.State(), len(plan["checkpoint"])
    try:
        columns: dict[str, list[dict[str, Any]]] = {}
        for body in bodies[:parts]:
            try:
                decoded = decoder(body)
            except Exception as e:  # ArrowInvalid, NotImplemented, OSError: damaged, truncated or encrypted
                raise _Halt("blocked", f"format conflict: a checkpoint is not decodable ({type(e).__name__})") from e
            for name, rows in decoded.items():  # a multi-part checkpoint spreads its actions over the parts: validate the whole
                columns.setdefault(name, []).extend(rows)
        if parts:
            state.checkpoint(columns)
        for entry, body in zip(plan["commits"], bodies[parts:], strict=True):
            try:
                lines = body.decode("utf-8")
            except UnicodeDecodeError as e:
                raise _Halt("blocked", f"format conflict: commit {shown(entry['name'])} is not UTF-8") from e
            for line in lines.splitlines():
                if not line.strip():
                    continue
                try:
                    action = json.loads(line, object_pairs_hook=_pairs)  # a repeated key is not one action: readers could pick different values
                except ValueError as e:
                    why = "carries a duplicate key" if str(e) == "duplicate mapping key" else "is not one JSON action per line"
                    raise _Halt("blocked", f"format conflict: commit {shown(entry['name'])} {why}") from e
                state.apply(action)
    except _delta.Unsupported as e:
        raise _Halt("blocked", str(e)) from None
    again, dirs = await _list(store, prefix, prefix, budget, local, depth, limits["max_depth"])
    if dirs or {(o["name"], *identity(o)) for o in objs} != {(o["name"], *identity(o)) for o in again}:
        raise _Halt("incomplete", f"the log at {where} changed during the inspection: commits or checkpoints differ from the first listing")
    if not state.has_protocol or not state.has_metadata:
        raise _Halt("blocked", "table conflict: the log carries no protocol or no table metadata")
    if not state.active:
        raise _Halt("blocked", "the table has no active file: an empty table is not bound")
    binding = {"format": "delta", "path": path, "table_id": state.table_id, "version": plan["version"]}
    return sorted(base + p for p in state.active), state.partition_keys, state.fields, binding


async def _table(store: Any, spec: Any, path: str, budget: Budget, limits: dict[str, Any], local: Path | None, metadata_path: str | None) -> tuple[list[str], list[str], list[dict[str, Any]], dict[str, Any]]:
    """T3: the current snapshot of an Iceberg table from the metadata file the caller confirmed.

    Returns (files, partition keys, fields, binding). ``metadata_path`` is relative to the table
    root and names one listed file; nothing looks for a newer or larger metadata file. Only that
    file, the manifest list of the snapshot it names and that list's manifests are read, each whole
    and only after the cumulative ``max_metadata_bytes`` admitted the stage (the metadata, then
    the manifest list, then every manifest at once). Every object is seen in a listing of its
    directory first and must answer with the listed identity; every directory read from is listed
    again afterwards, so an object that changed meanwhile is incomplete. A data file is never
    opened or listed.
    """
    if not metadata_path:  # inspect() refuses this before a store exists; the guard keeps the contract of this function
        raise ValueError("an Iceberg table needs metadata_path: the current metadata file, confirmed by the caller, relative to the table root")
    base = "" if path == "." else path
    _, objs, dirs = await _walk(store, [] if path == "." else path[:-1].split("/"), budget, limits["max_depth"], local, marker="iceberg")
    table = "file://" + spec.root.rstrip("/") if spec.local is not None else spec.root.rstrip("/")  # the scan root as a URI of the store
    table += "/" + base[:-1] if base else ""  # the table root is the scan root and the candidate path
    root_prefix = base  # the listing prefix of the table root: "" or the candidate path with its slash
    listed: dict[str, tuple[list[dict[str, Any]], list[str]]] = {root_prefix: (objs, dirs)}
    touched: dict[str, set[str]] = {}  # every directory read from -> the names read below it, re-listed at the end
    used = 0

    def afford(size: int, what: str, objects: int) -> None:
        if used + size > limits["max_metadata_bytes"]:
            raise _Halt("incomplete", f"metadata budget {limits['max_metadata_bytes']} exhausted before {what} {'were' if objects > 1 else 'was'} read: {used + size} bytes in {objects} metadata object(s)")

    async def entry(rel: str) -> dict[str, Any]:
        """The listing entry of one root-relative file: its directory is listed once (the table root listing reused)."""
        parent, _, name = rel.rpartition("/")
        prefix = f"{parent}/" if parent else ""
        if prefix not in listed:
            listed[prefix] = await _list(store, prefix, prefix, budget, local, prefix.count("/"), limits["max_depth"])
        found = [o for o in listed[prefix][0] if o["name"] == name]
        if len(found) != 1:
            raise _Halt("incomplete", f"source missing: {shown(rel)} is not listed in {shown(parent) or '.'}")
        return found[0]

    async def fetch(item: tuple[str, dict[str, Any]]) -> Any:
        rel, listed_entry = item
        name = shown(rel)
        try:
            data, meta, got = await budget.run(ranged, store, rel, 0, listed_entry["size"], charge=listed_entry["size"])
        except BudgetExhausted as e:
            return _Halt("incomplete", f"budget exhausted before {name} could be read: {e}")
        except OperationFailed as e:
            return _Halt("incomplete", f"reading {name} failed ({e.status}): {e.message}")
        if identity(meta) != identity(listed_entry) or got != (0, listed_entry["size"]) or len(data) != listed_entry["size"]:
            return _Halt("incomplete", f"source changed while reading {name}: size, ETag, modification time or version differ from the listing")
        return data

    async def signature(rel: str, listed_entry: dict[str, Any]) -> Any:
        """T1: the first four bytes of a manifest list or manifest must be the Avro object container magic, read as
        one ranged GET before the whole object: a data file that the metadata names as metadata is never
        fetched whole, so no row of it is read."""
        name, width = shown(rel), len(_iceberg.AVRO_MAGIC)
        if listed_entry["size"] < width:
            return _Halt("blocked", f"format conflict: {name} is too short for an Avro object container file: nothing is read")
        try:
            data, meta, got = await budget.run(ranged, store, rel, 0, width, charge=width)
        except BudgetExhausted as e:
            return _Halt("incomplete", f"budget exhausted before the signature of {name} could be read: {e}")
        except OperationFailed as e:
            return _Halt("incomplete", f"reading the signature of {name} failed ({e.status}): {e.message}")
        if identity(meta) != identity(listed_entry) or got != (0, width) or len(data) != width:
            return _Halt("incomplete", f"source changed while reading the signature of {name}: size, ETag, modification time or version differ from the listing")
        if data != _iceberg.AVRO_MAGIC:
            return _Halt("blocked", f"format conflict: {name} is not an Avro object container file: nothing beyond its first {width} bytes is read")
        return data

    async def read(rel: str, what: str, avro: bool = False) -> bytes:
        nonlocal used
        listed_entry = await entry(rel)
        touched.setdefault(_prefix(rel), set()).add(_name(rel))  # the pointer and the list: re-listed at the end
        if avro:
            afford(len(_iceberg.AVRO_MAGIC), f"the signature of {shown(rel)}", 1)
            first = await signature(rel, listed_entry)
            if isinstance(first, _Halt):
                raise first
            used += len(_iceberg.AVRO_MAGIC)
        afford(listed_entry["size"], what, 1)
        body = await fetch((rel, listed_entry))
        if isinstance(body, _Halt):
            raise body
        used += listed_entry["size"]
        return body

    metadata_rel = base + metadata_path
    try:
        table_meta = _iceberg.metadata(await read(metadata_rel, "the table metadata"), table)
        rows = _iceberg.manifest_list(await read(base + table_meta["manifest_list"], "the manifest list", avro=True), limits["max_metadata_bytes"])
    except _iceberg.Unsupported as e:
        raise _Halt("blocked", str(e)) from None
    planned: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    spec_ids: set[int] = set()
    try:
        for row in rows:
            manifest = _iceberg.resolve(row["manifest_path"], table)
            if manifest in seen:
                raise _iceberg.Unsupported(f"table conflict: manifest {shown(manifest)} is listed twice")
            seen.add(manifest)
            spec_ids.add(row["partition_spec_id"])
            listed_entry = await entry(base + manifest)
            if listed_entry["size"] != row["manifest_length"]:
                raise _iceberg.Unsupported(f"table conflict: manifest {shown(manifest)} is {listed_entry['size']} bytes on the store and {row['manifest_length']} in the manifest list")
            planned.append((base + manifest, listed_entry))
        if not rows:
            raise _iceberg.Unsupported("the table has no active file: an empty snapshot is not bound")
        if len(spec_ids) != 1 or next(iter(spec_ids)) not in table_meta["specs"]:
            raise _iceberg.Unsupported(f"table conflict: the manifests of the current snapshot name partition spec(s) {sorted(spec_ids)}; the metadata lists {sorted(table_meta['specs'])}")
    except _iceberg.Unsupported as e:
        raise _Halt("blocked", str(e)) from None
    for rel, _ in planned:
        touched.setdefault(_prefix(rel), set()).add(_name(rel))
    total = sum(listed_entry["size"] for _, listed_entry in planned)
    emit("table", snapshot=table_meta["snapshot_id"], manifests=len(planned), calls=budget.calls)
    afford(len(_iceberg.AVRO_MAGIC) * len(planned), "the signatures of the manifests", len(planned))
    for first in await pooled(limits["concurrency"], planned, lambda item: signature(item[0], item[1])):
        if isinstance(first, _Halt):
            raise first
    used += len(_iceberg.AVRO_MAGIC) * len(planned)
    afford(total, "the manifests", len(planned))
    bodies = await pooled(limits["concurrency"], planned, fetch)
    for body in bodies:
        if isinstance(body, _Halt):
            raise body
    used += total
    state = _iceberg.State(table)
    try:
        for (rel, _), body in zip(planned, bodies, strict=True):
            state.entries(_iceberg.manifest(body, limits["max_metadata_bytes"]), shown(rel))
        files = state.finish()
    except _iceberg.Unsupported as e:
        raise _Halt("blocked", str(e)) from None
    for prefix, names in touched.items():  # the pointer and every object it led to: unchanged since they were listed
        again, _ = await _list(store, prefix, prefix, budget, local, prefix.count("/"), limits["max_depth"])
        before = {o["name"]: identity(o) for o in listed[prefix][0] if o["name"] in names}
        after = {o["name"]: identity(o) for o in again if o["name"] in names}
        if before != after:
            raise _Halt("incomplete", f"the metadata at {shown(prefix) or '.'} changed during the inspection: a read file differs from its first listing")
    binding = {
        "format": "iceberg", "path": path, "table_uuid": table_meta["table_uuid"], "metadata_path": metadata_rel,
        "snapshot_id": table_meta["snapshot_id"],
    }
    return sorted(base + p for p in files), table_meta["specs"][next(iter(spec_ids))], table_meta["fields"], binding


async def _catalog_table(spec: Any, catalog: Path, budget: Budget, limits: dict[str, Any], schema: str, table: str) -> tuple[list[str], list[str], list[dict[str, Any]], dict[str, Any]]:
    """T4: one table of a local DuckLake catalog from one consistent read (``_ducklake.bind``): the catalog is
    observed, opened read-only by the optional extra and observed again; no data file is opened or listed.
    Returns (files, partition keys, fields, binding); the binding's path is the table's data path."""
    try:
        _, files, fields, binding = await _ducklake.bind(catalog, spec.root, schema, table, budget, limits)  # the path is the binding's
    except _ducklake.Halted as h:
        raise _Halt(h.status, h.reason) from None
    except _ducklake.Unsupported as e:
        raise _Halt("blocked", str(e)) from None
    return files, [], fields, binding


def _prefix(rel: str) -> str:
    parent = rel.rpartition("/")[0]
    return f"{parent}/" if parent else ""


def _name(rel: str) -> str:
    return rel.rpartition("/")[2]


def _canonical(t: tuple[str, str | None]) -> tuple[str, str | None]:
    """I1: the one spelling of a type for comparing. A signed full-width integer is written ``INT32``/``INT64``
    without annotation by some writers and with ``INTEGER(32|64,true)`` by others: the same type. Only a comparison
    uses this; a finding keeps the spelling of the file it names."""
    physical, logical = t
    return (physical, f"INTEGER({physical[3:]},true)") if logical is None and physical in ("INT32", "INT64") else t


def _distinct(types: list[tuple[str, str | None]]) -> list[tuple[str, str | None]]:
    """The types without equivalent repeats, each in the spelling that came first."""
    first: dict[tuple[str, str | None], tuple[str, str | None]] = {}
    for t in types:
        first.setdefault(_canonical(t), t)
    return list(first.values())


def type_pair(name: str) -> tuple[str, str | None]:
    """The inverse of ``_type_name`` for a recorded type (``empty_types``): the physical type and the annotation, or
    ``ValueError`` for anything that is not written in the canonical syntax of a footer."""
    physical, space, logical = name.partition(" ")
    if not PHYSICAL.fullmatch(physical) or (space and not TYPE_LOGICAL.fullmatch(logical)):
        raise ValueError("a type name is a physical Parquet type, then its annotation when there is one")
    return physical, logical or None


def same_type(a: tuple[str, str | None], b: tuple[str, str | None]) -> bool:
    """I1: equal after the one spelling of a signed full-width integer."""
    return _canonical(a) == _canonical(b)


def _may_widen(types: set[tuple[str, str | None]]) -> bool:
    """W2: only numbers, booleans and at most one string type (an integer annotation counts as a number)."""
    kinds = [map_datatype(*t) for t in types]
    return kinds.count("String") <= 1 and all(k in ("Boolean", "Integer", "Float", "String") for k in kinds)


def _widens(types: set[tuple[str, str | None]]) -> bool:
    """W2: exactly one string type and otherwise only numbers or booleans: the column becomes a string."""
    return _may_widen(types) and any(map_datatype(*t) == "String" for t in types)


def _conflict(name: str, a: tuple[tuple[str, str | None], str], b: tuple[tuple[str, str | None], str]) -> _Halt:
    """The ``blocked`` halt of two typed types ``(type, first file)`` of one column."""
    (t, first), (own, file) = a, b
    return _Halt("blocked", f"schema conflict: column {withheld(name)} is {_type(*t)} in {shown(first)} and {_type(*own)} in {shown(file)}", [{"column": shown_name(name), "a": {"type": _type_name(*t), "file": shown(first)}, "b": {"type": _type_name(*own), "file": shown(file)}}])


class _Union:
    """G4, E1 to E4 and W2: the columns of the footers read so far, compatible or not. The first hindering observation halts.

    A column in a file is typed (``empty`` False), empty (True: every value null, so its Parquet type says
    nothing) or unproven (None: the footer has no statistic). Two different types collide: both typed is a
    conflict (blocked) unless ``widen`` and the typed types of the column are one string and numbers or booleans
    (W2: the column becomes a string; numbers and booleans alone wait for a string until ``settle``); one unproven is a missing statistic (incomplete); an empty one yields to the other."""

    def __init__(self, widen: bool = False) -> None:
        self.widen = widen
        self.kinds: dict[str, dict[tuple[str, str | None], dict[bool | None, str]]] = {}  # column -> type -> state -> first file
        self.typed: dict[str, dict[str, Any]] = {}  # column -> its field in the first file where it is not empty
        self.order: list[str] = []
        self.present: dict[str, int] = {}
        self.empty: dict[str, int] = {}
        self.empties: dict[str, list[tuple[str, str | None]]] = {}  # column -> the types of its empty files, in order of first appearance
        self.nullable: dict[str, set[bool]] = {}
        self.lower: dict[str, str] = {}
        self.shared: set[str] | None = None
        self.read = 0

    def _collide(self, name: str, file: str, field: dict[str, Any]) -> None:
        own, state = (field["physical"], field["logical"]), field["empty"]
        others = [(t, states) for t, states in self.kinds[name].items() if _canonical(t) != _canonical(own)]
        typed = [(t, states) for t, states in others if False in states]
        if state is False and not (self.widen and _may_widen({t for t, _ in typed} | {own})):
            for t, states in typed:
                if not (self.widen and _may_widen({t, own})):  # with widen, a pair that cannot widen names the conflict
                    raise _conflict(name, (t, states[False]), (own, file))
        for t, states in others:
            if state is None or None in states:
                lacking = file if state is None else states[None]
                other = next(iter(states.values()))
                raise _Halt("incomplete", f"statistics missing: column {withheld(name)} has no null count in {shown(lacking)}, and its type collides: {_type(*t)} in {shown(other)} and {_type(*own)} in {shown(file)}")

    def add(self, file: str, fields: list[dict[str, Any]]) -> None:
        names = {f["name"] for f in fields}
        self.shared = names if self.shared is None else self.shared & names
        if not self.shared:
            raise _Halt("blocked", f"schema conflict: no shared column; the files read up to {shown(file)} have no column in common")
        for f in fields:
            name = f["name"]
            if self.lower.setdefault(name.lower(), name) != name:
                raise _Halt("blocked", f"name conflict: column {withheld(name)} differs only in case from a column of another file ({shown(file)})")
            if name not in self.kinds:
                self.kinds[name] = {}
                self.order.append(name)
            self._collide(name, file, f)
            self.kinds[name].setdefault((f["physical"], f["logical"]), {}).setdefault(f["empty"], file)
            if f["empty"] is not True:
                self.typed.setdefault(name, f)
            self.present[name] = self.present.get(name, 0) + 1
            self.empty[name] = self.empty.get(name, 0) + (f["empty"] is True)
            if f["empty"] is True and (f["physical"], f["logical"]) not in self.empties.setdefault(name, []):
                self.empties[name].append((f["physical"], f["logical"]))
            self.nullable.setdefault(name, set()).add(f["nullable"])
        self.read += 1

    def settle(self) -> None:
        """W2, after the last file: numbers and booleans of one column that no string joined are a type conflict after all."""
        for name in self.order:
            typed = [(t, states[False]) for t, states in self.kinds[name].items() if False in states]
            typed = [(t, f) for t, f in typed if t in _distinct([t for t, _ in typed])]
            if len(typed) > 1 and not _widens({t for t, _ in typed}):
                raise _conflict(name, typed[0], typed[1])

    def _sources(self, name: str) -> list[tuple[str, str | None]]:
        """W2: the number and boolean types of a column that a string widened, sorted; empty when nothing was widened."""
        typed = _distinct([t for t, states in self.kinds[name].items() if False in states])
        return sorted((t for t in typed if map_datatype(*t) != "String"), key=lambda t: (t[0], t[1] or "")) if len(typed) > 1 else []  # an annotation may be None

    def fields(self) -> list[dict[str, Any]]:
        """The union: the order of the first footer, then of first appearance. A missing or an empty column is
        nullable; a column empty wherever it is present has no type (E3). A widened column is a string (W3);
        with ``widen`` every field says whether it is."""
        out = []
        for name in self.order:
            missing, empty = self.read - self.present[name], self.empty[name]
            nullable = bool(missing or empty or len(self.nullable[name]) > 1)
            f = self.typed.get(name)
            widened = bool(self._sources(name))
            if f is None:
                typed: dict[str, Any] = {"name": name, "physical": None, "logical": None, "nullable": True, "datatype": None}
            elif widened:
                typed = {"name": name, "physical": "BYTE_ARRAY", "logical": "STRING", "nullable": nullable or f["nullable"], "datatype": "String"}
            else:
                typed = {k: f[k] for k in FIELD_KEYS} | {"nullable": nullable or f["nullable"]}
            recorded = {"empty_types": self._empty_types(name)} if empty else {}  # 0009 B3: what the empty files were written as
            out.append(typed | {"missing_in": missing, "empty_in": empty} | recorded | {"unknown": f is None} | ({"widened": widened} if self.widen else {}))
        return out

    def _empty_types(self, name: str) -> list[str]:
        """The distinct types of the files where the column is empty, sorted, an equivalent notation (I1) listed once in the spelling that came first."""
        return [_type_name(*t) for t in sorted(_distinct(self.empties[name]), key=lambda t: (t[0], t[1] or ""))]

    def widenings(self) -> list[dict[str, Any]]:
        """W3: ``[{column, from: [type names], to: "STRING"}]``, in the order of the columns."""
        return [{"column": n, "from": [_type_name(*t) for t in sources], "to": "STRING"} for n in self.order if (sources := self._sources(n))]


def _type(physical: str, logical: str | None) -> str:
    return f"{physical} {logical or 'without annotation'}"


def _type_name(physical: str, logical: str | None) -> str:
    """The type as a structured finding names it: the physical type, then the annotation when there is one."""
    return f"{physical} {logical}" if logical else physical


def shown_name(name: str) -> str:
    """A column name in a structured field: a name outside the plain alphabet stays withheld (N3, S1)."""
    return name if LISTING_NAME.fullmatch(name) else "<name withheld>"


def _sample_indices(total: int, wanted: int) -> list[int]:
    """The ``wanted`` files at floor(i*(total-1)/(wanted-1)): the first and the last included (G4)."""
    return [i * (total - 1) // (wanted - 1) for i in range(wanted)]


def _hidden(local: Path | None, rel: str, objs: list[dict[str, Any]], dirs: list[str], pattern: str | None) -> None:
    """0009 B3: the store does not list a file whose name ends in ``#`` and digits (object_store takes it for a partial upload),
    but DuckDB reads it when a glob matches. A bound export must never read a file that was not checked, so a local group is
    blocked when such an entry matches the glob the bound source will carry (``*.parquet`` for the whole group). An entry that
    matches no glob of the selection changes nothing; a remote store lists what it holds, so nothing is compared there. The
    name is never echoed."""
    if local is None:
        return
    try:
        with os.scandir(local / rel) as entries:
            real = {e.name for e in entries}
    except OSError as e:
        raise _Halt("incomplete", f"the directory {shown(rel) or '.'} could not be read to compare it with the listing ({type(e).__name__})") from e
    listed = {o["name"] for o in objs} | {d[:-1] for d in dirs}
    glob = pattern or "*.parquet"
    unlisted = sorted(name for name in real - listed if fnmatch.fnmatchcase(name, glob))
    if unlisted:
        raise _Halt("blocked", f"layout conflict at {shown(rel) or '.'}: {len(unlisted)} entr{'y' if len(unlisted) == 1 else 'ies'} of the directory, not listed by the store (a name ending in # and digits), match the glob that a bound source reads; remove or rename them, or choose another selection")


async def _inspect_store(store: Any, spec: Any, candidate: dict[str, Any], name: str, limits: dict[str, Any], decoder: Callable[..., Any] | None, as_format: str | None = None, metadata_path: str | None = None, catalog: Path | None = None, schema: str | None = None, table: str | None = None, pattern: str | None = None, sample: int | None = None, widen: str | None = None) -> dict[str, Any]:
    """One selection: Parquet files, a Hive dataset or an explicit group through their footer ranges, a Delta
    table through its log alone (``decoder`` is then the checkpoint decoder instead of the footer decoder), an
    Iceberg table through the metadata file ``metadata_path`` confirms, or a DuckLake table through the local
    catalog ``catalog`` names (no store is opened then; the data path is the catalog's, not a candidate's).
    A ``parquet-group`` takes the files whose name matches ``pattern`` and reads all of them or the ``sample``,
    and with ``widen`` turns a column of one string and numbers or booleans into a string (W2)."""
    budget = Budget(limits["max_calls"], limits["deadline_s"], limits["call_timeout_s"])
    path: str = candidate["path"] if isinstance(candidate["path"], str) else "."
    finding: dict[str, Any] = {
        "version": 1, "type": "inspection", "generated": None, "root": spec.root, "connection": spec.connection,
        "path": path, "kind": candidate["kind"], "name": name, "budget": {k: limits[k] for k in (*LIMITS, "max_footer_bytes")},
    }
    if as_format:
        finding.update(version=2, kind=as_format, binding=None)
        finding["budget"]["max_metadata_bytes"] = limits["max_metadata_bytes"]
    max_depth, local, concurrency = limits["max_depth"], spec.local, limits["concurrency"]
    files: list[tuple[str, dict[str, Any]]] = []  # every file whose footer ranges are read, with its listing
    paths: list[str] = []  # a Delta or Iceberg table: the files its metadata names; no footer is read
    keys: list[str] = []
    fields: list[dict[str, Any]] | None = None
    binding: dict[str, Any] | None = None
    union = _Union(widen is not None)
    selected = 0  # a parquet-group: the files of the selection; ``files`` are those read
    try:
        if as_format == "ducklake":
            paths, keys, fields, binding = await _catalog_table(spec, cast(Path, catalog), budget, limits, cast(str, schema), cast(str, table))
            finding["path"] = binding["path"]
        elif as_format == "delta":
            paths, keys, fields, binding = await _log(store, path, budget, limits, local, cast(Callable[..., Any], decoder))
        elif as_format == "iceberg":
            paths, keys, fields, binding = await _table(store, spec, path, budget, limits, local, metadata_path)
        elif candidate["kind"] == "file":
            rel, objs, dirs = await _walk(store, path.split("/")[:-1], budget, max_depth, local)
            target = next((o for o in objs if o["name"] == path.rsplit("/", 1)[-1]), None)
            if target is None:
                raise _Halt("incomplete", f"source missing: {shown(path)} is no longer listed in {shown(rel) or '.'}")
            names = [o["name"] for o in objs]
            if classify(names, dirs)[0] == "file-group" and len(names) >= 2 and all(is_parquet(n) for n in names) and base_name(target["name"]) in {b for b, _, _ in name_families(names)}:
                raise _Halt("blocked", f"member of a name family: {withheld(target['name'])} is one of several files with the same base name; select the group with --as parquet-group (G1)")
            files, keys = [(path, target)], []
            emit("files", total=1, calls=budget.calls)
        else:
            segments = [] if path == "." else path[:-1].split("/")
            rel, objs, dirs = await _walk(store, segments, budget, max_depth, local)
            kind = classify([o["name"] for o in objs], dirs)[0]
            if as_format == "pydala" and (candidate["kind"] == "file-group") == bool(dirs):
                now = "a hive layout" if dirs else "a flat group"
                raise _Halt("blocked", f"layout conflict at {shown(rel) or '.'}: the selected {candidate['kind']} is now {now}")
            if as_format and (as_format == "parquet-group" or (as_format == "pydala" and not dirs)):
                data = [o for o in objs if not (as_format == "pydala" and o["name"] in SIDECARS)]
                where = shown(rel) or "."
                if as_format == "parquet-group":
                    foreign = [d[:-1] for d in dirs] + [o["name"] for o in data if not is_parquet(o["name"])]
                    if foreign:
                        raise _Halt("blocked", f"layout conflict at {where}: foreign entry {withheld(foreign[0])} beside the Parquet files; a group holds only Parquet files")
                    if len(data) < 2:
                        raise _Halt("blocked", f"layout conflict at {where}: a group needs at least two direct Parquet files")
                    _hidden(local, rel, objs, dirs, pattern)
                    if pattern is not None:
                        data = [o for o in data if fnmatch.fnmatchcase(o["name"], pattern)]
                        if len(data) < 2:
                            raise _Halt("blocked", f"selection is not a group at {where}: {len(data)} file(s) match the pattern, at least two are needed")
                elif dirs or len(data) < 2 or any(not is_parquet(o["name"]) for o in data):
                    raise _Halt("blocked", f"layout conflict at {where}: a group needs at least two direct Parquet files and no other entries")
                files, keys = sorted(((rel + o["name"], o) for o in data), key=lambda f: f[0]), []
                selected = len(files)
                if sample is not None and sample < selected:
                    files = [files[i] for i in _sample_indices(selected, sample)]
                emit("files", total=len(files), calls=budget.calls)
            else:
                if kind != "hive":
                    raise _Halt("blocked", f"layout conflict at {shown(rel) or '.'}: the selection is now {kind}, not a hive layout")
                files, keys = await _enumerate(store, rel, len(segments), objs, dirs, budget, concurrency, max_depth, local, pydala=as_format == "pydala")
        for done, (file, obj) in enumerate(files, start=1):
            own = await _schema(store, file, obj, keys, budget, limits["max_footer_bytes"], cast(Callable[..., Any], decoder), as_format == "parquet-group")
            if as_format != "parquet-group":  # only a group reads emptiness: any other kind compares its schemas exactly
                own = [{k: v for k, v in f.items() if k != "empty"} for f in own]
            emit("checked", done=done, total=len(files), calls=budget.calls)
            if as_format == "parquet-group":
                union.add(file, own)
            elif fields is None:
                fields = own
            elif own != fields:
                raise _Halt("blocked", f"schema conflict: {shown(file)} does not match the first file's columns")
        if as_format == "parquet-group":
            union.settle()
            fields = union.fields()
    except _Halt as h:
        finding.update(status=h.status, reason=h.reason, partition_keys=[], files=[], fields=[])
        if as_format == "parquet-group":
            finding.update(sample=None, conflicts=h.conflicts, selection=pattern)
            if widen:
                finding["widened"] = []
    else:
        finding.update(status="verified", reason=None, partition_keys=keys, files=paths if as_format in TABLES else [f for f, _ in files], fields=fields)
        if as_format == "parquet-group":
            finding.update(sample=None, conflicts=[], selection=pattern)
            widened = union.widenings()
            if widen:
                finding["widened"] = widened
            if widened:  # W3: a widened finding stays verified and says so
                finding["reason"] = "widened to STRING: " + "; ".join(f"column {withheld(w['column'])} from {', '.join(w['from'])}" for w in widened)
            if len(files) < selected:  # G5: the files read describe themselves and bind nothing
                finding.update(status="sampled", reason="; ".join([f"sample: {len(files)} of {selected} files read", *([finding["reason"]] if widened else [])]), sample={"read": len(files), "of": selected})
        if binding is not None:
            finding["binding"] = binding
    if as_format and finding["status"] == "verified" and binding is None:
        finding["binding"] = {"format": "parquet", "path": path}
    finding["generated"] = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
    finding["used"] = budget.used() | {"range_bytes": budget.range_bytes}
    if as_format:
        finding["used"]["metadata_bytes"] = budget.range_bytes if as_format in TABLES else 0  # the metadata objects requested, the catalog for DuckLake
    return finding


def validate_finding(doc: dict[str, Any]) -> dict[str, Any]:
    """Strict inspection v1 shape including binding form and type mapping (O1); export relies on it."""
    if type(doc.get("version")) is not int:
        raise ValueError("finding needs an integer version")
    version = doc["version"]
    exact_keys(doc, FINDING_KEYS + (("binding",) if version == 2 else ()), ("sample", "conflicts", "widened", "selection") if version == 2 else (), "finding")
    if version not in (1, 2) or expect(doc, "type", str) != "inspection":
        raise ValueError("unsupported finding version or type")
    expect(doc, "generated", str)
    root = expect(doc, "root", str)
    connection = check_connection(expect(doc, "connection", dict), "connection")
    check_root(root, connection["store"])
    path, kind, name = expect(doc, "path", str), expect(doc, "kind", str), expect(doc, "name", str)
    if kind not in (("file", "hive") if version == 1 else ("parquet-group", "pydala", "delta", "iceberg", "ducklake")) or not NAME.fullmatch(name):
        raise ValueError("finding needs a supported kind and a valid dataset name")
    if not safe_path(path, directory=kind != "file") or (kind == "file" and not path.lower().endswith(".parquet")):
        raise ValueError("finding path does not fit its kind")
    if ("sample" in doc or "conflicts" in doc or "widened" in doc or "selection" in doc) and kind != "parquet-group":
        raise ValueError("only a finding of a Parquet group carries sample, conflicts, widened and selection")
    if "selection" in doc and (expect(doc, "selection", str, none=True) == "" or (doc["selection"] is not None and unbindable_name(doc["selection"]) is not None)):
        raise ValueError("selection is the glob of the files selected, or null for the whole group, without control characters or a signature")  # never echoed: it is input
    status = expect(doc, "status", str)
    if status == "sampled":
        raise ValueError("a sampled finding describes only the files read and binds nothing: it is not valid offline and not exportable")
    if status not in ("verified", "blocked", "incomplete"):
        raise ValueError("finding status must be verified, blocked or incomplete")
    if doc.get("sample") is not None:
        raise ValueError("only a sampled finding carries a sample")
    _check_conflicts(doc.get("conflicts", []), status)
    widened = _check_widened(doc.get("widened", []), status)
    reason = expect(doc, "reason", str, none=True)
    if (status == "verified" and not widened) != (reason is None):
        raise ValueError("only a verified finding without a widened column has no reason")
    budget = exact_keys(expect(doc, "budget", dict), (*LIMITS, "max_footer_bytes", *(("max_metadata_bytes",) if version == 2 else ())), (), "budget")
    validate_budget(**budget)
    if version == 2 and (type(budget["max_metadata_bytes"]) is not int or budget["max_metadata_bytes"] < 1):
        raise ValueError("max_metadata_bytes must be an integer >= 1")
    used = exact_keys(expect(doc, "used", dict), ("calls", "elapsed_s", "range_bytes", *(("metadata_bytes",) if version == 2 else ())), (), "used")
    if version == 2 and (type(used["metadata_bytes"]) is not int or used["metadata_bytes"] < 0 or (kind not in TABLES and used["metadata_bytes"] > 0) or (kind in TABLES and used["metadata_bytes"] > budget["max_metadata_bytes"])):
        raise ValueError("Parquet groups read no metadata object; a Delta, Iceberg or DuckLake table reads at most max_metadata_bytes of its metadata")
    if expect(used, "calls", int) < 0 or expect(used, "range_bytes", int) < 0 or not 0 <= expect(used, "elapsed_s", int, float) < float("inf"):
        raise ValueError("used counters must be non-negative and finite")
    keys, files, fields = string_list(doc["partition_keys"], "partition_keys"), string_list(doc["files"], "files"), doc["fields"]
    if not isinstance(fields, list) or not all(isinstance(f, dict) for f in fields):
        raise ValueError("field 'fields' must be a list of mappings")
    if status != "verified":
        if keys or files or fields or (version == 2 and doc["binding"] is not None):
            raise ValueError("a blocked or incomplete finding carries no binding")
        return doc
    if not files or not fields or len(set(files)) != len(files) or files != sorted(files):
        raise ValueError("a verified finding needs unique, path-ordered files and non-empty fields")
    if kind in ("file", "hive", "parquet-group", "pydala") and any(is_ducklake_file(file.rsplit("/", 1)[-1]) for file in files):
        raise ValueError("a raw-file finding names a DuckLake data file: the files of a table of a catalog are not loose files; read the table through its catalog (--as ducklake --catalog FILE)")  # D1: findings of 0.3.x and earlier
    _check_fields(fields, keys, kind, len(files))
    if {"widened" in f for f in fields} != {"widened" in doc} or {f["name"] for f in fields if f.get("widened")} != {w["column"] for w in widened}:
        raise ValueError("widened: the finding lists exactly the columns that carry the flag, and every field carries it when the finding does")  # W5
    for w in widened:  # W2: every source type and the string type is typed in a file of its own, and a file that lacks the column or holds no value of it has none
        f = next(f for f in fields if f["name"] == w["column"])
        if len(w["from"]) + 1 > len(files) - f.get("missing_in", 0) - f.get("empty_in", 0):
            raise ValueError("a widened column has fewer files with values than source types and the string: the widening is not backed by the files")
    if kind == "parquet-group" and all(f.get("missing_in", 0) > 0 for f in fields):
        raise ValueError("a Parquet group needs a column that every file read has: without one the check would have ended as blocked")  # G4
    if version == 2:
        if any(not safe_path(file, directory=False) for file in files):
            raise ValueError("binding files must be safe relative paths")
        if kind == "delta":
            return _check_delta_binding(doc, path, files, keys, fields)
        if kind == "iceberg":
            return _check_iceberg_binding(doc, path, files, keys, fields)
        if kind == "ducklake":
            return _check_ducklake_binding(doc, path, files, keys, fields)
        binding = exact_keys(doc["binding"], ("format", "path"), (), "binding")
        if binding != {"format": "parquet", "path": path}:
            raise ValueError("binding must name the selected Parquet dataset root")
        if keys:
            if kind != "pydala":
                raise ValueError("a flat Parquet group has no partition keys")
            _check_hive_binding(path, keys, files)
        else:
            base = "" if path == "." else path
            if len(files) < 2 or any(not f.startswith(base) or not safe_path(f[len(base):], directory=False) or "/" in f[len(base):] or not f.lower().endswith(".parquet") for f in files):
                raise ValueError("a flat group needs at least two direct Parquet files")
    elif kind == "file":
        if files != [path] or keys:
            raise ValueError("a verified file finding binds exactly its own path and no partition keys")
    else:
        _check_hive_binding(path, keys, files)
    return doc


def _check_delta_binding(doc: dict[str, Any], path: str, files: list[str], keys: list[str], fields: list[dict[str, Any]]) -> dict[str, Any]:
    """A verified Delta finding binds format delta, the selected table root, the table id and the version its log named."""
    binding = exact_keys(doc["binding"], ("format", "path", "table_id", "version"), (), "binding")
    if (
        binding["format"] != "delta" or binding["path"] != path or not isinstance(binding["table_id"], str)
        or not _delta.TABLE_ID.fullmatch(binding["table_id"]) or type(binding["version"]) is not int or binding["version"] < 0
    ):
        raise ValueError("a Delta binding names format delta, the selected table root, its table id and its version")
    base = "" if path == "." else path
    try:
        for file in files:
            if not file.startswith(base):
                raise _delta.Unsupported("")
            _delta.check_path(file[len(base) :])
    except _delta.Unsupported:
        raise ValueError("Delta binding files are plain relative paths below the table root") from None
    names = {f["name"].lower() for f in fields}
    if any(k.lower() not in names for k in keys):
        raise ValueError("Delta partition keys are table columns")
    return doc


def _check_iceberg_binding(doc: dict[str, Any], path: str, files: list[str], keys: list[str], fields: list[dict[str, Any]]) -> dict[str, Any]:
    """A verified Iceberg finding binds format iceberg, the selected table root, the table uuid, the confirmed
    metadata file and the snapshot it named."""
    binding = exact_keys(doc["binding"], ("format", "path", "table_uuid", "metadata_path", "snapshot_id"), (), "binding")
    if (
        binding["format"] != "iceberg" or binding["path"] != path or not isinstance(binding["table_uuid"], str)
        or not GUID.fullmatch(binding["table_uuid"]) or type(binding["snapshot_id"]) is not int or binding["snapshot_id"] < 0
    ):
        raise ValueError("an Iceberg binding names format iceberg, the selected table root, its table uuid, the confirmed metadata file and its snapshot id")
    base = "" if path == "." else path
    metadata = binding["metadata_path"]
    if not isinstance(metadata, str) or not metadata.startswith(base) or not _iceberg.plain(metadata[len(base) :]):
        raise ValueError("an Iceberg binding names the confirmed metadata file below the table root")
    if any(not file.startswith(base) or not _iceberg.plain(file[len(base) :]) for file in files):
        raise ValueError("Iceberg binding files are plain relative paths below the table root")
    names = {f["name"].lower() for f in fields}
    if any(k.lower() not in names for k in keys):
        raise ValueError("Iceberg partition keys are table columns")
    return doc


def _check_ducklake_binding(doc: dict[str, Any], path: str, files: list[str], keys: list[str], fields: list[dict[str, Any]]) -> dict[str, Any]:
    """A verified DuckLake finding binds format ducklake, the table's data path below the root, the schema and
    table the caller selected, the table id and the snapshot the catalog was read at."""
    binding = exact_keys(doc["binding"], ("format", "path", "schema", "table", "table_id", "snapshot_id"), (), "binding")
    if (
        binding["format"] != "ducklake" or binding["path"] != path or not isinstance(binding["schema"], str) or not NAME.fullmatch(binding["schema"])
        or not isinstance(binding["table"], str) or not NAME.fullmatch(binding["table"]) or type(binding["table_id"]) is not int or binding["table_id"] < 0
        or type(binding["snapshot_id"]) is not int or binding["snapshot_id"] < 0
    ):
        raise ValueError("a DuckLake binding names format ducklake, the table's data path below the root, its schema and table, the table id and the snapshot id")
    base = "" if path == "." else path
    if any(not file.startswith(base) or not safe_path(file[len(base) :], directory=False) or any(c in file for c in "%\\") for file in files):
        raise ValueError("DuckLake binding files are plain relative paths below the table's data path")
    if keys:
        raise ValueError("a DuckLake table has no partition keys in this release")
    return doc


def _check_conflicts(conflicts: Any, status: str) -> None:
    """S1: only a blocked finding names a type conflict, each with its column and both sides: a type and a file."""
    if not isinstance(conflicts, list) or (conflicts and status != "blocked"):
        raise ValueError("conflicts is a list, and only a blocked finding has entries")
    for c in conflicts:
        exact_keys(c, ("column", "a", "b"), (), "conflict")
        expect(c, "column", str)
        for side in ("a", "b"):
            exact_keys(c[side], ("type", "file"), (), "conflict side")
            expect(c[side], "type", str)
            expect(c[side], "file", str)


def _check_widened(widened: Any, status: str) -> list[dict[str, Any]]:
    """W5: only a verified finding widens, each column once, from number or boolean types to STRING."""
    if not isinstance(widened, list) or (widened and status != "verified"):
        raise ValueError("widened is a list, and only a verified finding has entries")
    seen: set[str] = set()
    for w in widened:
        exact_keys(w, ("column", "from", "to"), (), "widened entry")
        column, sources = expect(w, "column", str), string_list(w["from"], "from")
        if expect(w, "to", str) != "STRING" or column in seen or not sources or len(set(sources)) != len(sources):
            raise ValueError("a widened entry names its column once, at least one source type once each, and the target STRING")
        parsed = []
        for source in sources:  # a type name as the finding writes it: the physical type, then the annotation when there is one
            physical, _, logical = source.partition(" ")
            if map_datatype(physical, logical or None) not in ("Boolean", "Integer", "Float"):
                raise ValueError("only numbers and booleans widen to STRING")
            parsed.append(_canonical((physical, logical or None)))
        if len(set(parsed)) != len(parsed):
            raise ValueError("a widened entry names each source type once: the two notations of a signed full-width integer are one type")  # I1
        seen.add(column)
    return widened


def _check_fields(fields: list[dict[str, Any]], keys: list[str], kind: str, read: int) -> None:
    """``read`` is the number of files the columns were read from; a Parquet group counts the files that miss
    each column (``missing_in``, G5) and the files where it is empty (``empty_in``, E2), and a column empty
    wherever it is present is ``unknown`` and has no type (E3). A finding of 0.3.x or earlier has none of these."""
    names: set[str] = set()
    for f in fields:
        exact_keys(f, FIELD_KEYS, ("missing_in", "empty_in", "empty_types", "unknown", "widened") if kind == "parquet-group" else (), "field")
        column = expect(f, "name", str)
        unknown = expect(f, "unknown", bool) if "unknown" in f else False
        physical, datatype = expect(f, "physical", str, none=unknown), expect(f, "datatype", str, none=unknown)
        logical = expect(f, "logical", str, none=True)
        nullable = expect(f, "nullable", bool)
        missing = 0
        if "missing_in" in f:
            missing = expect(f, "missing_in", int)
            if not 0 <= missing < read or (missing > 0 and not nullable):
                raise ValueError("missing_in is smaller than the number of files read, and above zero only for a nullable column")
        empty = expect(f, "empty_in", int) if "empty_in" in f else 0
        if not 0 <= empty <= read - missing or (empty > 0 and not nullable) or (empty == read - missing) != unknown:
            raise ValueError("empty_in counts files that have the column, only a nullable column is empty somewhere, and a column is unknown exactly when it is empty wherever it is present")
        if "empty_types" in f:
            _check_empty_types(f["empty_types"], empty)
        if "widened" in f and (expect(f, "widened", bool) and (unknown or (physical, logical, datatype) != ("BYTE_ARRAY", "STRING", "String"))):
            raise ValueError("a widened column is a string")
        if unknown and (physical is not None or logical is not None or datatype is not None):
            raise ValueError("an unknown column has no type")
        if unbindable_name(column) is not None or column.lower() in names or (kind not in TABLES and column.lower() in {k.lower() for k in keys}):
            raise ValueError("field names must be text without control characters or a signature, be unique and not repeat a partition key")  # a table's partition columns are table columns
        names.add(column.lower())
        if unknown:
            continue
        if kind in TABLES:
            if logical is not None or TABLE_TYPES[kind].map_datatype(physical) != datatype:
                raise ValueError(f"field {column!r}: datatype does not follow from its table type")
        elif map_datatype(physical, logical) != datatype:
            raise ValueError(f"field {column!r}: datatype does not follow from its Parquet types")


def _check_empty_types(types: Any, empty: int) -> None:
    """0009 B3: the types of the files where the column is empty: at most one per empty file, sorted, each in the
    footer's syntax and no notation of a signed full-width integer twice (I1)."""
    if not isinstance(types, list) or not 0 < len(types) <= empty or not all(type(t) is str for t in types):
        raise ValueError("empty_types lists the types of the empty files: at least one, at most one per empty file (empty_in)")
    pairs = [type_pair(t) for t in types]
    if len({_canonical(p) for p in pairs}) != len(pairs) or pairs != sorted(pairs, key=lambda t: (t[0], t[1] or "")) or [_type_name(*p) for p in pairs] != types:
        raise ValueError("empty_types are distinct (the two notations of a signed full-width integer are one type), sorted and written canonically")


def _check_hive_binding(path: str, keys: list[str], files: list[str]) -> None:
    if not keys or len(set(keys)) != len(keys):
        raise ValueError("a verified hive finding needs a partition key sequence without repetition")
    base = "" if path == "." else path  # a hive dataset may be the scan root itself
    for file in files:
        if not file.startswith(base):
            raise ValueError("every file of a hive finding lies below its path")
        segments = file[len(base) :].split("/")
        if len(segments) != len(keys) + 1 or not safe_path(segments[-1], directory=False) or not segments[-1].lower().endswith(".parquet"):
            raise ValueError("every file of a hive finding has one segment per partition key plus its Parquet file name")
        for key, segment in zip(keys, segments[:-1], strict=True):  # the last segment is the file name
            if not HIVE_SEGMENT.fullmatch(segment) or segment.split("=")[0] != key:
                raise ValueError("file segments must follow the partition key sequence")


def check_group_options(as_format: str | None, files: str | None, sample: int | None, widen: str | None = None) -> None:
    """G3: the selection options of a Parquet group are checked first, before a root, an inventory or a store is looked at."""
    if (files is not None or sample is not None) and as_format != "parquet-group":
        raise ValueError("files and sample are only allowed with as_format parquet-group")
    if widen is not None and (widen != "string" or as_format != "parquet-group"):
        raise ValueError('widen is only allowed as "string" and with as_format parquet-group')  # W1
    if files is not None and (not isinstance(files, str) or not files):
        raise ValueError("files must be a non-empty glob for the file names")
    if files is not None and unbindable_name(files) is not None:
        raise ValueError("files must not hold control characters, more than 1024 characters or a signature (it is stored in the finding)")  # never echoed: it is input
    if sample is not None and (type(sample) is not int or not 2 <= sample <= MAX_SAMPLE):
        raise ValueError(f"sample must be an integer from 2 to {MAX_SAMPLE}")


async def inspect(
    root: str,
    inventory: dict[str, Any] | None,
    *,
    path: str | None = None,
    name: str = "",
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
    max_footer_bytes: int = DEFAULT_MAX_FOOTER_BYTES,
    max_metadata_bytes: int = DEFAULT_MAX_METADATA_BYTES,
    as_format: str | None = None,
    metadata_path: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    files: str | None = None,
    sample: int | None = None,
    widen: str | None = None,
) -> dict[str, Any]:
    """Inspect exactly one selection of an inventory afresh (I1). Nothing is read before
    document, path, name, root and connection agree; a missing extra raises ImportError.

    ``as_format="parquet-group"`` takes the whole group, or with ``files`` the files whose name matches the
    case-sensitive glob (at least two must remain), and reads every footer, or with ``sample`` (2 to 1000)
    that many files spread over the sorted selection, first and last included (G3, G4). The result is the
    union of the columns read: ``verified`` for all files, ``sampled`` for some, never a binding for a sample.
    ``widen="string"`` (only for a Parquet group; spec 0007) makes a column that is one string type and
    otherwise numbers or booleans in the files a string: the finding stays ``verified`` and lists it in
    ``widened``; any other combination of types stays ``blocked``.

    ``as_format="delta"`` binds the current state of a Delta table from its log alone (T2): classic
    checkpoints and contiguous commits below the allowed root, never a data file, under the
    cumulative ``max_metadata_bytes``. ``as_format="iceberg"`` binds the snapshot that the metadata
    file ``metadata_path`` names (T3): the caller confirms that file relative to the table root, and
    only it, the snapshot's manifest list and its manifests are read under the same budget, each Avro
    object after a four-byte signature read proved it to be one.

    ``as_format="ducklake"`` with ``inventory=None`` binds one table of the local DuckLake catalog
    ``catalog`` (T4): ``schema`` and ``table`` select it, ``path`` is derived and must be omitted. The
    catalog is opened read-only by the ``ducklake`` extra and read in one transaction; its size must
    fit ``max_metadata_bytes`` before it is opened, and it is observed again after the read."""
    limits = {
        "max_calls": max_calls, "max_depth": max_depth, "deadline_s": deadline_s,
        "call_timeout_s": call_timeout_s, "concurrency": concurrency, "max_footer_bytes": max_footer_bytes,
    }
    validate_budget(**limits)
    if as_format not in (None, "parquet-group", "pydala", "delta", "iceberg", "ducklake"):
        raise ValueError("as_format must be parquet-group, pydala, delta, iceberg or ducklake")
    check_group_options(as_format, files, sample, widen)
    if as_format == "iceberg" and metadata_path is None:
        raise ValueError("an Iceberg table needs metadata_path: the current metadata file, confirmed by the caller, relative to the table root")
    if metadata_path is not None and (as_format != "iceberg" or not isinstance(metadata_path, str) or not _iceberg.plain(metadata_path)):
        raise ValueError("metadata_path is only allowed for an Iceberg table and must be a plain relative file path below the table root")
    if type(max_metadata_bytes) is not int or max_metadata_bytes < 1:
        raise ValueError("max_metadata_bytes must be an integer >= 1")
    limits["max_metadata_bytes"] = max_metadata_bytes
    catalog_file: Path | None = None
    if as_format == "ducklake":
        if any(value is not None for value in (inventory, path, metadata_path)):
            raise ValueError("a DuckLake table is chosen by catalog, schema and table: inventory, path and metadata_path are not allowed")
        for label, value in (("schema", schema), ("table", table)):
            if not isinstance(value, str) or not NAME.fullmatch(value):
                raise ValueError(f"{label} must match [A-Za-z_][A-Za-z0-9_]{{0,127}}")
        catalog_file = _ducklake.catalog_path(catalog)
        _ducklake.reader()  # before any access: a missing extra must not touch the catalog
    elif any(value is not None for value in (catalog, schema, table)):
        raise ValueError("catalog, schema and table are only allowed for a DuckLake table")
    spec = plan_root(
        root, endpoint_url=endpoint_url, allow_http=allow_http, connection_ref=connection_ref,
        access_key_id=access_key_id, secret_access_key=secret_access_key, session_token=session_token, region=region,
        profile=profile, auth=auth, account=account,
    )
    if as_format == "ducklake":
        if spec.local is None:
            raise ValueError("a DuckLake catalog needs a local root: its data files are resolved below the root")
        candidate, decoder, store = {"path": None, "kind": "ducklake"}, None, None
    else:
        if inventory is None:
            raise ValueError("inspect needs an inventory, unless --as ducklake selects a table by catalog, schema and table")
        checked = validate_inventory(inventory)
        if checked["root"] != spec.root or checked["connection"] != spec.connection:
            raise ValueError("inventory root or connection does not match the given root and connection parameters")
        candidate = select_candidate(checked, path, as_format)
        if as_format == "delta":
            decoder = _checkpoint_decoder()
        elif as_format == "iceberg":
            decoder = None  # Iceberg metadata is JSON and Avro: the standard library decodes it, no extra is needed
        else:
            decoder = _decoder()  # before any storage access: a missing extra must not touch the source
        store = spec.open()
    if not isinstance(name, str) or not NAME.fullmatch(name):
        raise ValueError("name must match [A-Za-z_][A-Za-z0-9_]{0,127}")
    return await _unwrap(_inspect_store(store, spec, candidate, name, limits, decoder, as_format, metadata_path, catalog_file, schema, table, files, sample, widen))
