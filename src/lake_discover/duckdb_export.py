"""DuckDB catalog export (spec 0011): one view per verified dataset, over the exact files the check read.

``export_sql`` is offline and pure: no storage, no DuckDB import, nothing written. ``write_duckdb`` (the command line only)
builds the same views into a new ``.duckdb`` file; it is the one export that is not offline, because creating a view
reads the files' footers, and S3 files need the caller's own connection.
"""

from __future__ import annotations

import contextlib
import os
import re
import secrets
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from lake_discover import documents
from lake_discover._store import RootSpec, validate_budget
from lake_discover.inspection import validate_finding
from lake_discover.ossie import check_lossless

GLOB = "*?["  # what DuckDB reads as a pattern inside a path it is given (also in every element of a list)
SUPPORTED = ("file", "hive", "parquet-group", "delta")
WITHHELD = "<withheld>"


class CatalogError(Exception):
    """The database file could not be built (DuckDB failed, a budget ran out): the message is already cleaned."""


class DuckdbFailed(CatalogError):
    """DuckDB itself reported an error (not a budget)."""


@dataclass
class View:
    name: str
    sql: str
    store: str
    left_out: list[str] = field(default_factory=list)


def _identifier(text: str) -> str:
    return '"' + text.replace('"', '""') + '"'


def _string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _hive_keys_above(finding: dict[str, Any]) -> set[str]:
    """The ``name=value`` folders in the root and in the path above the dataset, as lower-case names: DuckDB reads them as columns."""
    root, path = finding["root"], finding["path"]
    segments = root.split("://", 1)[-1].split("/")[1:] if finding["connection"]["store"] == "s3" else root.split("/")
    segments += [] if path == "." else path.strip("/").split("/")
    return {s.partition("=")[0].lower() for s in segments if "=" in s and s.partition("=")[0]}


def _view(finding: dict[str, Any], unknown: str) -> View:
    name, kind, store = finding["name"], finding["kind"], finding["connection"]["store"]
    if finding["status"] != "verified":
        raise ValueError(f"finding {name!r} is {finding['status']}, not verified; nothing is exported")
    if store not in ("file", "s3"):
        raise ValueError(f"cannot export dataset {name!r}: its root is not a local path or s3://bucket/prefix; nothing is exported")
    keys = finding["partition_keys"]
    if kind not in SUPPORTED:
        raise ValueError(f"cannot export dataset {name!r}: a {kind} dataset is not supported (only Parquet files and groups, Hive layouts and unpartitioned Delta tables); nothing is exported")
    if kind == "delta" and keys:
        raise ValueError(f"cannot export dataset {name!r}: a partitioned Delta table is not supported; nothing is exported")
    root = finding["root"]
    base = root.rstrip("/") + "/"
    files = finding["files"]
    if any(c in text for text in (root, *files) for c in GLOB) or (store == "s3" and any("#" in text for text in (root, *files))):
        raise ValueError(f"cannot export dataset {name!r}: its root, path, partition folders or file names hold a character that DuckDB reads as a glob (* ? [), or, in S3, as a query (#); nothing is exported")
    hive = kind == "hive"
    if hive:
        if len({k.lower() for k in keys}) != len(keys):
            raise ValueError(f"cannot export dataset {name!r}: two partition keys differ only in letter case; nothing is exported")
        taken = {k.lower() for k in keys} | {f["name"].lower() for f in finding["fields"]}
        if _hive_keys_above(finding) & taken:
            raise ValueError(f"cannot export dataset {name!r}: a name=value folder above the dataset is named like one of its columns or partition keys, and DuckDB would read it instead; nothing is exported")
    columns: list[str] = []
    left_out: list[str] = []
    for f in finding["fields"]:
        if f.get("unknown"):  # E3: empty in every file read, no type to read it by
            if unknown == "skip":
                left_out.append(f["name"])
                continue
            raise ValueError(f"column {f['name']!r} of dataset {name!r} is empty in every file read: its type is undetermined; nothing is exported")
        if kind != "delta":
            check_lossless(finding, f, "export")
        quoted = _identifier(f["name"])
        columns.append(f"CAST({quoted} AS VARCHAR) AS {quoted}" if f.get("widened") else quoted)
    if not columns:
        raise ValueError(f"dataset {name!r} has no column with a type; nothing is exported")
    options = "union_by_name=true, hive_partitioning=" + ("true, hive_types={" + ", ".join(f"{_string(k)}: 'VARCHAR'" for k in keys) + "}" if hive else "false")
    columns += [_identifier(k) for k in keys] if hive else []
    listing = ", ".join(_string(base + f) for f in files)
    return View(name, f"CREATE VIEW {_identifier(name)} AS SELECT {', '.join(columns)} FROM read_parquet([{listing}], {options});", store, left_out)


def plan(findings: list[dict[str, Any]], unknown: str = "error") -> list[View]:
    """Every view, or ``ValueError`` for the first input that cannot be one: either the whole catalog or nothing."""
    if unknown not in ("error", "skip"):
        raise ValueError('unknown must be "error" or "skip"')
    if not isinstance(findings, list) or not findings:
        raise ValueError("at least one finding is required")
    views: list[View] = []
    used: set[str] = set()
    for finding in findings:
        validate_finding(finding)
        view = _view(finding, unknown)
        if view.name.lower() in used:  # the names of the views are unique ignoring case; nothing is renamed silently
            raise ValueError(f"dataset name {view.name!r} is given more than once")
        used.add(view.name.lower())
        views.append(view)
    return views


def export_sql(findings: list[dict[str, Any]], *, unknown: str = "error") -> str:
    """A script with one ``CREATE VIEW`` per verified finding (0011 K1-K4), from the findings alone.

    Each view reads the exact file list of its finding (never a glob) by name, with ``union_by_name=true``; a Hive layout is
    read with its partition keys as text. A column empty in every file read has no type: ``unknown="error"`` (default) refuses,
    ``unknown="skip"`` leaves it out and names it in a comment. A ``ValueError`` means nothing is produced. For S3 files the
    script says that the one who runs it creates the secret: no endpoint, profile or key is in it."""
    views = plan(findings, unknown)
    lines = [
        "-- lake-discover: one view per verified dataset, over the exact files that were checked.",
        "-- Files added later do not appear; a changed or deleted file changes the view or makes it fail.",
    ]
    if any(v.store == "s3" for v in views):
        lines.append("-- The files are in S3: before running this, create a secret of TYPE s3 for them yourself (CREATE SECRET) with your own endpoint and keys. None is stored here.")
    lines += [f"-- {v.name}: left out, empty in every file read (type undetermined): {', '.join(v.left_out)}" for v in views if v.left_out]
    return "\n".join([*lines, "", *(v.sql for v in views)]) + "\n"


def load_duckdb() -> Any:
    try:
        import duckdb
    except ImportError:
        raise ImportError('a .duckdb file needs the optional extra with DuckDB: uv sync --extra ducklake (or pip install "lake-discover[ducklake]")') from None
    return duckdb


def _check_match(findings: list[dict[str, Any]], spec: RootSpec | None) -> None:
    """K5: the caller names the root and the connection; they must be the ones of every finding. An endpoint never comes from a finding alone."""
    if spec is None:
        if any(f["connection"]["store"] != "file" for f in findings):
            raise ValueError("a finding of an S3 root needs --root and the connection options of its inspection: an endpoint never comes from a finding alone")
        return
    if any(f["root"] != spec.root or f["connection"]["store"] != spec.store or f["connection"]["endpoint"] != spec.connection["endpoint"] for f in findings):
        raise ValueError("--root and the connection options must match the root and the connection of every finding")


def _scrub(text: str, hidden: list[str]) -> str:
    """No key id, secret, token or endpoint (host and port) in a message, whatever DuckDB quotes."""
    for value in sorted({h for h in hidden if h}, key=len, reverse=True):
        text = re.sub(rf"\b{re.escape(value)}\b" if value.isdigit() else re.escape(value), WITHHELD, text, flags=re.I)
    return re.sub(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]+", " ", text)[:500].strip()


class _Budget:
    """Every statement runs under the remaining deadline and the call timeout: DuckDB is interrupted when the limit is reached."""

    def __init__(self, duckdb: Any, con: Any, deadline_s: float, call_timeout_s: float, hidden: list[str]):
        self.duckdb, self.con, self.deadline_s, self.call_timeout_s, self.hidden, self.t0 = duckdb, con, deadline_s, call_timeout_s, hidden, time.monotonic()

    def run(self, sql: str, params: list[Any] | None = None) -> None:
        remaining = self.deadline_s - (time.monotonic() - self.t0)
        if remaining <= 0:
            raise CatalogError(f"the deadline of {self.deadline_s:g} s is exhausted; nothing is written")
        limit = min(self.call_timeout_s, remaining)
        timer = threading.Timer(limit, self.con.interrupt)
        timer.start()
        try:
            self.con.execute(sql, params) if params is not None else self.con.execute(sql)
        except self.duckdb.InterruptException:
            what = f"the call timeout of {self.call_timeout_s:g} s" if limit == self.call_timeout_s else f"the deadline of {self.deadline_s:g} s"
            raise CatalogError(f"{what} is exceeded; nothing is written") from None
        except self.duckdb.Error as e:
            raise DuckdbFailed(f"DuckDB failed ({_scrub(str(e), self.hidden)}); nothing is written") from None
        finally:
            timer.cancel()


def _secret(spec: RootSpec) -> tuple[str, list[Any], list[str]]:
    """The statement that creates the S3 secret in memory, its bound parameters, and the values no message may show."""
    try:
        credential = spec.credentials()
    except Exception as e:  # the SDK's text may name files, roles or outputs: the class only
        raise CatalogError(f"the S3 credentials could not be resolved ({type(e).__name__}); nothing is written") from None
    options, params = ["TYPE s3", "KEY_ID ?", "SECRET ?"], [credential["access_key_id"], credential["secret_access_key"]]
    hidden = [*params]
    if credential.get("token"):
        options.append("SESSION_TOKEN ?")
        params.append(credential["token"])
        hidden.append(credential["token"])
    if spec.region:
        options.append("REGION ?")
        params.append(spec.region)
    endpoint = spec.connection["endpoint"]
    if endpoint:
        parts = urlsplit(endpoint)
        options += ["ENDPOINT ?", "URL_STYLE 'path'"] + (["USE_SSL false"] if parts.scheme == "http" else [])
        params.append(parts.netloc)
        hidden += [endpoint, parts.netloc, parts.hostname or "", str(parts.port or "")]
    return "CREATE TEMPORARY SECRET (" + ", ".join(options) + ")", params, hidden


def write_duckdb(findings: list[dict[str, Any]], out: str, *, spec: RootSpec | None, unknown: str = "error", deadline_s: float = 120.0, call_timeout_s: float = 30.0) -> list[str]:
    """Build the views into a new DuckDB file (0011 K1, K5) and return the columns left out. The file is made beside the target
    and put in its place only after everything worked, never over another file; the temporary file and its log are always removed."""
    validate_budget(max_calls=1, max_depth=0, concurrency=1, deadline_s=deadline_s, call_timeout_s=call_timeout_s)
    views = plan(findings, unknown)
    _check_match(findings, spec)
    for finding in findings:
        if finding["connection"]["store"] == "file":
            documents.check_target(out, Path(finding["root"]))
    documents.check_target(out, spec.local if spec else None)
    target = Path(out)
    parent = target.parent
    if not parent.is_dir():
        raise ValueError("the directory of the output does not exist")
    sql_for_secret = _secret(spec) if spec is not None and spec.store == "s3" and any(v.store == "s3" for v in views) else None
    duckdb = load_duckdb()
    tmp = parent / f".{target.name}.{secrets.token_hex(6)}.tmp"
    try:
        try:
            con = duckdb.connect(str(tmp), config={"allow_persistent_secrets": False, "autoinstall_known_extensions": False, "autoload_known_extensions": False})
        except duckdb.Error as e:
            raise CatalogError(f"DuckDB cannot create the file ({_scrub(str(e), [])}); nothing is written") from None
        try:
            hidden = sql_for_secret[2] if sql_for_secret else []
            budget = _Budget(duckdb, con, deadline_s, call_timeout_s, hidden)
            if sql_for_secret:
                try:
                    budget.run("LOAD httpfs")  # never INSTALL: nothing is downloaded
                except DuckdbFailed:
                    raise CatalogError("DuckDB's httpfs extension cannot be loaded, and it is never downloaded: install it yourself (INSTALL httpfs) for this DuckDB version; nothing is written") from None
                budget.run(sql_for_secret[0], sql_for_secret[1])
            for view in views:
                budget.run(view.sql)
            budget.run("CHECKPOINT")
        finally:
            with contextlib.suppress(Exception):
                con.close()
        try:
            os.link(tmp, target)  # never over an existing file
        except FileExistsError:
            raise ValueError("output file exists; existing files are never overwritten") from None
    finally:
        for leftover in (tmp, Path(str(tmp) + ".wal")):
            leftover.unlink(missing_ok=True)
    return [f"{v.name}: {', '.join(v.left_out)}" for v in views if v.left_out]
