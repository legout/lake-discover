"""Delta log reader (T2): the current table state from classic checkpoints and contiguous commits.

Only bytes that the budgeted store delivered reach this module: commit JSON is parsed with the
standard library and classic Parquet checkpoints with the optional PyArrow decoder on an isolated
in-memory buffer. Data files are never opened. Everything outside the documented subset fails
closed: reader version 1 with writer versions 1 to 3 and no table features, Parquet data with flat
scalar columns, classic single- or multi-part checkpoints and 20-digit JSON commits. A gapped log
never falls back to an older version.
"""

from __future__ import annotations

import json
import re
from typing import Any

from lake_discover._store import (
    CONTROL,
    PLAIN_NAME,
    SIGNED_NAME,
    safe_path,
    unbindable_name,
)
from lake_discover.documents import _pairs

COMMIT = re.compile(r"^([0-9]{20})\.json$")
CHECKPOINT = re.compile(r"^([0-9]{20})\.checkpoint\.parquet$")
PART = re.compile(r"^([0-9]{20})\.checkpoint\.([0-9]{1,10})\.([0-9]{1,10})\.parquet$")
TABLE_ID = re.compile(r"^[A-Za-z0-9-]{1,64}$")  # Delta table ids are UUIDs
DECIMAL = re.compile(r"^decimal\(([0-9]{1,2}),([0-9]{1,2})\)$")
SCALARS = {
    "byte": "Integer", "short": "Integer", "integer": "Integer", "long": "Integer", "float": "Float", "double": "Float",
    "boolean": "Boolean", "string": "String", "date": "Date", "timestamp": "DateTimeTz",
}
PROPERTIES = (  # table properties a reader may ignore; any other delta.* property blocks
    "delta.appendOnly", "delta.checkpointInterval", "delta.logRetentionDuration", "delta.deletedFileRetentionDuration",
    "delta.enableExpiredLogCleanup", "delta.minReaderVersion", "delta.minWriterVersion", "delta.isolationLevel",
    "delta.changeDataFeedRetentionDuration", "delta.setTransactionRetentionDuration", "delta.constraints.", "delta.autoOptimize.",
    "delta.temporary.",
)
ADD_KEYS = {"path", "partitionValues", "size", "modificationTime", "dataChange", "stats", "tags", "deletionVector", "baseRowId", "defaultRowCommitVersion", "clusteringProvider"}
REMOVE_KEYS = {"path", "deletionTimestamp", "dataChange", "extendedFileMetadata", "partitionValues", "size", "stats", "tags", "deletionVector", "baseRowId", "defaultRowCommitVersion"}
METADATA_KEYS = {"id", "name", "description", "format", "schemaString", "partitionColumns", "createdTime", "configuration"}
PROTOCOL_KEYS = {"minReaderVersion", "minWriterVersion", "readerFeatures", "writerFeatures"}
CHECKPOINT_COLUMNS = {"add", "remove", "metaData", "protocol", "commitInfo", "txn", "cdc", "domainMetadata", "sidecar"}
IGNORED_ACTIONS = {"commitInfo", "txn", "domainMetadata", "text"}
FEATURES = {"deletionVector": "deletion vectors", "baseRowId": "row tracking", "defaultRowCommitVersion": "row tracking", "clusteringProvider": "clustering"}


class Unsupported(Exception):
    """Outside the supported subset or contradicting the log; the finding is blocked with this reason."""


def shown(name: Any) -> str:
    """A path or name from the log for a reason: plain segments quoted, anything else withheld."""
    if not isinstance(name, str):
        return "<name withheld>"
    return "/".join(repr(s) if PLAIN_NAME.fullmatch(s) else "<name withheld>" for s in name.split("/"))


def map_datatype(delta_type: str) -> str | None:
    """O1 type mapping from a Delta schema type in canonical notation (``decimal(12,2)``); ``None`` for
    nested, binary, timestamp without zone, variant or any other type that cannot be released."""
    if delta_type in SCALARS:
        return SCALARS[delta_type]
    m = DECIMAL.fullmatch(delta_type)
    if m and 1 <= int(m[1]) <= 38 and int(m[2]) <= int(m[1]):
        return "Decimal"
    return None


def check_path(path: Any) -> str:
    """A data file as the log names it: a relative path of plain segments below the table root. Absolute,
    escaping, percent-encoded, backslash or scheme paths are not supported; the file is never opened.
    A rejected path is reported by category only: its segments never reach a reason."""
    if not isinstance(path, str) or not safe_path(path, directory=False) or any(c in path for c in "%\\:"):
        raise Unsupported(f"data path rejected ({_path_class(path)}): only plain relative paths below the table root are supported")
    return path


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
    segments = path.split("/")
    if path.startswith("/"):
        return "absolute"
    if any(s in ("", ".", "..") for s in segments):
        return "empty, current or parent directory segment"
    if any(SIGNED_NAME.search(s) for s in segments):
        return "signed query string"
    if any(CONTROL.search(s) for s in segments):
        return "control characters"
    return "characters outside the plain alphabet"


def _kv(value: Any, what: str) -> dict[str, str]:
    """A string map as commits write it (an object) or as a classic checkpoint materializes it in PyArrow
    (a list of key/value pairs); a repeated key is not a map and fails."""
    if value is None:
        return {}
    if isinstance(value, dict):
        items = list(value.items())
    elif isinstance(value, list) and all(isinstance(e, tuple) and len(e) == 2 for e in value):
        items = value
    elif isinstance(value, list) and all(isinstance(e, dict) and set(e) == {"key", "value"} for e in value):
        items = [(e["key"], e["value"]) for e in value]
    else:
        raise Unsupported(f"{what} are not a string map")
    out: dict[str, str] = {}
    for key, item in items:
        if not isinstance(key, str) or not isinstance(item, str):
            raise Unsupported(f"{what} are not a string map")
        if key in out:
            raise Unsupported(f"duplicate key in {what}")
        out[key] = item
    return out


def check_protocol(action: Any) -> None:
    if not isinstance(action, dict) or set(action) - PROTOCOL_KEYS:
        raise Unsupported("protocol action with unknown fields")
    reader, writer = action.get("minReaderVersion"), action.get("minWriterVersion")
    if type(reader) is not int or type(writer) is not int:
        raise Unsupported("protocol versions are not integers")
    if reader != 1 or not 1 <= writer <= 3:
        raise Unsupported(f"unsupported protocol: reader version {reader}, writer version {writer}; supported are reader 1 with writer 1 to 3")
    if action.get("readerFeatures") or action.get("writerFeatures"):
        raise Unsupported("unsupported protocol: table features are declared and this release supports none")


def _schema(schema_string: Any, partition_columns: Any) -> tuple[list[dict[str, Any]], list[str]]:
    try:
        schema = json.loads(schema_string, object_pairs_hook=_pairs) if isinstance(schema_string, str) else None
    except ValueError as e:
        if str(e) == "duplicate mapping key":
            raise Unsupported("table metadata: the schema string carries a duplicate key") from None
        schema = None
    fields = schema.get("fields") if isinstance(schema, dict) and schema.get("type") == "struct" else None
    if not isinstance(fields, list):
        raise Unsupported("schema conflict: the table schema is not a flat struct")
    if not fields:
        raise Unsupported("schema conflict: the table schema has no columns")
    if not isinstance(partition_columns, list) or not all(isinstance(c, str) for c in partition_columns):
        raise Unsupported("schema conflict: partition columns are not a string list")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for f in fields:
        if not isinstance(f, dict) or set(f) - {"name", "type", "nullable", "metadata"}:
            raise Unsupported("schema conflict: a column has unknown properties")
        name, kind, nullable = f.get("name"), f.get("type"), f.get("nullable")
        if not isinstance(name, str) or unbindable_name(name):
            raise Unsupported("schema conflict: a column name is empty, too long, carries control characters or a signature")
        if name.lower() in seen:
            raise Unsupported(f"schema conflict: duplicate column {shown(name)}")
        seen.add(name.lower())
        if isinstance(kind, dict):
            raise Unsupported(f"schema conflict: nested column {name!r}")
        if not isinstance(kind, str) or type(nullable) is not bool:
            raise Unsupported("schema conflict: a column has no plain type or nullable flag")
        datatype = map_datatype(kind)
        if datatype is None:
            raise Unsupported(f"schema conflict: column {name!r} has type {shown(kind)}, which has no Ossie datatype")
        out.append({"name": name, "physical": kind, "logical": None, "nullable": nullable, "datatype": datatype})
    for column in partition_columns:
        if column.lower() not in seen:
            raise Unsupported("schema conflict: a partition column is not a table column")
    return out, list(partition_columns)


def check_metadata(action: Any) -> tuple[str, list[dict[str, Any]], list[str]]:
    """The table metadata action: (table id, fields, partition columns)."""
    if not isinstance(action, dict) or set(action) - METADATA_KEYS:
        raise Unsupported("table metadata action with unknown fields")
    table_id = action.get("id")
    if not isinstance(table_id, str) or not TABLE_ID.fullmatch(table_id):
        raise Unsupported("table metadata: the table id is not a plain identifier")
    fmt = action.get("format")
    provider = fmt.get("provider") if isinstance(fmt, dict) else None
    _kv(fmt.get("options") if isinstance(fmt, dict) else None, "format options")
    if provider != "parquet":
        raise Unsupported(f"unsupported data format {shown(provider)}: only Parquet data files are supported")
    configuration = _kv(action.get("configuration"), "table properties")
    unknown = sorted(k for k in configuration if k.startswith("delta.") and not any(k == p or (p.endswith(".") and k.startswith(p)) for p in PROPERTIES))
    if unknown:
        raise Unsupported(f"unsupported table properties {', '.join(shown(k) for k in unknown[:3])}")
    return (table_id, *_schema(action.get("schemaString"), action.get("partitionColumns")))


class State:
    """The replayed table: active files in log order, the latest table metadata and the protocol."""

    def __init__(self) -> None:
        self.active: dict[str, None] = {}
        self.table_id: str | None = None
        self.fields: list[dict[str, Any]] = []
        self.partition_keys: list[str] = []
        self.has_protocol = self.has_metadata = False

    def apply(self, action: Any) -> None:
        """One commit action, in commit order."""
        if not isinstance(action, dict) or len(action) != 1:
            raise Unsupported("a commit action is not exactly one named object")
        key, value = next(iter(action.items()))
        if key in IGNORED_ACTIONS:
            return
        if key == "protocol":
            check_protocol(value)
            self.has_protocol = True
        elif key == "metaData":
            self.metadata(value)
        elif key == "add":
            self.add(value)
        elif key == "remove":
            self.remove(value)
        else:
            raise Unsupported(f"unsupported action {shown(key)}")

    def metadata(self, action: Any) -> None:
        table_id, fields, keys = check_metadata(action)
        if self.table_id is not None and self.table_id != table_id:
            raise Unsupported("table conflict: the table id changes within the log")
        self.table_id, self.fields, self.partition_keys, self.has_metadata = table_id, fields, keys, True

    def add(self, action: Any) -> None:
        if not isinstance(action, dict) or set(action) - ADD_KEYS:
            raise Unsupported("add action with unknown fields")
        path = check_path(action.get("path"))
        for key, feature in FEATURES.items():
            if action.get(key) is not None:
                raise Unsupported(f"unsupported feature on {shown(path)}: {feature} are not supported")
        _kv(action.get("partitionValues"), "partition values")
        _kv(action.get("tags"), "file tags")
        if path in self.active:
            raise Unsupported(f"table conflict: {shown(path)} is added while active")
        self.active[path] = None

    def remove(self, action: Any) -> None:
        path = self._check_remove(action)
        if path not in self.active:
            raise Unsupported(f"table conflict: {shown(path)} is removed while not active")
        del self.active[path]

    def _check_remove(self, action: Any) -> str:
        if not isinstance(action, dict) or set(action) - REMOVE_KEYS:
            raise Unsupported("remove action with unknown fields")
        path = check_path(action.get("path"))
        if action.get("deletionVector") is not None:
            raise Unsupported(f"unsupported feature on {shown(path)}: deletion vectors are not supported")
        return path

    def checkpoint(self, columns: dict[str, list[dict[str, Any]]]) -> None:
        """A classic checkpoint at one version: its adds are the live files, its removes are tombstones."""
        unknown = sorted(set(columns) - CHECKPOINT_COLUMNS)
        if unknown:
            raise Unsupported(f"unsupported checkpoint column {shown(unknown[0])}")
        if columns.get("cdc") or columns.get("sidecar"):
            raise Unsupported("unsupported checkpoint content: change data feed or sidecar entries")
        if len(columns.get("protocol", [])) != 1 or len(columns.get("metaData", [])) != 1:
            raise Unsupported("table conflict: a checkpoint needs exactly one protocol and one metadata action")
        check_protocol(columns["protocol"][0])
        self.has_protocol = True
        self.metadata(columns["metaData"][0])
        for row in columns.get("remove", []):
            self._check_remove(row)  # a tombstone is validated like a remove, though it is never replayed
        for row in columns.get("add", []):
            self.add(row)


def plan_log(entries: list[dict[str, Any]]) -> dict[str, Any]:
    """From one listing of ``_delta_log/`` (names with size and identity) the objects of the current state:
    ``version``, the ``checkpoint`` parts (the newest complete one) and the ``commits`` above it, or every
    commit from 0 without a checkpoint. The state is the newest commit or checkpoint, whichever is later;
    commits below the checkpoint are history and are never read. Without any commit, the newest complete
    checkpoint alone is the state. A gap never falls back to an older version."""
    commits: dict[int, dict[str, Any]] = {}
    checkpoints: dict[int, dict[int, tuple[int, dict[str, Any]]]] = {}  # version -> part (0: single) -> (total, entry)
    for entry in entries:
        name = entry["name"]
        if name == "_last_checkpoint" or name.endswith((".crc", ".tmp")):
            continue  # the hint and the companions of a commit are never read
        m = COMMIT.fullmatch(name)
        if m:
            commits[int(m[1])] = entry
            continue
        single, multi = CHECKPOINT.fullmatch(name), PART.fullmatch(name)
        if single:
            checkpoints.setdefault(int(single[1]), {})[0] = (1, entry)
        elif multi:
            version, part, total = int(multi[1]), int(multi[2]), int(multi[3])
            if total < 2 or not 1 <= part <= total:
                raise Unsupported(f"malformed checkpoint name {shown(name)}")
            parts = checkpoints.setdefault(version, {})
            if part in parts and parts[part][0] != total:
                raise Unsupported("table conflict: multi-part checkpoint parts at one version disagree on their total")
            if part in parts:  # two files for one numeric index, whatever their spelling: never one of them
                raise Unsupported("table conflict: multi-part checkpoint parts at one version name one index twice")
            parts[part] = (total, entry)
        else:
            raise Unsupported(f"unsupported log entry {shown(name)}")
    complete: dict[int, list[dict[str, Any]]] = {}
    for version, parts in checkpoints.items():
        if 0 in parts and len(parts) > 1:
            raise Unsupported("table conflict: single-part and multi-part checkpoint files at one version")
        if 0 in parts:
            complete[version] = [parts[0][1]]
            continue
        totals = {total for total, _ in parts.values()}
        if len(totals) > 1:
            raise Unsupported("table conflict: multi-part checkpoint parts at one version disagree on their total")
        total = next(iter(totals))
        if len(parts) == total and min(parts) == 1:  # distinct indices 1..total, all observed: never the range of them
            complete[version] = [parts[p][1] for p in sorted(parts)]  # incomplete parts: a write in progress, not used and no error
    if not commits and not complete:
        raise Unsupported("no commit and no complete checkpoint in _delta_log/: damaged or in progress")
    latest = max(max(commits, default=-1), max(complete, default=-1))
    base = max(complete, default=None)
    start = 0 if base is None else base + 1
    above = sorted(v for v in commits if v >= start)  # the observed versions only: never the range between two of them
    expected = start
    for version in above:
        if version != expected:
            break
        expected += 1
    if expected != latest + 1:
        raise Unsupported(f"log gap: commit {expected:020d} is missing between {start:020d} and {latest:020d}; no older version is used")
    return {"version": latest, "checkpoint": complete[base] if base is not None else [], "commits": [commits[v] for v in above]}
