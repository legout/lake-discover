"""Inspection v1 (`inspect`): re-list the one chosen path and read only Parquet footer ranges (I1–I4).

The way from the root is listed again under the scan rules before anything is read; a
marker or a changed layout blocks. Per selected file exactly three ranges are read
(magic, trailer, declared footer); the optional decoder only ever sees those bytes.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import struct
from collections.abc import Callable
from pathlib import Path
from typing import Any

from lake_discover._progress import emit
from lake_discover._store import (
    LIMITS,
    NAME,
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
    validate_budget,
)
from lake_discover.documents import exact_keys, expect, string_list
from lake_discover.inventory import (
    HIVE_SEGMENT,
    MARKER_DIRS,
    TABLE_KINDS,
    _unwrap,
    check_connection,
    check_root,
    classify,
    select_candidate,
    validate_inventory,
)

MAGIC = b"PAR1"
DEFAULT_MAX_FOOTER_BYTES = 16777216
FINDING_KEYS = (
    "version", "type", "generated", "root", "connection", "path", "kind", "name",
    "status", "reason", "budget", "used", "partition_keys", "files", "fields",
)
FIELD_KEYS = ("name", "physical", "logical", "nullable", "datatype")
UNIT = {"milliseconds": "MILLIS", "microseconds": "MICROS", "nanoseconds": "NANOS"}
PLAIN = {"BOOLEAN": "Boolean", "INT32": "Integer", "INT64": "Integer", "FLOAT": "Float", "DOUBLE": "Float"}
ANNOTATED = {"STRING": "String", "DECIMAL": "Decimal", "INTEGER": "Integer", "DATE": "Date", "TIME": "Time"}
LOGICAL = re.compile(r"^([A-Z0-9_]+)(?:\((.*)\))?$")
PHYSICAL = re.compile(r"^(?:INT32|INT64|INT96|BOOLEAN|FLOAT|DOUBLE|BYTE_ARRAY)$|^FIXED_LEN_BYTE_ARRAY\([1-9][0-9]{0,9}\)$")
LISTING_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.=@+-]{0,127}$")  # a plain name; anything else is withheld from reasons


class _Halt(Exception):
    """The first hindering observation ends the inspection with this status and safe reason."""

    def __init__(self, status: str, reason: str):
        super().__init__(reason)
        self.status, self.reason = status, reason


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
        "Integer": lambda: f"INTEGER({d['bitWidth']},{flag('isSigned')})",
        "Date": lambda: "DATE",
        "Time": lambda: f"TIME(isAdjustedToUTC={flag('isAdjustedToUTC')},unit={UNIT[d['timeUnit']]})",
        "Timestamp": lambda: f"TIMESTAMP(isAdjustedToUTC={flag('isAdjustedToUTC')},unit={UNIT[d['timeUnit']]})",
    }.get(d["Type"], lambda: d["Type"].upper())()


def _decoder() -> Callable[[bytes, list[str]], list[dict[str, Any]]]:
    """The optional footer decoder: PyArrow on an isolated in-memory buffer, never on a store or path."""
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        raise ImportError(
            'Parquet inspection needs the optional extra: uv sync --extra parquet '
            '(or pip install "lake-discover[parquet]")'
        ) from None

    def read(buffer: bytes, partition_keys: list[str]) -> list[dict[str, Any]]:
        try:
            schema = pq.ParquetFile(pa.BufferReader(buffer)).metadata.schema
        except Exception as e:  # ArrowInvalid, NotImplemented, OSError: damaged, truncated or encrypted
            raise _Halt("blocked", f"format conflict: the footer is not decodable ({type(e).__name__})") from e
        if len(schema) == 0:
            raise _Halt("blocked", "schema conflict: the footer declares no columns")
        fields: list[dict[str, Any]] = []
        seen = {k.lower() for k in partition_keys}
        for i in range(len(schema)):
            c = schema.column(i)
            plain = repr(c.name) if NAME.fullmatch(c.name) else f"column {i + 1} (name outside the identifier alphabet)"
            if c.name != c.path:
                raise _Halt("blocked", f"schema conflict: nested {plain}")
            if c.max_repetition_level > 0:
                raise _Halt("blocked", f"schema conflict: repeated {plain}")
            if not NAME.fullmatch(c.name):
                raise _Halt("blocked", f"name conflict: column {i + 1} is not a valid field name: outside [A-Za-z_][A-Za-z0-9_]{{0,127}}")
            if c.name.lower() in seen:
                raise _Halt("blocked", f"name conflict: column {plain} collides with another column or a partition key")
            seen.add(c.name.lower())
            physical = c.physical_type + (f"({c.length})" if c.physical_type == "FIXED_LEN_BYTE_ARRAY" else "")
            logical = _logical(c.logical_type)
            datatype = map_datatype(physical, logical)
            if datatype is None:
                raise _Halt("blocked", f"schema conflict: column {plain} has type {physical} {logical or 'without annotation'}, which has no Ossie datatype")
            fields.append({"name": c.name, "physical": physical, "logical": logical, "nullable": c.max_definition_level > 0, "datatype": datatype})
        return fields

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


async def _walk(store: Any, directories: list[str], budget: Budget, max_depth: int, local: Path | None) -> tuple[str, list[dict[str, Any]], list[str]]:
    """List the root and every directory on the way; the way must still be allowed under S1/S2.

    ``directories`` are the directory segments from the root down to (and including) the
    directory that holds the selection. Any table evidence on the way — a marker directory, two
    markers, a direct ``*.metadata.json`` — blocks, whether or not a confirmation would be needed.
    Returns the listing of the last directory.
    """
    prefix, rel = "", ""
    for depth, segment in enumerate(directories):  # the ancestor at ``rel`` (the root first) holds ``segment``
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
    objs, dirs = await _list(store, prefix, rel, budget, local, len(directories), max_depth)
    kind, _, evidence, _, _, _ = classify([o["name"] for o in objs], dirs)
    if kind in TABLE_KINDS:
        raise _Halt("blocked", f"marker found at {shown(rel) or '.'}: {evidence[0]}")
    return rel, objs, dirs


async def _enumerate(store: Any, rel: str, root_depth: int, objs: list[dict[str, Any]], dirs: list[str], budget: Budget, concurrency: int, max_depth: int, local: Path | None) -> tuple[list[tuple[str, dict[str, Any]]], list[str]]:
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


async def _schema(store: Any, path: str, listed: dict[str, Any], keys: list[str], budget: Budget, max_footer_bytes: int, decoder: Callable[..., list[dict[str, Any]]]) -> list[dict[str, Any]]:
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
    return decoder(footer + trailer, keys)


async def _inspect_store(store: Any, spec: Any, candidate: dict[str, Any], name: str, limits: dict[str, Any], decoder: Callable[..., list[dict[str, Any]]]) -> dict[str, Any]:
    budget = Budget(limits["max_calls"], limits["deadline_s"], limits["call_timeout_s"])
    path = candidate["path"]
    finding: dict[str, Any] = {
        "version": 1, "type": "inspection", "generated": None, "root": spec.root, "connection": spec.connection,
        "path": path, "kind": candidate["kind"], "name": name, "budget": {k: limits[k] for k in (*LIMITS, "max_footer_bytes")},
    }
    max_depth, local, concurrency = limits["max_depth"], spec.local, limits["concurrency"]
    try:
        if candidate["kind"] == "file":
            rel, objs, dirs = await _walk(store, path.split("/")[:-1], budget, max_depth, local)
            target = next((o for o in objs if o["name"] == path.rsplit("/", 1)[-1]), None)
            if target is None:
                raise _Halt("incomplete", f"source missing: {shown(path)} is no longer listed in {shown(rel) or '.'}")
            files, keys = [(path, target)], []
            emit("files", total=1, calls=budget.calls)
        else:
            segments = [] if path == "." else path[:-1].split("/")
            rel, objs, dirs = await _walk(store, segments, budget, max_depth, local)
            kind = classify([o["name"] for o in objs], dirs)[0]
            if kind != "hive":
                raise _Halt("blocked", f"layout conflict at {shown(rel) or '.'}: the selection is now {kind}, not a hive layout")
            files, keys = await _enumerate(store, rel, len(segments), objs, dirs, budget, concurrency, max_depth, local)
        fields: list[dict[str, Any]] | None = None
        for done, (file, obj) in enumerate(files, start=1):
            own = await _schema(store, file, obj, keys, budget, limits["max_footer_bytes"], decoder)
            emit("checked", done=done, total=len(files), calls=budget.calls)
            if fields is None:
                fields = own
            elif own != fields:
                raise _Halt("blocked", f"schema conflict: {shown(file)} does not match the first file's columns")
    except _Halt as h:
        finding.update(status=h.status, reason=h.reason, partition_keys=[], files=[], fields=[])
    else:
        finding.update(status="verified", reason=None, partition_keys=keys, files=[f for f, _ in files], fields=fields)
    finding["generated"] = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
    finding["used"] = budget.used() | {"range_bytes": budget.range_bytes}
    return finding


def validate_finding(doc: dict[str, Any]) -> dict[str, Any]:
    """Strict inspection v1 shape including binding form and type mapping (O1); export relies on it."""
    exact_keys(doc, FINDING_KEYS, (), "finding")
    if expect(doc, "version", int) != 1 or expect(doc, "type", str) != "inspection":
        raise ValueError("unsupported finding version or type")
    expect(doc, "generated", str)
    root = expect(doc, "root", str)
    connection = check_connection(expect(doc, "connection", dict), "connection")
    check_root(root, connection["store"])
    path, kind, name = expect(doc, "path", str), expect(doc, "kind", str), expect(doc, "name", str)
    if kind not in ("file", "hive") or not NAME.fullmatch(name):
        raise ValueError("finding needs kind file|hive and a valid dataset name")
    if not safe_path(path, directory=kind == "hive") or (kind == "file" and not path.lower().endswith(".parquet")):
        raise ValueError("finding path does not fit its kind")
    status = expect(doc, "status", str)
    if status not in ("verified", "blocked", "incomplete"):
        raise ValueError("finding status must be verified, blocked or incomplete")
    reason = expect(doc, "reason", str, none=True)
    if (status == "verified") != (reason is None):
        raise ValueError("only a verified finding has no reason")
    budget = exact_keys(expect(doc, "budget", dict), (*LIMITS, "max_footer_bytes"), (), "budget")
    validate_budget(**budget)
    used = exact_keys(expect(doc, "used", dict), ("calls", "elapsed_s", "range_bytes"), (), "used")
    if expect(used, "calls", int) < 0 or expect(used, "range_bytes", int) < 0 or not 0 <= expect(used, "elapsed_s", int, float) < float("inf"):
        raise ValueError("used counters must be non-negative and finite")
    keys, files, fields = string_list(doc["partition_keys"], "partition_keys"), string_list(doc["files"], "files"), doc["fields"]
    if not isinstance(fields, list) or not all(isinstance(f, dict) for f in fields):
        raise ValueError("field 'fields' must be a list of mappings")
    if status != "verified":
        if keys or files or fields:
            raise ValueError("a blocked or incomplete finding carries no binding")
        return doc
    if not files or not fields or len(set(files)) != len(files) or files != sorted(files):
        raise ValueError("a verified finding needs unique, path-ordered files and non-empty fields")
    _check_fields(fields, keys)
    if kind == "file":
        if files != [path] or keys:
            raise ValueError("a verified file finding binds exactly its own path and no partition keys")
    else:
        _check_hive_binding(path, keys, files)
    return doc


def _check_fields(fields: list[dict[str, Any]], keys: list[str]) -> None:
    names: set[str] = set()
    for f in fields:
        exact_keys(f, FIELD_KEYS, (), "field")
        column = expect(f, "name", str)
        physical, datatype = expect(f, "physical", str), expect(f, "datatype", str)
        expect(f, "logical", str, none=True)
        expect(f, "nullable", bool)
        if not NAME.fullmatch(column) or column.lower() in names or column.lower() in {k.lower() for k in keys}:
            raise ValueError("field names must be valid and unique, and must not repeat a partition key")
        names.add(column.lower())
        if map_datatype(physical, f["logical"]) != datatype:
            raise ValueError(f"field {column!r}: datatype does not follow from its Parquet types")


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


async def inspect(
    root: str,
    inventory: dict[str, Any],
    *,
    path: str,
    name: str,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
    max_footer_bytes: int = DEFAULT_MAX_FOOTER_BYTES,
) -> dict[str, Any]:
    """Inspect exactly one selection of an inventory afresh (I1). Nothing is read before
    document, path, name, root and connection agree; a missing extra raises ImportError."""
    limits = {
        "max_calls": max_calls, "max_depth": max_depth, "deadline_s": deadline_s,
        "call_timeout_s": call_timeout_s, "concurrency": concurrency, "max_footer_bytes": max_footer_bytes,
    }
    validate_budget(**limits)
    spec = plan_root(
        root, endpoint_url=endpoint_url, allow_http=allow_http, connection_ref=connection_ref,
        access_key_id=access_key_id, secret_access_key=secret_access_key, session_token=session_token, region=region,
        profile=profile, auth=auth,
    )
    validate_inventory(inventory)
    if inventory["root"] != spec.root or inventory["connection"] != spec.connection:
        raise ValueError("inventory root or connection does not match the given root and connection parameters")
    candidate = select_candidate(inventory, path)
    if not isinstance(name, str) or not NAME.fullmatch(name):
        raise ValueError("name must match [A-Za-z_][A-Za-z0-9_]{0,127}")
    decoder = _decoder()  # before any storage access: a missing extra must not touch the source
    return await _unwrap(_inspect_store(spec.open(), spec, candidate, name, limits, decoder))
