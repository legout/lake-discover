"""Iceberg metadata reader (T3): the current snapshot of a table from its metadata JSON, manifest list and manifests.

Only bytes that the budgeted store delivered reach this module. Table metadata is parsed with the
standard library; manifest lists and manifests are Avro object container files, decoded by a small
standard-library decoder for the value types Iceberg writes (uncompressed or DEFLATE blocks). Data
files are never opened. Everything outside the documented subset fails closed: format versions 1
and 2, Parquet data files, flat scalar columns, identity partition transforms, no delete file or
delete manifest of any kind, and locations that lie below the selected table root. The metadata
file is the one the caller confirmed: nothing here looks for a newer or larger one.
"""

from __future__ import annotations

import json
import re
import struct
import zlib
from typing import Any

from lake_discover._store import (
    CONTROL,
    GUID,
    PLAIN_NAME,
    SIGNED_NAME,
    safe_path,
    unbindable_name,
)
from lake_discover.documents import _pairs

AVRO_MAGIC = b"Obj\x01"
SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
DECIMAL = re.compile(r"^decimal\(\s*([0-9]{1,2})\s*,\s*([0-9]{1,2})\s*\)$")
SCALARS = {
    "boolean": "Boolean", "int": "Integer", "long": "Integer", "float": "Float", "double": "Float", "date": "Date",
    "time": "Time", "timestamp": "DateTime", "timestamptz": "DateTimeTz", "string": "String",
}
METADATA_KEYS = {  # table metadata fields of format versions 1 to 3; anything else is a newer or unknown format
    "format-version", "table-uuid", "location", "last-sequence-number", "last-updated-ms", "last-column-id", "schema",
    "schemas", "current-schema-id", "partition-spec", "partition-specs", "default-spec-id", "last-partition-id", "properties",
    "current-snapshot-id", "snapshots", "snapshot-log", "metadata-log", "sort-orders", "default-sort-order-id", "refs",
    "statistics", "partition-statistics",
}
SNAPSHOT_KEYS = {"snapshot-id", "parent-snapshot-id", "sequence-number", "timestamp-ms", "manifest-list", "summary", "schema-id"}
FIELD_KEYS = {"id", "name", "required", "type", "doc"}
SPEC_KEYS = {"spec-id", "fields"}
SPEC_FIELD_KEYS = {"source-id", "field-id", "name", "transform", "doc"}
MANIFEST_LIST_KEYS = {  # manifest_file, versions 1 to 3
    "manifest_path", "manifest_length", "partition_spec_id", "content", "sequence_number", "min_sequence_number",
    "added_snapshot_id", "added_files_count", "existing_files_count", "deleted_files_count", "added_rows_count",
    "existing_rows_count", "deleted_rows_count", "partitions", "key_metadata", "first_row_id",
}
ENTRY_KEYS = {"status", "snapshot_id", "sequence_number", "file_sequence_number", "data_file"}
DATA_FILE_KEYS = {  # versions 1 to 3
    "content", "file_path", "file_format", "partition", "record_count", "file_size_in_bytes", "block_size_in_bytes",
    "file_ordinal", "sort_columns", "column_sizes", "value_counts", "null_value_counts", "nan_value_counts",
    "distinct_counts", "lower_bounds", "upper_bounds", "key_metadata", "split_offsets", "equality_ids", "sort_order_id",
    "sequence_number", "first_row_id", "referenced_data_file", "content_offset", "content_size_in_bytes",
}
DELETES = ("equality_ids", "referenced_data_file", "content_offset", "content_size_in_bytes")  # set only on delete files and deletion vectors


class Unsupported(Exception):
    """Outside the supported subset or contradicting the metadata; the finding is blocked with this reason."""


def shown(value: Any) -> str:
    """A name, type, number or path from the metadata for a reason: plain text as written, anything else withheld."""
    if type(value) is int:
        return str(value)
    if not isinstance(value, str):
        return "<name withheld>"
    segments = value.split("/")
    if len(segments) > 1:
        return "/".join(s if PLAIN_NAME.fullmatch(s) else "<name withheld>" for s in segments)
    return repr(value) if PLAIN_NAME.fullmatch(value) else "<name withheld>"


def map_datatype(kind: str) -> str | None:
    """O1 type mapping from an Iceberg primitive type (``decimal(12,2)``); ``None`` for nested, binary,
    fixed, uuid, nanosecond, variant and any other type that cannot be released."""
    if kind in SCALARS:
        return SCALARS[kind]
    m = DECIMAL.fullmatch(kind)
    if m and 1 <= int(m[1]) <= 38 and int(m[2]) <= int(m[1]):
        return "Decimal"
    return None


def _path_class(path: Any) -> str:
    """Why a location cannot be bound, as a category that never echoes the path."""
    if not isinstance(path, str):
        return "not a string"
    if not path:
        return "empty"
    if SCHEME.match(path):
        return "external absolute path"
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


def plain(path: str) -> bool:
    """A relative path of plain segments without percent or backslash: what a listing can address."""
    return safe_path(path, directory=False) and not any(c in path for c in "%\\")


def resolve(location: Any, table: str) -> str:
    """A file location from the metadata as a path relative to the table root.

    ``table`` is the selected table root as a URI of the store (``file:///lake/orders``,
    ``s3://bucket/orders``). A relative location must be a plain path below the root; an absolute
    one must name a file below the same root: the root itself, a moved table or a foreign host is
    rejected by category, never by its segments, and nothing searches for relocated files.
    """
    if not isinstance(location, str) or not location:
        raise Unsupported(f"location rejected ({_path_class(location)})")
    if location.startswith("s3a://"):
        location = "s3://" + location[6:]  # the one alias the roots accept as well
    if SCHEME.match(location):
        if location.rstrip("/") == table:
            raise Unsupported("location rejected (the table root itself): a file location must name a file below the selected table root")
        rest = location[len(table) + 1 :] if location.startswith(table + "/") else None
        if rest is None or not plain(rest):
            raise Unsupported(f"location rejected ({_path_class(location)}): an absolute location must name a file below the selected table root")
        return rest
    if not plain(location):
        raise Unsupported(f"location rejected ({_path_class(location)}): only plain relative paths below the table root are supported")
    return location


def _varint(data: bytes, pos: int) -> tuple[int, int]:
    """A zigzag long of at most ten bytes."""
    n = shift = 0
    for _ in range(10):
        if pos >= len(data):
            raise Unsupported("format conflict: truncated Avro data")
        b = data[pos]
        pos += 1
        n |= (b & 0x7F) << shift
        shift += 7
        if not b & 0x80:
            return (n >> 1) ^ -(n & 1), pos
    raise Unsupported("format conflict: a malformed Avro varint")


def _value(schema: Any, data: bytes, pos: int) -> tuple[Any, int]:
    """One Avro value of ``schema`` at ``pos``; every read is bounded by the bytes present."""
    if isinstance(schema, list):  # a union: the branch index, then the value of that branch
        index, pos = _varint(data, pos)
        if not 0 <= index < len(schema):
            raise Unsupported("format conflict: an Avro union branch is out of range")
        return _value(schema[index], data, pos)
    kind = schema.get("type") if isinstance(schema, dict) else schema
    if not isinstance(kind, str):
        raise Unsupported("format conflict: a malformed Avro schema")
    if kind == "record":
        fields = schema.get("fields") if isinstance(schema, dict) else None
        if not isinstance(fields, list):
            raise Unsupported("format conflict: a malformed Avro record schema")
        record: dict[str, Any] = {}
        for f in fields:
            if not isinstance(f, dict) or not isinstance(f.get("name"), str) or "type" not in f or f["name"] in record:
                raise Unsupported("format conflict: a malformed Avro record field")
            record[f["name"]], pos = _value(f["type"], data, pos)
        return record, pos
    if kind in ("array", "map"):
        items = schema.get("items" if kind == "array" else "values") if isinstance(schema, dict) else None
        if items is None:
            raise Unsupported("format conflict: a malformed Avro array or map schema")
        out: Any = [] if kind == "array" else {}
        while True:
            count, pos = _varint(data, pos)
            if count == 0:
                return out, pos
            if count < 0:  # a block that declares its byte size as well
                count, pos = -count, _varint(data, pos)[1]
            if count > len(data) - pos:  # every element of the Iceberg schemas needs at least one byte
                raise Unsupported("format conflict: an Avro block count exceeds its bytes")
            for _ in range(count):
                if kind == "array":
                    item, pos = _value(items, data, pos)
                    out.append(item)
                else:
                    key, pos = _value("string", data, pos)
                    if key in out:
                        raise Unsupported("format conflict: a duplicate key in an Avro map")
                    out[key], pos = _value(items, data, pos)
    if kind == "null":
        return None, pos
    if kind == "boolean":
        if pos >= len(data):
            raise Unsupported("format conflict: truncated Avro data")
        return data[pos] != 0, pos + 1
    if kind in ("int", "long"):
        return _varint(data, pos)
    if kind in ("float", "double"):
        width = 4 if kind == "float" else 8
        if pos + width > len(data):
            raise Unsupported("format conflict: truncated Avro data")
        return struct.unpack("<f" if width == 4 else "<d", data[pos : pos + width])[0], pos + width
    if kind in ("bytes", "string"):
        n, pos = _varint(data, pos)
        if n < 0 or n > len(data) - pos:
            raise Unsupported("format conflict: truncated Avro data")
        raw = data[pos : pos + n]
        if kind == "bytes":
            return raw, pos + n
        try:
            return raw.decode("utf-8"), pos + n
        except UnicodeDecodeError:
            raise Unsupported("format conflict: an Avro string is not UTF-8") from None
    if kind == "enum":
        symbols = schema.get("symbols") if isinstance(schema, dict) else None
        index, pos = _varint(data, pos)
        if not isinstance(symbols, list) or not 0 <= index < len(symbols):
            raise Unsupported("format conflict: an Avro enum index is out of range")
        return symbols[index], pos
    if kind == "fixed":
        size = schema.get("size") if isinstance(schema, dict) else None
        if type(size) is not int or size < 0 or size > len(data) - pos:
            raise Unsupported("format conflict: a malformed or truncated Avro fixed value")
        return data[pos : pos + size], pos + size
    raise Unsupported(f"unsupported Avro type {shown(kind)}")


def avro_records(data: bytes, limit: int) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """(file metadata, records) of one Avro object container file; ``limit`` bounds the inflated bytes of one block."""
    if len(data) < 4 or data[:4] != AVRO_MAGIC:
        raise Unsupported("format conflict: not an Avro object container file")
    meta: dict[str, Any] = {}
    pos = 4
    while True:  # the header: blocks of (string key, bytes value) pairs
        count, pos = _varint(data, pos)
        if count == 0:
            break
        if count < 0:
            count, pos = -count, _varint(data, pos)[1]
        if count > len(data) - pos:
            raise Unsupported("format conflict: an Avro header block count exceeds the file")
        for _ in range(count):
            key, pos = _value("string", data, pos)
            value, pos = _value("bytes", data, pos)
            if key in meta:
                raise Unsupported("format conflict: a duplicate key in the Avro file header")
            meta[key] = value
    sync = data[pos : pos + 16]
    if len(sync) != 16:
        raise Unsupported("format conflict: a truncated Avro file header")
    pos += 16
    if "avro.schema" not in meta:
        raise Unsupported("format conflict: an Avro file without a writer schema")
    try:
        schema = json.loads(meta["avro.schema"], object_pairs_hook=_pairs)
    except ValueError:
        raise Unsupported("format conflict: the Avro writer schema is not one JSON object") from None  # a repeated key included
    if not isinstance(schema, dict) or schema.get("type") != "record" or not isinstance(schema.get("fields"), list):
        raise Unsupported("format conflict: the Avro writer schema is not a record schema")  # only records: never a list, a map or a scalar as datums
    codec = meta.get("avro.codec", b"null")
    if codec not in (b"null", b"deflate"):
        raise Unsupported(f"unsupported Avro codec {shown(codec.decode('latin1'))}: only uncompressed and DEFLATE are supported")
    records: list[dict[str, Any]] = []
    while pos < len(data):
        count, pos = _varint(data, pos)
        size, pos = _varint(data, pos)
        if count < 0 or size < 0 or size > len(data) - pos:
            raise Unsupported("format conflict: an Avro block exceeds its file")
        block = data[pos : pos + size]
        pos += size
        if codec == b"deflate":
            try:
                inflater = zlib.decompressobj(-15)  # raw DEFLATE, as Avro writes it
                block = inflater.decompress(block, limit + 1)
            except zlib.error:
                raise Unsupported("format conflict: a DEFLATE block of a manifest is not decodable") from None
            if len(block) > limit:
                raise Unsupported(f"a manifest block inflates beyond the metadata budget {limit}")
            if not inflater.eof:  # bytes after the stream end are tolerated: the Python Iceberg writer leaves three of the zlib checksum behind
                raise Unsupported("format conflict: a DEFLATE block of a manifest is truncated")
        if count > len(block):  # every record of the Iceberg schemas needs at least one byte
            raise Unsupported("format conflict: an Avro block count exceeds its bytes")
        decoded = 0
        for _ in range(count):
            record, decoded = _value(schema, block, decoded)
            records.append(record)
        if decoded != len(block):
            raise Unsupported("format conflict: trailing bytes in an Avro block")
        if data[pos : pos + 16] != sync:
            raise Unsupported("format conflict: an Avro sync marker mismatch")
        pos += 16
    return meta, records


def _entries(rows: list[Any], keys: frozenset[str], what: str) -> list[dict[str, Any]]:
    """The decoded datums as records with known fields only."""
    for row in rows:
        if not isinstance(row, dict):
            raise Unsupported(f"format conflict: a datum of {what} is not an Avro record")
        unknown = sorted(set(row) - keys)
        if unknown:
            raise Unsupported(f"{what} entry with unknown field {shown(unknown[0])}")
    return rows


def manifest_list(data: bytes, limit: int) -> list[dict[str, Any]]:
    """The manifest files the snapshot's manifest list names, in list order; each with a path, a length and a spec."""
    rows = _entries(avro_records(data, limit)[1], frozenset(MANIFEST_LIST_KEYS), "manifest list")
    for row in rows:
        length, spec, content = row.get("manifest_length"), row.get("partition_spec_id"), row.get("content") or 0  # null content: v1 lists, 0 for data
        if not isinstance(row.get("manifest_path"), str) or type(length) is not int or length < 0 or type(spec) is not int or content not in (0, 1):
            raise Unsupported("format conflict: a manifest list entry without a path, a byte length, a partition spec id or a known content")
        if content == 1:
            raise Unsupported("unsupported feature: a manifest of delete files is not supported")
    return rows


def manifest(data: bytes, limit: int) -> list[dict[str, Any]]:
    """The entries of one manifest file, in file order; a delete manifest is rejected before its entries."""
    meta, rows = avro_records(data, limit)
    content = meta.get("content")
    if content is not None and content != b"data":
        raise Unsupported("unsupported feature: a manifest of delete files is not supported")
    version = meta.get("format-version")
    if version is not None and version not in (b"1", b"2"):
        raise Unsupported(f"unsupported manifest format version {shown(version.decode('latin1'))}: supported are 1 and 2")
    return _entries(rows, frozenset(ENTRY_KEYS), "manifest")


def _fields(schema: Any) -> tuple[list[dict[str, Any]], dict[int, str]]:
    out: list[dict[str, Any]] = []
    columns: dict[int, str] = {}
    seen: set[str] = set()
    if not isinstance(schema, dict) or schema.get("type") != "struct" or not isinstance(schema.get("fields"), list):
        raise Unsupported("schema conflict: the table schema is not a struct")
    if not schema["fields"]:
        raise Unsupported("schema conflict: the table schema has no columns")
    for f in schema["fields"]:
        if not isinstance(f, dict) or set(f) - FIELD_KEYS:
            raise Unsupported("schema conflict: a column has unknown properties")
        name, kind, required, column_id = f.get("name"), f.get("type"), f.get("required"), f.get("id")
        if not isinstance(name, str) or unbindable_name(name):
            raise Unsupported("schema conflict: a column name is empty, too long, carries control characters or a signature")
        if name.lower() in seen:
            raise Unsupported(f"schema conflict: duplicate column {shown(name)}")
        seen.add(name.lower())
        if type(column_id) is not int or column_id <= 0 or column_id in columns:
            raise Unsupported(f"schema conflict: the column id of {name!r} is not a unique positive integer")
        columns[column_id] = name
        if isinstance(kind, dict):
            raise Unsupported(f"schema conflict: nested column {name!r}")
        if not isinstance(kind, str) or type(required) is not bool:
            raise Unsupported("schema conflict: a column has no plain type or required flag")
        datatype = map_datatype(kind)
        if datatype is None:
            raise Unsupported(f"schema conflict: column {name!r} has type {shown(kind)}, which has no Ossie datatype")
        out.append({"name": name, "physical": kind, "logical": None, "nullable": not required, "datatype": datatype})
    return out, columns


def _partition_keys(spec: Any, columns: dict[int, str]) -> list[str]:
    """The source columns of a partition spec; only identity transforms have a column as their key."""
    if not isinstance(spec, dict) or set(spec) - SPEC_KEYS or not isinstance(spec.get("fields"), list):
        raise Unsupported("unsupported partition spec: not a spec with a field list")
    keys: list[str] = []
    for f in spec["fields"]:
        if not isinstance(f, dict) or set(f) - SPEC_FIELD_KEYS:
            raise Unsupported("unsupported partition spec: a partition field has unknown properties")
        source = f.get("source-id")
        if type(source) is not int:
            raise Unsupported("unsupported partition spec: a partition field has no integer source column")
        if f.get("transform") != "identity":
            raise Unsupported(f"unsupported partition spec: transform {shown(f.get('transform'))} on column {shown(columns.get(source))}; only identity is supported")
        if source not in columns:
            raise Unsupported("schema conflict: a partition field is not a table column")
        keys.append(columns[source])
    return keys


def metadata(data: bytes, table: str) -> dict[str, Any]:
    """What the confirmed metadata file says about the current snapshot, checked against the table root ``table``
    (see ``resolve``): the table uuid, fields, partition keys by spec id, the current snapshot id and
    the manifest list path relative to the table root."""
    try:
        doc = json.loads(data, object_pairs_hook=_pairs)
    except ValueError as e:
        why = "carries a duplicate key" if str(e) == "duplicate mapping key" else "is not one JSON object"
        raise Unsupported(f"format conflict: the table metadata {why}") from None
    if not isinstance(doc, dict):
        raise Unsupported("format conflict: the table metadata is not one JSON object")
    unknown = sorted(set(doc) - METADATA_KEYS)
    if unknown:
        raise Unsupported(f"table metadata with unknown field {shown(unknown[0])}")
    version = doc.get("format-version")
    if type(version) is not int or version not in (1, 2):
        raise Unsupported(f"unsupported format version {shown(version)}: supported are 1 and 2")
    table_uuid = doc.get("table-uuid")
    if not isinstance(table_uuid, str) or not GUID.fullmatch(table_uuid):
        raise Unsupported("table metadata: the table uuid is not a UUID")
    location = doc.get("location")
    if not isinstance(location, str) or (location[:6] == "s3a://" and "s3://" + location[6:] or location).rstrip("/") != table:  # exactly the table root: no moved table, no foreign host
        raise Unsupported("table conflict: the metadata location is not the selected table root")
    current = doc.get("current-schema-id", 0)
    schemas = doc["schemas"] if "schemas" in doc else [doc.get("schema")]
    if not isinstance(schemas, list) or type(current) is not int:
        raise Unsupported("schema conflict: the schema list or the current schema id is malformed")
    chosen = [s for s in schemas if isinstance(s, dict) and s.get("schema-id", 0) == current]
    if len(chosen) != 1:
        raise Unsupported("schema conflict: the current schema is not exactly once in the schema list")
    fields, columns = _fields(chosen[0])
    specs: dict[int, list[str]] = {}
    for spec in doc.get("partition-specs") or []:
        if not isinstance(spec, dict) or set(spec) - SPEC_KEYS or type(spec.get("spec-id")) is not int:
            raise Unsupported("unsupported partition spec: not a spec with an id and a field list")
        specs[spec["spec-id"]] = _partition_keys(spec, columns)
    if not specs and doc.get("partition-spec") is not None:
        specs[0] = _partition_keys({"fields": doc["partition-spec"]}, columns)  # the deprecated v1 form
    snapshot_id = doc.get("current-snapshot-id")
    if snapshot_id is None or snapshot_id == -1:
        raise Unsupported("the table has no current snapshot: an empty table is not bound")
    if type(snapshot_id) is not int or snapshot_id < 0:
        raise Unsupported("table conflict: the current snapshot id is not a non-negative integer")
    snapshots = doc.get("snapshots") or []
    if not isinstance(snapshots, list):
        raise Unsupported("table conflict: the snapshots are not a list")
    matching = [s for s in snapshots if isinstance(s, dict) and s.get("snapshot-id") == snapshot_id]
    if len(matching) != 1:
        raise Unsupported("table conflict: the current snapshot is not exactly once in the snapshot list")
    refs = doc.get("refs")
    if refs is not None and not isinstance(refs, dict):
        raise Unsupported("table conflict: the snapshot references are not a map")
    main = refs.get("main") if isinstance(refs, dict) else None
    if isinstance(main, dict) and main.get("snapshot-id") != snapshot_id:
        raise Unsupported("table conflict: the main branch does not point at the current snapshot")
    extra = sorted(set(matching[0]) - SNAPSHOT_KEYS)
    if extra:  # inline manifests of old writers included: only a manifest list is read
        raise Unsupported(f"snapshot with unknown or unsupported field {shown(extra[0])}")
    manifest_list_path = matching[0].get("manifest-list")
    if not isinstance(manifest_list_path, str):
        raise Unsupported("snapshot without a manifest list: inline manifest lists are not supported")
    return {
        "table_uuid": table_uuid, "fields": fields, "specs": specs or {0: []}, "snapshot_id": snapshot_id,
        "manifest_list": resolve(manifest_list_path, table),
    }


class State:
    """The live data files of the current snapshot, assembled from its manifests."""

    def __init__(self, table: str):
        self.table = table
        self.live: dict[str, None] = {}
        self.deleted: set[str] = set()

    def entries(self, rows: list[dict[str, Any]], where: str) -> None:
        for row in rows:
            status = row.get("status")
            if type(status) is not int or status not in (0, 1, 2):
                raise Unsupported(f"format conflict: a manifest entry in {where} has a status outside 0 to 2")
            path = self._data_file(row.get("data_file"), where)
            if status == 2:
                self.deleted.add(path)
            elif path in self.live:
                raise Unsupported(f"table conflict: {shown(path)} is live in two manifest entries")
            else:
                self.live[path] = None

    def _data_file(self, data_file: Any, where: str) -> str:
        if not isinstance(data_file, dict) or set(data_file) - DATA_FILE_KEYS:
            raise Unsupported(f"format conflict: a manifest entry in {where} has no data file or one with unknown fields")
        path = resolve(data_file.get("file_path"), self.table)
        content = data_file.get("content", 0)
        if type(content) is not int or content not in (0, 1, 2):
            raise Unsupported(f"format conflict: a data file in {where} has a content outside 0 to 2")
        if content != 0 or any(data_file.get(key) is not None for key in DELETES):
            raise Unsupported(f"unsupported feature on {shown(path)}: delete files and deletion vectors are not supported")
        if not isinstance(data_file.get("file_format"), str) or data_file["file_format"].lower() != "parquet":  # the Python Iceberg writer spells the name in capitals
            raise Unsupported(f"unsupported data format {shown(data_file.get('file_format'))} on {shown(path)}: only Parquet data files are supported")
        return path

    def finish(self) -> list[str]:
        """The live files in path order; a file that is live and deleted contradicts the snapshot."""
        both = self.live.keys() & self.deleted
        if both:
            raise Unsupported(f"table conflict: {shown(min(both))} is live and deleted in the same snapshot")
        if not self.live:
            raise Unsupported("the table has no active file: an empty snapshot is not bound")
        return sorted(self.live)
