"""M12: Iceberg tables (T1, T3, T5, T6): the confirmed snapshot from metadata bytes alone, proven against an independent Iceberg reader.

Fixtures are written by pyiceberg through a catalog that only writes files below a local warehouse; the
product never imports it and reads only the bytes of the metadata file the caller confirmed, the
manifest list it names and that list's manifests, as its budgeted store delivers them. Synthetic
local data only; the one S3 test runs against the loopback endpoint under the proven sandbox.
"""

import asyncio
import builtins
import json
import shutil
import urllib.parse
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import recording

import lake_discover
from lake_discover import _iceberg, find, inspect, scan
from lake_discover.inspection import validate_finding

pytest.importorskip("pyiceberg", reason="the independent Iceberg reader (dev group) is not installed")
from pyiceberg.catalog import MetastoreCatalog
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO
from pyiceberg.partitioning import (
    UNPARTITIONED_PARTITION_SPEC,
    PartitionField,
    PartitionSpec,
)
from pyiceberg.schema import Schema
from pyiceberg.serializers import FromInputFile
from pyiceberg.table import CommitTableResponse, StaticTable, Table
from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField

ICEBERG: dict[str, Any] = {"as_format": "iceberg"}
METADATA = "metadata/"
AMOUNT = [{"name": "amount", "physical": "long", "logical": None, "nullable": True, "datatype": "Integer"}]


class BucketIO(PyArrowFileIO):
    """Writes an ``s3://lake/…`` table below a local directory: the metadata keeps the bucket URIs."""

    def __init__(self, root: Path):
        super().__init__()
        self.root = root

    def _file(self, location: str) -> PyArrowFile:
        scheme, netloc, path = self.parse_location(self._local(location), self.properties)
        return PyArrowFile(fs=self.fs_by_scheme(scheme, netloc), location=location, path=path, buffer_size=2**20)  # the bucket URI as location, a local path to read or write

    def _local(self, location: str) -> str:
        return location if location.startswith("file://") else (self.root / location.removeprefix("s3://lake/")).as_uri()

    def new_input(self, location: str) -> Any:
        return self._file(location)

    def new_output(self, location: str) -> Any:
        return self._file(location)


class LocalCatalog(NoopCatalog, MetastoreCatalog):
    """A catalog that only writes metadata files below one warehouse: no metastore, no network.
    With ``bucket`` the warehouse is ``s3://lake`` and every file goes to that local directory."""

    def __init__(self, warehouse: str, bucket: Path | None = None, **properties: str):
        super().__init__("local", **{"warehouse": warehouse, **properties})
        self.bucket, self.locations = bucket, {}

    def _get_default_warehouse_location(self, database_name: str, table_name: str) -> str:
        raise ValueError("the fixture catalog needs an explicit location")

    def _load_file_io(self, properties: Any = None, location: str | None = None) -> Any:
        return BucketIO(self.bucket) if self.bucket is not None else super()._load_file_io(properties or {}, location)

    def load_table(self, identifier: Any) -> Table:
        if tuple(identifier) not in self.locations:
            raise NoSuchTableError(f"{identifier}")
        location = self.locations[tuple(identifier)]
        io = self._load_file_io(location=location)
        return Table(tuple(identifier), FromInputFile.table_metadata(io.new_input(location)), location, io, self)

    def commit_table(self, table: Table, requirements: Any, updates: Any) -> CommitTableResponse:
        try:
            current = self.load_table(table.name())
        except NoSuchTableError:
            current = None
        staged = self._update_and_stage_table(current, table.name(), requirements, updates)
        if current and staged.metadata == current.metadata:
            return CommitTableResponse(**{"metadata": current.metadata, "metadata-location": current.metadata_location})
        self._write_metadata(metadata=staged.metadata, io=staged.io, metadata_path=staged.metadata_location)
        self.locations[tuple(table.name())] = staged.metadata_location
        return CommitTableResponse(**{"metadata": staged.metadata, "metadata-location": staged.metadata_location})


def rows(*values: int) -> pa.Table:
    return pa.table({"amount": pa.array(values, pa.int64())})


def table(lake: Path, operations: list[tuple[str, Any]], *, name="orders", partition_by=None, transform: Any = None, bucket: Path | None = None):
    """An Iceberg table written operation by operation by the independent writer: ``("append", df)``,
    ``("overwrite", df)`` or ``("delete", filter)``. With ``bucket`` the table lives at ``s3://lake/NAME``
    and is written below that directory. Returns (catalog, table directory): the catalog's last metadata
    location is what a real catalog would hand out as the current pointer."""
    warehouse = "s3://lake" if bucket is not None else lake.as_uri()
    root = (bucket if bucket is not None else lake) / name
    catalog = LocalCatalog(warehouse, bucket)
    location = warehouse.rstrip("/") if name == "." else f"{warehouse.rstrip('/')}/{name}"  # ".": the table is the scan root itself
    schema = Schema(NestedField(1, "amount", LongType(), required=False), schema_id=0)
    transform = IdentityTransform() if transform is None else transform
    spec = UNPARTITIONED_PARTITION_SPEC if partition_by is None else PartitionSpec(PartitionField(source_id=partition_by, field_id=1000, transform=transform, name=f"{transform}_amount"))
    t = MetastoreCatalog.create_table_transaction(catalog, ("ns", name), schema, location, spec, UNSORTED_SORT_ORDER, {"format-version": "2"}).commit_transaction()  # the staging of a metastore catalog: NoopCatalog only silences its other abstract methods
    for operation, argument in operations:
        t = catalog.load_table(("ns", name))
        if operation == "delete":
            t.delete(delete_filter=argument)
        else:
            getattr(t, operation)(argument)
    return catalog, root


def pointer(catalog: LocalCatalog, name="orders") -> str:
    """The confirmed metadata path as the caller gives it: the catalog's current pointer relative to the table root."""
    return METADATA + catalog.locations[("ns", name)].rsplit("/", 1)[-1]


def oracle(root: Path, metadata: str):
    """What the independent reader resolves from one metadata file below ``root``: (snapshot id, live files relative to the table, current rows)."""
    t = StaticTable.from_metadata((root / metadata).as_uri())
    files = sorted(urllib.parse.unquote(urllib.parse.urlparse(task.file.file_path).path).replace(f"{root}/", "") for task in t.scan().plan_files())
    return t.metadata.current_snapshot_id, files, sorted(t.scan().to_arrow()["amount"].to_pylist())


def amounts(paths, base) -> int:
    """The sum of the amount column over every row of the files, read directly and never through inspect."""
    return sum(sum(pq.read_table(Path(base) / p)["amount"].to_pylist()) for p in paths)


def snapshot(root: Path) -> dict:
    return {str(p.relative_to(root)): (p.read_bytes(), p.stat().st_mtime_ns) for p in root.rglob("*") if p.is_file()}


SIGNATURE = 4  # the bytes of Avro object container magic read before a manifest list or manifest is fetched whole


def fetched(rec) -> list[str]:
    """Store-relative paths of every GET a recorded inspection made."""
    return sorted(c[1] for c in rec.calls if c[0] in ("get_async", "get_range_async"))


def whole(rec) -> list[str]:
    """The objects a recorded inspection fetched whole (a range longer than the signature)."""
    return sorted(path for path, start, end in rec.ranges() if (start, end) != (0, SIGNATURE))


def signatures(rec) -> list[str]:
    """The objects whose signature a recorded inspection read."""
    return sorted(path for path, start, end in rec.ranges() if (start, end) == (0, SIGNATURE))


def iceberg(lake: Path, inv: dict, metadata_path: str, path="orders/", name="x", **options: Any) -> dict:
    return asyncio.run(inspect(str(lake), inv, path=path, name=name, metadata_path=metadata_path, **ICEBERG, **options))


def binding(root: Path, metadata_path: str, path="orders/") -> dict:
    doc = json.loads((root / metadata_path).read_bytes())
    return {"format": "iceberg", "path": path, "table_uuid": doc["table-uuid"], "metadata_path": (path if path != "." else "") + metadata_path, "snapshot_id": doc["current-snapshot-id"]}


def verified(finding: dict, files: list[str], keys=None, fields=None) -> None:
    assert finding["version"] == 2 and finding["kind"] == "iceberg" and finding["status"] == "verified" and finding["reason"] is None, finding
    assert finding["binding"] is not None and finding["files"] == files and finding["partition_keys"] == ([] if keys is None else keys), finding
    if fields is not None:
        assert finding["fields"] == fields
    validate_finding(finding)


def halted(finding: dict, status: str, reason: str) -> None:
    assert finding["status"] == status and reason in finding["reason"], finding
    assert finding["binding"] is None and finding["files"] == finding["fields"] == finding["partition_keys"] == []
    validate_finding(finding)


def blocked(finding: dict, reason: str) -> None:
    halted(finding, "blocked", reason)


def incomplete(finding: dict, reason: str) -> None:
    halted(finding, "incomplete", reason)


def chain(root: Path, metadata: str) -> tuple[bytes, str, list[str]]:
    """(metadata json bytes, manifest list path, manifest paths) that a metadata file leads to, read directly."""
    doc = json.loads((root / metadata).read_bytes())
    current = next(s for s in doc["snapshots"] if s["snapshot-id"] == doc["current-snapshot-id"])
    prefix = doc["location"].rstrip("/") + "/"
    list_path = current["manifest-list"].replace(prefix, "")
    manifests = [entry["manifest_path"].replace(prefix, "") for entry in _iceberg.manifest_list((root / list_path).read_bytes(), 1 << 20)]
    return (root / metadata).read_bytes(), list_path, manifests


def test_overwrite_with_orphans_binds_only_the_confirmed_snapshot(tmp_path):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10)), ("overwrite", rows(20))])  # A is added, then deleted while B is appended
    pq.write_table(rows(5), root / "orphan-c.parquet")  # C: unreferenced beside the table
    older = sorted((root / METADATA).glob("*.metadata.json"))[1]  # the metadata where A alone was current
    larger = METADATA + "zzzzzzzz-0000-0000-0000-000000000000.metadata.json"
    shutil.copy(older, root / larger)  # a lexically larger, stale metadata file: never the choice by its name
    current = pointer(catalog)
    assert sorted(p.name for p in (root / METADATA).glob("*.metadata.json"))[-2] == current[len(METADATA):]  # the catalog's pointer is not the largest name
    inv = asyncio.run(scan(str(lake)))
    candidate = next(c for c in inv["candidates"] if c["path"] == "orders/")
    assert (candidate["kind"], candidate["status"]) == ("iceberg", "candidate") and "*.metadata.json in metadata/: 4" in candidate["evidence"][-1]
    assert [c["path"] for c in asyncio.run(find(str(lake), format="iceberg"))["matches"]] == ["orders/"]
    before = snapshot(lake)
    finding = iceberg(lake, inv, current, name="orders")
    snapshot_id, files, current_rows = oracle(root, current)
    assert current_rows == [20]
    verified(finding, ["orders/" + f for f in files], fields=AMOUNT)
    assert finding["binding"] == binding(root, current) and finding["binding"]["snapshot_id"] == snapshot_id
    assert amounts(finding["files"], lake) == 20  # the current value, as the independent reader reads it
    assert amounts([f"orders/data/{p.name}" for p in (root / "data").glob("*.parquet")] + ["orders/orphan-c.parquet"], lake) == 35  # A, B and C lie side by side: a loose sum would be wrong
    body, list_path, manifests = chain(root, current)
    total = len(body) + (root / list_path).stat().st_size + sum((root / m).stat().st_size for m in manifests) + SIGNATURE * (1 + len(manifests))  # whole objects and one signature per Avro object
    assert finding["used"]["metadata_bytes"] == finding["used"]["range_bytes"] == total
    assert lake_discover.export_ossie([finding], model="m")["datasets"][0]["source"] == "orders"
    assert snapshot(lake) == before  # the table, its metadata and the orphans are untouched
    # The caller confirms the state: the older metadata and its larger-named copy bind A, as the reader reads them
    for stale in (METADATA + older.name, larger):
        stale_id, stale_files, stale_rows = oracle(root, stale)
        assert stale_rows == [10] and stale_id != snapshot_id
        verified(iceberg(lake, inv, stale), ["orders/" + f for f in stale_files])
    missing = iceberg(lake, inv, METADATA + "missing.metadata.json")
    incomplete(missing, "source missing: orders/metadata/missing.metadata.json is not listed in orders/metadata")


def test_decoder_sees_only_budgeted_metadata_bytes(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10, 11)), ("append", rows(20))])  # the current snapshot lists both manifests
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=current, **ICEBERG))
    assert finding["status"] == "verified" and len(finding["files"]) == 2
    body, list_path, manifests = chain(root, current)
    expected = sorted(["orders/" + current, "orders/" + list_path] + ["orders/" + m for m in manifests])
    assert whole(rec) == expected and signatures(rec) == expected[1:]  # the pointer, its list and its manifests: no data file, no older metadata; each Avro object by its signature first
    assert {c[0] for c in rec.calls} == {"list_with_delimiter_async", "get_async"} and rec.listed() == ["", "orders/", "orders/metadata/", "orders/metadata/"]  # the way, the root, the metadata directory, again
    assert finding["used"]["metadata_bytes"] == finding["used"]["range_bytes"] == len(body) + (root / list_path).stat().st_size + sum((root / m).stat().st_size for m in manifests) + SIGNATURE * (1 + len(manifests))
    # The decoders are pure functions of the delivered bytes, and the standard library needs no extra
    assert _iceberg.metadata(body, root.as_uri())["snapshot_id"] == finding["binding"]["snapshot_id"]
    assert _iceberg.avro_records((root / list_path).read_bytes(), 1 << 20)[0]["avro.codec"] == b"deflate"
    real_import = builtins.__import__

    def no_extra(name: str, *args: Any, **kwargs: Any) -> Any:
        if name.split(".")[0] == "pyarrow":
            raise ImportError("No module named 'pyarrow'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_extra)
    assert iceberg(lake, inv, current)["status"] == "verified"  # Iceberg metadata is JSON and Avro: the parquet extra is not needed


def test_no_confirmed_pointer_is_refused_before_any_access(tmp_path, monkeypatch, capsys):
    lake = tmp_path / "lake"
    table(lake, [("append", rows(10))])
    inv = asyncio.run(scan(str(lake)))
    rec = recording.recording_root(lake, monkeypatch)
    for options in ({"as_format": "iceberg"}, {"as_format": "iceberg", "metadata_path": "../x.metadata.json"}, {"as_format": "iceberg", "metadata_path": "s3://b/x.metadata.json"}, {"metadata_path": "metadata/x.metadata.json"}, {"as_format": "delta", "metadata_path": "metadata/x.metadata.json"}):
        with pytest.raises(ValueError):
            asyncio.run(inspect(str(lake), inv, path="orders/", name="x", **options))  # type: ignore[arg-type]
    with pytest.raises(ValueError):  # the scan root is not an Iceberg candidate, whatever pointer is given
        asyncio.run(inspect(str(lake), inv, path=".", name="x", as_format="iceberg", metadata_path="orders/metadata/x.metadata.json"))
    assert rec.calls == []  # nothing is listed or read without a confirmed, plain relative pointer
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(inv))
    for argv in (["--as", "iceberg"], ["--metadata-path", "orders/metadata/x.metadata.json"]):
        with pytest.raises(SystemExit) as exc:
            lake_discover.main(["inspect", str(lake), str(inv_file), "--path", "orders/", "--name", "x", "--format", "json", *argv])
        assert exc.value.code == 2 and "metadata_path" in capsys.readouterr().err


def test_delete_within_one_snapshot_excludes_the_deleted_file(tmp_path):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10, 20)), ("delete", "amount = 10")])  # copy-on-write: A is deleted and its remainder rewritten in one snapshot
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    finding = iceberg(lake, inv, current)
    snapshot_id, files, current_rows = oracle(root, current)
    assert current_rows == [20] and snapshot_id != json.loads((root / current).read_bytes())["snapshots"][0]["snapshot-id"]
    verified(finding, ["orders/" + f for f in files])
    assert len(finding["files"]) == 1 and finding["binding"] == binding(root, current)
    assert amounts([f"data/{p.name}" for p in (root / "data").glob("*.parquet")], root) == 50  # the deleted file (10 + 20) still lies beside its rewrite (20)


def expected_signatures(root: Path, list_path: str, manifests: list[str]) -> list[str]:
    return sorted(["orders/" + list_path] + ["orders/" + m for m in manifests])


def test_budget_is_cumulative_before_each_stage_and_never_binds_partly(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10, 11)), ("append", rows(20))])
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    body, list_path, manifests = chain(root, current)
    sizes = [len(body), (root / list_path).stat().st_size] + [(root / m).stat().st_size for m in manifests]
    signatures_needed = SIGNATURE * (1 + len(manifests))  # one per Avro object: the list and each manifest
    total = sum(sizes) + signatures_needed
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=current, max_metadata_bytes=total, **ICEBERG))
    assert finding["status"] == "verified" and finding["used"]["metadata_bytes"] == total
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=current, max_metadata_bytes=total - 1, **ICEBERG))
    incomplete(finding, f"metadata budget {total - 1} exhausted before the manifests were read: {total} bytes in {len(manifests)} metadata object(s)")
    assert whole(rec) == ["orders/" + current, "orders/" + list_path] and signatures(rec) == expected_signatures(root, list_path, manifests)  # the signatures passed, both manifests together do not fit: neither is read
    assert finding["used"]["metadata_bytes"] == sizes[0] + sizes[1] + signatures_needed
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=current, max_metadata_bytes=sizes[0] + SIGNATURE + sizes[1] - 1, **ICEBERG))
    incomplete(finding, f"metadata budget {sizes[0] + SIGNATURE + sizes[1] - 1} exhausted before the manifest list was read: {sizes[0] + SIGNATURE + sizes[1]} bytes in 1 metadata object(s)")
    assert whole(rec) == ["orders/" + current] and signatures(rec) == ["orders/" + list_path]  # the pointer and the list's signature fitted: the list is not read, nothing is bound
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=current, max_metadata_bytes=sizes[0] + SIGNATURE - 1, **ICEBERG))
    incomplete(finding, f"metadata budget {sizes[0] + SIGNATURE - 1} exhausted before the signature of orders/{list_path} was read: {sizes[0] + SIGNATURE} bytes in 1 metadata object(s)")
    assert whole(rec) == ["orders/" + current] and signatures(rec) == []  # the pointer alone fitted: the list's signature is not even read
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=current, max_metadata_bytes=sizes[0] - 1, **ICEBERG))
    incomplete(finding, "exhausted before the table metadata was read")
    assert fetched(rec) == [] and finding["used"]["metadata_bytes"] == 0
    with pytest.raises(ValueError):
        iceberg(lake, inv, current, max_metadata_bytes=0)


def test_missing_or_denied_objects_are_incomplete_without_a_partial_binding(tmp_path):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10, 11)), ("append", rows(20))])
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    _, list_path, manifests = chain(root, current)
    for target in (current[len(METADATA):], list_path[len(METADATA):], manifests[0][len(METADATA):], manifests[1][len(METADATA):]):
        gone = root / METADATA / target
        saved = gone.read_bytes()
        gone.unlink()  # an object the confirmed state needs is no longer stored
        incomplete(iceberg(lake, inv, current), f"source missing: orders/{METADATA}{target} is not listed in orders/metadata")
        gone.write_bytes(saved)
    for target in (list_path[len(METADATA):], manifests[1][len(METADATA):]):
        denied = root / METADATA / target
        denied.chmod(0)
        try:
            finding = iceberg(lake, inv, current)
        finally:
            denied.chmod(0o644)
        incomplete(finding, f"reading the signature of orders/{METADATA}{target} failed")  # the signature read comes first; the store decides between denied and error


def test_changed_objects_during_the_inspection_are_incomplete(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10)), ("overwrite", rows(20))])
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    _, list_path, manifests = chain(root, current)
    for target, on, mutate, reason in (
        (current[len(METADATA):], 2, lambda b: b[:-1] + bytes([b[-1] ^ 1]), "changed during the inspection"),  # replaced after the pointer was read: the re-list sees it
        (list_path[len(METADATA):], 2, lambda b: b[:-1] + bytes([b[-1] ^ 1]), "source changed while reading"),  # the same size, another object
        (manifests[0][len(METADATA):], 3, lambda b: b + b"x", "source changed while reading"),  # another size
    ):
        victim = root / METADATA / target
        original = victim.read_bytes()
        gets: list[int] = []

        async def concurrent_writer(name: str, args: Any, kwargs: Any, attr: Any, victim=victim, mutate=mutate, original=original, gets=gets, on=on) -> Any:
            if name == "get_async":  # a writer replaces an object while the ``on``-th GET is made: after the pointer was read
                gets.append(1)
                if len(gets) == on:
                    victim.write_bytes(mutate(original))
            return await attr(*args, **kwargs)

        finding, _ = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", mutate=concurrent_writer, metadata_path=current, **ICEBERG))
        assert len(gets) >= on and finding["status"] == "incomplete" and reason in finding["reason"], finding["reason"]
        assert finding["binding"] is None and finding["files"] == []
        victim.write_bytes(original)
    assert iceberg(lake, inv, current)["status"] == "verified"  # restored: the same pointer binds again


def _varint(n: int) -> bytes:
    n = (n << 1) ^ (n >> 63)
    out = bytearray()
    while n > 0x7F:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def avro_file(schema: dict, records: list[dict], *, codec: str | None = None, properties: dict[str, str] | None = None) -> bytes:
    """A minimal Avro object container file for hand-crafted manifests: int, long, string, nullable unions,
    arrays and records; one block, compressed only when ``codec`` says so."""
    def encode(schema: Any, value: Any) -> bytes:
        if isinstance(schema, list):
            if value is None:
                return _varint(schema.index("null"))
            return _varint(1 - schema.index("null")) + encode(schema[1 - schema.index("null")], value)
        kind = schema["type"] if isinstance(schema, dict) else schema
        if kind == "record":
            return b"".join(encode(f["type"], value[f["name"]]) for f in schema["fields"])
        if kind == "array":
            return _varint(len(value)) + b"".join(encode(schema["items"], item) for item in value) + b"\x00"
        if kind == "map":
            return _varint(len(value)) + b"".join(encode("string", key) + encode(schema["values"], item) for key, item in value.items()) + b"\x00"
        if kind in ("int", "long"):
            return _varint(value)
        if kind in ("string", "bytes"):
            data = value.encode() if kind == "string" else value
            return _varint(len(data)) + data
        raise ValueError(kind)

    def pair(key: str, value: bytes) -> bytes:
        return _varint(1) + encode("string", key) + encode("bytes", value)

    meta = {"avro.codec": codec or "null"} | (properties or {})
    data = b"".join(encode(schema, record) for record in records)
    sync = bytes(range(16))
    header = b"Obj\x01" + pair("avro.schema", json.dumps(schema).encode()) + b"".join(pair(k, v.encode()) for k, v in meta.items()) + b"\x00" + sync
    return header + _varint(len(records)) + _varint(len(data)) + data + sync


LIST_SCHEMA = {"type": "record", "name": "manifest_file", "fields": [
    {"name": "manifest_path", "type": "string"}, {"name": "manifest_length", "type": "long"}, {"name": "partition_spec_id", "type": "int"}, {"name": "content", "type": ["null", "int"]},
]}
ENTRY_SCHEMA = {"type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int"}, {"name": "snapshot_id", "type": ["null", "long"]},
    {"name": "data_file", "type": {"type": "record", "name": "data_file", "fields": [
        {"name": "content", "type": "int"}, {"name": "file_path", "type": "string"}, {"name": "file_format", "type": "string"},
        {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}}, {"name": "record_count", "type": "long"},
        {"name": "file_size_in_bytes", "type": "long"}, {"name": "equality_ids", "type": ["null", {"type": "array", "items": "long"}]},
        {"name": "referenced_data_file", "type": ["null", "string"]},
    ]}},
]}


def entry(path: str, *, status: int = 1, **fields: Any) -> dict:
    return {"status": status, "snapshot_id": 1, "data_file": {"content": 0, "file_path": path, "file_format": "parquet", "partition": {}, "record_count": 1, "file_size_in_bytes": 1, "equality_ids": None, "referenced_data_file": None} | fields}


def craft(root: Path, current: str, *manifests: dict, schema: dict = ENTRY_SCHEMA) -> str:
    """Rewrite the current metadata's manifest list by hand: each manifest dict names a file below the table
    (``path``), the URI the list carries for it (``uri``, by default the file's own), its entries (``rows``),
    the manifest's file properties (``props``) and the fields of its list entry (``list``)."""
    doc = json.loads((root / current).read_bytes())
    snapshot = next(s for s in doc["snapshots"] if s["snapshot-id"] == doc["current-snapshot-id"])
    list_path = snapshot["manifest-list"].replace(doc["location"].rstrip("/") + "/", "")
    rows_out = []
    for m in manifests:
        body = avro_file(m.get("schema", schema), m.get("rows", []), properties=m.get("props"))
        (root / m["path"]).write_bytes(body)
        rows_out.append({"manifest_path": (root / m["path"]).as_uri(), "manifest_length": len(body), "partition_spec_id": 0, "content": None} | m.get("list", {}) | ({"manifest_path": m["uri"]} if "uri" in m else {}))
    (root / list_path).write_bytes(avro_file(manifests[0].get("list_schema", LIST_SCHEMA) if manifests else LIST_SCHEMA, rows_out))
    return current


def edit(root: Path, current: str, change: Any) -> str:
    path = root / current
    path.write_text(json.dumps(change(json.loads(path.read_bytes()))))
    return current


def test_external_locations_and_unsupported_subset_block(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10)), ("append", rows(20))])
    current = pointer(catalog, root.name)
    inv = asyncio.run(scan(str(lake)))
    _, list_path, manifests = chain(root, current)
    other, future = manifests[1], manifests[0] + ".future"

    def simple(entries: list[dict], **more: Any) -> dict:  # one hand-written manifest in place of the second one
        return {"path": more.pop("path", other), "rows": entries} | more
    def raw(path: Path, data: bytes) -> str:  # a damaged or foreign object in place of a real one
        path.write_bytes(data)
        return current

    cases: list[tuple[Any, str]] = [
        (lambda: craft(root, current, simple([entry("data/x.parquet")], uri="s3://other-bucket/orders/metadata/m.avro")), "location rejected (external absolute path)"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")], list={"content": 1})), "a manifest of delete files is not supported"),
        (lambda: craft(root, current, simple([entry("data/x.parquet", content=2, equality_ids=[1])])), "delete files and deletion vectors are not supported"),
        (lambda: craft(root, current, simple([entry("data/x.parquet", referenced_data_file="data/y.parquet")])), "delete files and deletion vectors are not supported"),
        (lambda: craft(root, current, simple([entry("data/x.parquet", file_format="avro")])), "unsupported data format 'avro'"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")], props={"content": "deletes"})), "a manifest of delete files is not supported"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")], props={"format-version": "3"})), "unsupported manifest format version '3'"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")], list={"partition_spec_id": 7})), "name partition spec(s) [7]; the metadata lists [0]"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")]), simple([entry("data/y.parquet")])), "is listed twice"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")], list={"manifest_length": 1})), "bytes on the store and 1 in the manifest list"),
        (lambda: craft(root, current, simple([entry("data/x.parquet"), entry("data/x.parquet")])), "is live in two manifest entries"),
        (lambda: craft(root, current, simple([entry("data/x.parquet"), entry("data/x.parquet", status=2)])), "is live and deleted in the same snapshot"),
        (lambda: craft(root, current, simple([])), "the table has no active file"),
        (lambda: craft(root, current, simple([entry("data/x.parquet", status=3)])), "has a status outside 0 to 2"),
        (lambda: craft(root, current, simple([entry("../outside.parquet")])), "location rejected (empty, current or parent directory segment)"),
        (lambda: craft(root, current, simple([entry("data/a%2Fb.parquet")])), "location rejected (percent-encoded)"),
        (lambda: craft(root, current, simple([entry("data/x.parquet") | {"future": 1}], path=future, schema=ENTRY_SCHEMA | {"fields": ENTRY_SCHEMA["fields"] + [{"name": "future", "type": "int"}]})), "manifest entry with unknown field 'future'"),
        (lambda: craft(root, current, simple([entry("data/x.parquet")], list={"future": 1}, list_schema=LIST_SCHEMA | {"fields": [*LIST_SCHEMA["fields"], {"name": "future", "type": "int"}]})), "manifest list entry with unknown field 'future'"),
        (lambda: raw(root / current, (root / current).read_bytes().replace(b'"format-version":2', b'"format-version":2,"format-version":2', 1)), "carries a duplicate key"),
        (lambda: raw(root / current, b"not json"), "is not one JSON object"),
        (lambda: raw(root / list_path, b"Obj\x01\x00" + bytes(10)), "a truncated Avro file header"),
        (lambda: raw(root / list_path, b"OjX\x01" + bytes(40)), "not an Avro object container file"),
        (lambda: raw(root / list_path, avro_file(LIST_SCHEMA, [], codec="snappy")), "unsupported Avro codec 'snappy'"),
        (lambda: raw(root / list_path, avro_file(LIST_SCHEMA, [])[:-3] + b"\x00\x00\x00"), "sync marker mismatch"),
        (lambda: edit(root, current, lambda d: d | {"format-version": 3}), "unsupported format version 3"),
        (lambda: edit(root, current, lambda d: d | {"location": (lake / "elsewhere").as_uri()}), "the metadata location is not the selected table root"),
        (lambda: edit(root, current, lambda d: d | {"current-snapshot-id": 424242}), "the current snapshot is not exactly once in the snapshot list"),
        (lambda: edit(root, current, lambda d: d | {"refs": {"main": {"snapshot-id": 424242, "type": "branch"}}}), "the main branch does not point at the current snapshot"),
        (lambda: edit(root, current, lambda d: d | {"current-snapshot-id": -1}), "the table has no current snapshot"),
        (lambda: edit(root, current, lambda d: d | {"table-uuid": "not a uuid"}), "the table uuid is not a UUID"),
        (lambda: edit(root, current, lambda d: d | {"next-row-id": 5}), "table metadata with unknown field 'next-row-id'"),
        (lambda: edit(root, current, lambda d: d | {"snapshots": [s | {"manifests": ["x"]} for s in d["snapshots"]]}), "snapshot with unknown or unsupported field 'manifests'"),
        (lambda: edit(root, current, lambda d: d | {"schemas": [d["schemas"][0] | {"fields": [{"id": 1, "name": "amount", "type": {"type": "list", "element-id": 2, "element": "long", "element-required": True}, "required": False}]}]}), "nested column 'amount'"),
        (lambda: edit(root, current, lambda d: d | {"schemas": [d["schemas"][0] | {"fields": [{"id": 1, "name": "amount", "type": "uuid", "required": False}]}]}), "which has no Ossie datatype"),
        (lambda: edit(root, current, lambda d: d | {"schemas": [d["schemas"][0] | {"fields": [{"id": 1, "name": "amount", "type": "long", "required": False}, {"id": 2, "name": "Amount", "type": "long", "required": False}]}]}), "duplicate column 'Amount'"),
        (lambda: edit(root, current, lambda d: d | {"schemas": [d["schemas"][0] | {"fields": [{"id": 1, "name": "amount", "type": "long", "required": False}, {"id": 1, "name": "other", "type": "long", "required": False}]}]}), "is not a unique positive integer"),
        (lambda: edit(root, current, lambda d: d | {"partition-specs": [{"spec-id": 0, "fields": [{"source-id": 999, "field-id": 1000, "name": "x", "transform": "identity"}]}]}), "a partition field is not a table column"),
        (lambda: edit(root, current, lambda d: d | {"partition-specs": [{"spec-id": 0, "fields": [{"source-id": 1, "field-id": 1000, "name": "x", "transform": "year"}]}]}), "unsupported partition spec: transform 'year' on column 'amount'"),
    ]
    saved = snapshot(root)
    for change, reason in cases:
        finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=change(), **ICEBERG))
        blocked(finding, reason)
        assert all(not c[1].endswith(".parquet") for c in rec.calls if c[0].startswith("get"))  # a data file is never read, whatever the metadata says
        for p in snapshot(root):  # restored before the next control
            if p not in saved:
                (root / p).unlink()
        for p, (body, _) in saved.items():
            (root / p).write_bytes(body)
    restored = iceberg(lake, inv, current)
    assert restored["status"] == "verified", restored["reason"]  # restored


def test_identity_partition_and_the_root_as_table(tmp_path):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10)), ("append", rows(20))], partition_by=1)
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    finding = iceberg(lake, inv, current)
    snapshot_id, files, _ = oracle(root, current)
    verified(finding, ["orders/" + f for f in files], keys=["amount"])
    assert finding["binding"] == binding(root, current) | {"snapshot_id": snapshot_id}
    assert amounts(finding["files"], lake) == 30
    # A transform without a column as its key: the independent writer needs another extra to write one, so the spec is edited by hand
    edited = edit(root, current, lambda d: d | {"partition-specs": [{"spec-id": 0, "fields": [{"source-id": 1, "field-id": 1000, "name": "amount", "transform": "month"}]}]})
    blocked(iceberg(lake, inv, edited), "unsupported partition spec: transform 'month' on column 'amount'")
    root_dir = tmp_path / "root"
    catalog, _ = table(root_dir, [("append", rows(10)), ("overwrite", rows(20))], name=".")  # the scan root holds the table's metadata directory itself
    current = pointer(catalog, ".")
    finding = asyncio.run(inspect(str(root_dir), asyncio.run(scan(str(root_dir))), path=".", name="t", metadata_path=current, **ICEBERG))
    _, files, current_rows = oracle(root_dir, current)
    assert current_rows == [20]
    verified(finding, files)
    assert finding["binding"] == binding(root_dir, current, path=".") and amounts(finding["files"], root_dir) == 20



def test_cli_matches_python_and_export_is_strict(tmp_path, capsys):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10)), ("overwrite", rows(20))])
    current = pointer(catalog, root.name)
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(asyncio.run(scan(str(lake)))))
    argv = ["inspect", str(lake), str(inv_file), "--path", "orders/", "--name", "orders", "--as", "iceberg", "--metadata-path", current, "--format", "json"]
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv)
    doc = json.loads(capsys.readouterr().out)
    assert exc.value.code == 0 and doc["files"]
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv + ["--progress", "--out", str(tmp_path / "progress.yaml")])
    assert exc.value.code == 0 and f"Iceberg snapshot {doc['binding']['snapshot_id']}: 1 manifest(s) to read" in capsys.readouterr().err
    python = asyncio.run(inspect(str(lake), json.loads(inv_file.read_text()), path="orders/", name="orders", metadata_path=current, **ICEBERG))
    assert doc | {"generated": "", "used": {}} == python | {"generated": "", "used": {}}
    validate_finding(doc)
    finding_file = tmp_path / "f.json"
    finding_file.write_text(json.dumps(doc))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m"])
    assert exc.value.code == 0 and "source: orders" in capsys.readouterr().out
    (root / current).unlink()
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv)
    assert exc.value.code == 3 and json.loads(capsys.readouterr().out)["status"] == "incomplete"
    for patch in (
        {"binding": {"format": "delta", "path": "orders/"}}, {"binding": python["binding"] | {"snapshot_id": "1"}}, {"binding": python["binding"] | {"table_uuid": "nope"}},
        {"binding": python["binding"] | {"metadata_path": "orders/../x.metadata.json"}}, {"binding": python["binding"] | {"metadata_path": "other/metadata/x.metadata.json"}},
        {"files": ["outside.parquet"]}, {"files": python["files"] + ["orders/data/../x.parquet"]}, {"partition_keys": ["nope"]},
        {"fields": [{"name": "amount", "physical": "uuid", "logical": None, "nullable": True, "datatype": "String"}]},
        {"fields": [{"name": "amount", "physical": "long", "logical": None, "nullable": True, "datatype": "String"}]},
        {"fields": [{"name": "amount", "physical": "INT64", "logical": None, "nullable": True, "datatype": "Integer"}]},
        {"used": python["used"] | {"metadata_bytes": python["budget"]["max_metadata_bytes"] + 1}},
    ):
        with pytest.raises(ValueError):
            validate_finding(python | patch)  # type: ignore[typeddict-item]
    finding_file.write_text(json.dumps(python | {"binding": python["binding"] | {"snapshot_id": "1"}}))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m"])
    assert exc.value.code == 2 and "usage" not in capsys.readouterr().err


def test_conflicting_markers_and_the_way_block(tmp_path):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10))])
    current = pointer(catalog, root.name)
    (root / "_delta_log").mkdir()  # a Delta hint beside the Iceberg metadata
    inv = asyncio.run(scan(str(lake)))
    assert next(c for c in inv["candidates"] if c["path"] == "orders/")["kind"] == "conflict"
    with pytest.raises(ValueError):
        iceberg(lake, inv, current)
    (root / "_delta_log").rmdir()
    inv = asyncio.run(scan(str(lake)))
    (root / METADATA).rename(root / "metadata-moved")  # the marker disappears after the scan
    blocked(iceberg(lake, inv, current), "layout conflict at orders/: the selection is now unknown, not an Iceberg table")
    (root / "metadata-moved").rename(root / METADATA)
    pq.write_table(rows(1), lake / "orders.parquet")  # a loose Parquet file is not an Iceberg candidate
    with pytest.raises(ValueError):
        iceberg(lake, asyncio.run(scan(str(lake))), current, path="orders.parquet")


def test_the_independent_reader_stays_out_of_the_product():
    src = Path(lake_discover.__file__).parent
    assert not any("pyiceberg" in p.read_text() for p in src.rglob("*.py"))
    runtime, groups = (src.parents[1] / "pyproject.toml").read_text().split("[dependency-groups]")
    assert "pyiceberg" not in runtime and "pyiceberg" in groups  # a dev dependency only: never mandatory, never an extra


@pytest.mark.network
def test_absolute_s3_locations_resolve_below_the_root(sandbox):
    servers, work = sandbox
    server = servers["a"]
    bucket = work / "bucket"
    catalog, root = table(work, [("append", rows(10)), ("overwrite", rows(20))], bucket=bucket)  # written below the bucket directory, spelled s3://lake/orders/…
    current = pointer(catalog)
    assert json.loads((root / current).read_bytes())["location"] == "s3://lake/orders"
    for p in root.rglob("*"):
        if p.is_file():
            server.objects[f"orders/{p.relative_to(root)}"] = p.read_bytes()
    connection = {"endpoint_url": server.url, "allow_http": True, "access_key_id": "labkey", "secret_access_key": "labsecret"}
    inv = asyncio.run(scan("s3://lake", **connection))  # type: ignore[arg-type]
    assert next(c for c in inv["candidates"] if c["path"] == "orders/")["kind"] == "iceberg"
    finding = asyncio.run(inspect("s3://lake", inv, path="orders/", name="orders", metadata_path=current, **ICEBERG, **connection))  # type: ignore[arg-type]
    if finding["status"] != "verified":
        pytest.fail(finding["reason"])
    written = sorted((root / "data").glob("*.parquet"))
    assert len(written) == 2  # A was deleted by the overwrite and still lies beside B in the bucket
    live = [f"orders/{p.relative_to(root)}" for p in written if sum(pq.read_table(p)["amount"].to_pylist()) == 20]  # only B carries the current value
    verified(finding, live, fields=AMOUNT)
    assert finding["binding"] == binding(root, current) and finding["binding"]["metadata_path"] == "orders/" + current
    assert server.gets() and all(r["status"] == 206 for r in server.gets())  # whole metadata objects through ranged GETs
    assert not any(".parquet" in r["target"] for r in server.requests) and all(r["signed_by"] == "labkey" and r["signature_ok"] for r in server.requests)
    loose = asyncio.run(inspect("s3://lake", inv, path="orders/", name="orders", metadata_path=METADATA + "missing.metadata.json", **ICEBERG, **connection))  # type: ignore[arg-type]
    incomplete(loose, "source missing: orders/metadata/missing.metadata.json is not listed in orders/metadata")


# Review findings on M12: each test is the regression for one accepted finding.


def data_file_named_as_metadata(lake: Path, inv: dict, root: Path, current: str, monkeypatch: Any, *, where: str) -> tuple[dict, Any, Path]:
    """Point the metadata at the live Parquet data file instead of a metadata object: ``where`` is
    ``list`` (the snapshot's manifest list) or ``manifest`` (one entry of the list), with the size the
    listing reports, so that only the content can tell the two apart."""
    manifests = chain(root, current)[2]
    live = next((root / "data").glob("*.parquet"))
    pointer = current
    if where == "list":
        pointer = edit(root, current, lambda d: d | {"snapshots": [s | {"manifest-list": live.as_uri()} if s["snapshot-id"] == d["current-snapshot-id"] else s for s in d["snapshots"]]})
    else:
        craft(root, current, {"path": manifests[0][len(METADATA):], "uri": live.as_uri(), "list": {"manifest_length": live.stat().st_size}, "rows": [entry("data/x.parquet")]})
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", metadata_path=pointer, **ICEBERG))
    return finding, rec, live


@pytest.mark.parametrize("where", ["list", "manifest"])
def test_a_data_file_named_as_metadata_is_never_fetched_whole(tmp_path, monkeypatch, where):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10, 20))])
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    _, list_path, _ = chain(root, current)
    finding, rec, live = data_file_named_as_metadata(lake, inv, root, current, monkeypatch, where=where)
    meta_size = (root / current).stat().st_size  # after the metadata was rewritten
    blocked(finding, "is not an Avro object container file: nothing beyond its first 4 bytes is read")
    data = f"orders/data/{live.name}"
    if where == "list":  # the pointer named a data file as the manifest list: its magic was read, then the inspection stopped
        assert whole(rec) == [f"orders/{current}"] and signatures(rec) == [data]
        assert finding["used"]["metadata_bytes"] == finding["used"]["range_bytes"] == meta_size + SIGNATURE
    else:  # the manifest list named a data file as a manifest
        assert whole(rec) == [f"orders/{current}", f"orders/{list_path}"] and signatures(rec) == sorted([f"orders/{list_path}", data])
        assert finding["used"]["metadata_bytes"] == finding["used"]["range_bytes"] == meta_size + (root / list_path).stat().st_size + 2 * SIGNATURE
    assert live.stat().st_size > SIGNATURE and amounts([data[len("orders/"):]], root) == 30  # the 614-byte file holds the rows that were never fetched


@pytest.mark.parametrize(("schema", "datums"), [({"type": "array", "items": "string"}, [["metadata/x.avro"]]), ({"type": "int"}, [7]), ({"type": "map", "values": "long"}, [{"metadata": 1}])])
def test_a_non_record_writer_schema_blocks_instead_of_failing(tmp_path, capsys, schema, datums):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10))])
    current = pointer(catalog)
    list_path = chain(root, current)[1]
    (root / list_path).write_bytes(avro_file(schema, datums))  # a damaged writer left a list, a number or a map in place of a manifest list
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(asyncio.run(scan(str(lake)))))
    argv = ["inspect", str(lake), str(inv_file), "--path", "orders/", "--name", "x", "--as", "iceberg", "--metadata-path", current, "--format", "json"]
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv)
    assert exc.value.code == 3 and "internal error" not in capsys.readouterr().err  # a blocked finding, never exit code 1
    blocked(asyncio.run(inspect(str(lake), json.loads(inv_file.read_text()), path="orders/", name="x", metadata_path=current, **ICEBERG)), "the Avro writer schema is not a record schema")


def test_a_file_location_naming_the_table_root_is_rejected(tmp_path):
    lake = tmp_path / "lake"
    catalog, root = table(lake, [("append", rows(10)), ("append", rows(20))])
    current = pointer(catalog)
    inv = asyncio.run(scan(str(lake)))
    manifests = chain(root, current)[2]
    saved = snapshot(root)
    for location, reason in ((root.as_uri(), "the table root itself"), (root.as_uri() + "/", "the table root itself")):
        blocked(iceberg(lake, inv, craft(root, current, {"path": manifests[0][len(METADATA):], "rows": [entry(location)]})), f"location rejected ({reason})")
    for p, (body, _) in saved.items():
        (root / p).write_bytes(body)
    blocked(iceberg(lake, inv, edit(root, current, lambda d: d | {"snapshots": [s | {"manifest-list": root.as_uri()} if s["snapshot-id"] == d["current-snapshot-id"] else s for s in d["snapshots"]]})), "location rejected (the table root itself)")
