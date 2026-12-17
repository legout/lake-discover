"""M11: Delta tables (T1, T2, T5, T6): the current state from the log alone, proven against an independent Delta reader.

Fixtures are written by deltalake, the independent reader from the dev group; the product never
imports it and reads only the bytes of ``_delta_log/`` that its budgeted store delivers. Synthetic
local data only.
"""

import asyncio
import builtins
import json
import os
import shutil
import subprocess
import sys
import urllib.parse
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import recording

import lake_discover
from lake_discover import _delta, find, inspect, inventory, scan
from lake_discover.inspection import validate_finding

deltalake = pytest.importorskip("deltalake", reason="the independent Delta reader (dev group) is not installed")

LOG = "_delta_log/"
DELTA: dict[str, Any] = {"as_format": "delta"}


def rows(*values):
    return pa.table({"amount": pa.array(values, pa.int64())})


def table(lake, values, *, name="orders", checkpoint_after=None, partition_by=None, configuration=None):
    """A Delta table written commit by commit by the independent reader: each value replaces the
    previous one, so the first commit adds A and the second removes A and adds B."""
    root = lake / name
    for i, value in enumerate(values):
        mode = "error" if i == 0 else "append" if partition_by else "overwrite"
        deltalake.write_deltalake(root, rows(value), mode=mode, partition_by=partition_by, configuration=configuration)
        if checkpoint_after == i:
            deltalake.DeltaTable(root).create_checkpoint()
    return root


def commit(root, version):
    return root / LOG / f"{version:020d}.json"


def checkpoint(root, version, part=None):
    name = f"{version:020d}.checkpoint.parquet" if part is None else f"{version:020d}.checkpoint.{part:010d}.0000000002.parquet"
    return root / LOG / name


def oracle(root):
    """What the independent reader resolves from the same directory: (version, active files relative to the table, current rows)."""
    t = deltalake.DeltaTable(root)
    files = sorted(os.path.relpath(urllib.parse.unquote(urllib.parse.urlparse(u).path), root.resolve()) for u in t.file_uris())
    return t.version(), files, sorted(t.to_pyarrow_dataset().to_table(columns=["amount"])["amount"].to_pylist())


def version_of(root):
    """The version the independent reader resolves, for tables without an amount column."""
    return deltalake.DeltaTable(root).version()


def amounts(paths, base):
    """The sum of the amount column, read from the files directly and never through inspect."""
    return sum(pq.read_table(Path(base) / p)["amount"][0].as_py() for p in paths)


def snapshot(root):
    return {str(p.relative_to(root)): (p.read_bytes(), p.stat().st_mtime_ns) for p in root.rglob("*") if p.is_file()}


def fetched(rec):
    """Store-relative paths of every GET a recorded inspection made."""
    return sorted(c[1] for c in rec.calls if c[0] in ("get_async", "get_range_async"))


def edit_commit(root, version, change):
    """Rewrite one commit: ``change`` maps the parsed actions to the actions to write."""
    path = commit(root, version)
    actions = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    path.write_text("".join(json.dumps(a) + "\n" for a in change(actions)))


def replace(actions, key, change):
    return [({key: change(a[key])} if key in a else a) for a in actions]


def one(actions, key):
    return next(a[key] for a in actions if key in a)


def delta(lake, inv, path="orders/", name="x", **options):
    return asyncio.run(inspect(str(lake), inv, path=path, name=name, **DELTA, **options))


def blocked(finding, reason):
    assert finding["status"] == "blocked" and reason in finding["reason"], finding
    assert finding["binding"] is None and finding["files"] == finding["fields"] == finding["partition_keys"] == []
    validate_finding(finding)


def test_add_remove_orphan_binds_only_the_current_files(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])  # version 0 adds A (10), version 1 removes A and adds B (20)
    pq.write_table(rows(5), root / "orphan-c.parquet")  # C: unreferenced beside the table
    inv = asyncio.run(scan(str(lake)))
    candidate = next(c for c in inv["candidates"] if c["path"] == "orders/")
    assert (candidate["kind"], candidate["status"]) == ("delta", "candidate")
    assert "newest 00000000000000000001.json" in candidate["evidence"][-1]
    before = snapshot(lake)
    finding = delta(lake, inv, name="orders")
    version, files, current = oracle(root)
    assert finding["version"] == 2 and finding["kind"] == "delta" and finding["status"] == "verified" and finding["reason"] is None
    assert finding["binding"] == {"format": "delta", "path": "orders/", "table_id": deltalake.DeltaTable(root).metadata().id, "version": 1}
    assert finding["binding"]["version"] == version == 1 and finding["files"] == ["orders/" + f for f in files]
    assert finding["partition_keys"] == [] and finding["fields"] == [{"name": "amount", "physical": "long", "logical": None, "nullable": True, "datatype": "Integer"}]
    assert current == [20] and amounts(finding["files"], lake) == 20  # the current value, as the independent reader reads it
    assert amounts([p.name for p in root.iterdir() if p.suffix == ".parquet"], root) == 35  # A, B and C lie side by side: a loose sum would be wrong
    assert finding["used"]["metadata_bytes"] == finding["used"]["range_bytes"] == sum(commit(root, v).stat().st_size for v in (0, 1))
    validate_finding(finding)
    assert lake_discover.export_ossie([finding], model="m")["datasets"][0]["source"] == "orders"
    assert snapshot(lake) == before  # the table, its log and the hint are untouched


def test_decoder_sees_only_budgeted_log_bytes(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    inv = asyncio.run(scan(str(lake)))
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", **DELTA))
    assert finding["status"] == "verified"
    assert fetched(rec) == [f"orders/{LOG}{v:020d}.json" for v in (0, 1)]  # commits only: A, B and no other object is read
    assert finding["used"]["metadata_bytes"] == sum(commit(root, v).stat().st_size for v in (0, 1))
    assert {c[0] for c in rec.calls} == {"list_with_delimiter_async", "get_async"} and len(rec.listed()) == 4  # the way, the table root, the log, the log again


def test_checkpoint_replaces_its_historic_commits_and_newer_commits_replay(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20], checkpoint_after=1)
    inv = asyncio.run(scan(str(lake)))
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", **DELTA))
    files = finding["files"]
    assert finding["status"] == "verified" and finding["binding"]["version"] == 1
    assert fetched(rec) == [f"orders/{LOG}{checkpoint(root, 1).name}"]  # not the commits the checkpoint replaces
    for v in (0, 1):
        commit(root, v).unlink()  # the checkpoint without its historic JSON commits
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", **DELTA))
    assert finding["status"] == "verified" and finding["binding"]["version"] == 1 and finding["files"] == files
    assert fetched(rec) == [f"orders/{LOG}{checkpoint(root, 1).name}"] and oracle(root)[:2] == (1, [f[len("orders/"):] for f in files])
    inv = asyncio.run(scan(str(lake)))  # a scan now sees a delta-marker: the checkpoint alone is still the state
    assert (next(c for c in inv["candidates"] if c["path"] == "orders/")["kind"]) == "delta-marker"
    assert delta(lake, inv)["binding"]["version"] == 1
    lake2 = tmp_path / "lake2"
    root2 = table(lake2, [10, 20], checkpoint_after=1)
    deltalake.write_deltalake(root2, rows(30), mode="overwrite")  # version 2 above the checkpoint
    for v in (0, 1):
        commit(root2, v).unlink()
    inv2 = asyncio.run(scan(str(lake2)))
    finding, rec = asyncio.run(recording.run(lake2, monkeypatch, inv2, "orders/", name="x", **DELTA))
    version, files, current = oracle(root2)
    assert finding["status"] == "verified" and finding["binding"]["version"] == version == 2
    assert finding["files"] == ["orders/" + f for f in files] and current == [30]
    assert fetched(rec) == [f"orders/{LOG}{checkpoint(root2, 1).name}", f"orders/{LOG}00000000000000000002.json"]


def split_checkpoint(root, version):
    """The classic multi-part form of one checkpoint: Spark's part and total in every file name."""
    single = checkpoint(root, version)
    t = pq.read_table(single)
    half = t.num_rows // 2
    parts = [checkpoint(root, version, p) for p in (1, 2)]
    pq.write_table(t.slice(0, half), parts[0])
    pq.write_table(t.slice(half), parts[1])
    single.unlink()
    return parts


def test_multipart_checkpoint_is_complete_only_through_its_file_names(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20], checkpoint_after=1)
    parts = split_checkpoint(root, 1)
    inv = asyncio.run(scan(str(lake)))
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", **DELTA))
    files = finding["files"]
    assert finding["status"] == "verified" and finding["binding"]["version"] == 1
    assert fetched(rec) == [f"orders/{LOG}{p.name}" for p in parts]
    for v in (0, 1):
        commit(root, v).unlink()  # the parts alone are the state
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", **DELTA))
    assert finding["status"] == "verified" and finding["files"] == files and fetched(rec) == [f"orders/{LOG}{p.name}" for p in parts]
    assert oracle(root)[:2] == (1, [f[len("orders/"):] for f in files])
    lake2 = tmp_path / "lake2"
    root2 = table(lake2, [10, 20], checkpoint_after=1)
    parts = split_checkpoint(root2, 1)
    expected = ["orders/" + f for f in oracle(root2)[1]]
    parts[1].unlink()  # incomplete: a write in progress is not used and no error by itself
    finding, rec = asyncio.run(recording.run(lake2, monkeypatch, asyncio.run(scan(str(lake2))), "orders/", name="x", **DELTA))
    assert finding["status"] == "verified" and finding["files"] == expected
    assert fetched(rec) == [f"orders/{LOG}{v:020d}.json" for v in (0, 1)]
    for v in (0, 1):
        commit(root2, v).unlink()  # nothing complete is left
    inv2 = asyncio.run(scan(str(lake2)))
    blocked(delta(lake2, inv2), "no commit and no complete checkpoint")
    (root2 / LOG / "_last_checkpoint").unlink()  # the hint the writer left behind; the reader refuses to guess without its checkpoint
    with pytest.raises(deltalake.exceptions.TableNotFoundError):
        oracle(root2)
    parts[0].rename(root2 / LOG / f"{1:020d}.checkpoint.0000000000.0000000002.parquet")
    blocked(delta(lake2, inv2), "malformed checkpoint name")


def test_log_gap_never_falls_back_to_an_older_version(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20, 30])
    inv = asyncio.run(scan(str(lake)))
    commit(root, 1).unlink()
    blocked(delta(lake, inv), "log gap: commit 00000000000000000001 is missing between 00000000000000000000 and 00000000000000000002")
    commit(root, 0).unlink()
    blocked(delta(lake, inv), "log gap: commit 00000000000000000000 is missing")
    lake2 = tmp_path / "lake2"
    root2 = table(lake2, [10, 20], checkpoint_after=1)
    deltalake.write_deltalake(root2, rows(30), mode="overwrite")
    deltalake.write_deltalake(root2, rows(40), mode="overwrite")  # versions 2 and 3 above the checkpoint at 1
    inv2 = asyncio.run(scan(str(lake2)))
    commit(root2, 2).unlink()
    blocked(delta(lake2, inv2), "log gap: commit 00000000000000000002 is missing between 00000000000000000002 and 00000000000000000003")  # neither version 1 nor 3


def test_log_changed_during_the_inspection_is_incomplete(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    inv = asyncio.run(scan(str(lake)))

    async def mutate(name, args, kwargs, attr):
        if name == "get_async" and not commit(root, 2).exists():  # a concurrent writer lands version 2 while version 1 is read
            shutil.copy(commit(root, 1), commit(root, 2))
        return await attr(*args, **kwargs)

    finding, _ = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", mutate=mutate, **DELTA))
    assert finding["status"] == "incomplete" and "changed during the inspection" in finding["reason"]
    assert finding["binding"] is None and finding["files"] == []
    validate_finding(finding)


def test_denied_commit_is_incomplete_without_partial_binding(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    inv = asyncio.run(scan(str(lake)))
    commit(root, 1).chmod(0)
    try:
        finding = delta(lake, inv)
    finally:
        commit(root, 1).chmod(0o644)
    assert finding["status"] == "incomplete" and "reading orders/_delta_log/00000000000000000001.json failed" in finding["reason"]
    assert finding["binding"] is None and finding["files"] == []
    validate_finding(finding)


def test_metadata_budget_is_cumulative_before_any_fetch(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    inv = asyncio.run(scan(str(lake)))
    total = sum(commit(root, v).stat().st_size for v in (0, 1))
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", max_metadata_bytes=total, **DELTA))
    assert finding["status"] == "verified" and finding["used"]["metadata_bytes"] == total == finding["used"]["range_bytes"]
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", max_metadata_bytes=total - 1, **DELTA))
    assert finding["status"] == "incomplete" and f"metadata budget {total - 1} exhausted before the log was read: {total} bytes in 2 log object(s)" in finding["reason"]
    assert fetched(rec) == [] and finding["binding"] is None and finding["used"]["metadata_bytes"] == 0  # the first commit alone would have fitted: nothing is read
    validate_finding(finding)
    with pytest.raises(ValueError):
        delta(lake, inv, max_metadata_bytes=0)
    deltalake.DeltaTable(root).create_checkpoint()
    inv = asyncio.run(scan(str(lake)))
    size = checkpoint(root, 1).stat().st_size
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", max_metadata_bytes=size, **DELTA))
    assert finding["status"] == "verified" and finding["used"]["metadata_bytes"] == size
    assert fetched(rec) == [f"orders/{LOG}{checkpoint(root, 1).name}"]  # the checkpoint is planned, not the commits


def test_scan_and_find_stay_listing_only(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    table(lake, [10, 20])
    spec = inventory.plan_root(str(lake), endpoint_url=None, allow_http=False, connection_ref=None)
    rec = recording.Recording(spec.open())
    spec.open = lambda: rec
    monkeypatch.setattr(inventory, "plan_root", lambda *a, **k: spec)
    asyncio.run(scan(str(lake)))
    assert {c[0] for c in rec.calls} == {"list_with_delimiter_async"}
    assert [c["path"] for c in asyncio.run(find(str(lake), format="delta"))["matches"]] == ["orders/"]


def test_partition_columns_stay_table_columns_and_the_root_can_be_the_table(tmp_path):
    lake = tmp_path / "lake"
    root = lake / "orders"
    deltalake.write_deltalake(root, pa.table({"amount": pa.array([10, 20], pa.int64()), "label": ["a", "b"]}), partition_by=["amount"])  # two partitions in one commit
    inv = asyncio.run(scan(str(lake)))
    finding = delta(lake, inv, name="orders")
    version, files, current = oracle(root)
    assert finding["status"] == "verified" and finding["binding"]["version"] == version == 0
    assert finding["partition_keys"] == ["amount"] and [f["name"] for f in finding["fields"]] == ["amount", "label"]
    assert finding["fields"][1] == {"name": "label", "physical": "string", "logical": None, "nullable": True, "datatype": "String"}
    assert finding["files"] == sorted("orders/" + f for f in files) and current == [10, 20] and all("/amount=" in f for f in finding["files"])
    validate_finding(finding)
    lake2 = tmp_path / "root"
    table(lake2, [10, 20], name=".")  # the scan root is the table itself
    finding = delta(lake2, asyncio.run(scan(str(lake2))), path=".", name="t")
    assert finding["status"] == "verified" and finding["binding"] == {"format": "delta", "path": ".", "table_id": deltalake.DeltaTable(lake2).metadata().id, "version": 1}
    assert finding["files"] == oracle(lake2)[1] and amounts(finding["files"], lake2) == 20


def test_tables_the_independent_reader_writes_outside_the_subset_block(tmp_path):
    lake = tmp_path / "lake"
    deltalake.write_deltalake(lake / "nested", pa.table({"tags": pa.array([[1, 2]], pa.list_(pa.int64()))}))
    table(lake, [1], name="dv", configuration={"delta.enableDeletionVectors": "true"})  # reader 3, writer 7, table features
    deltalake.write_deltalake(lake / "empty", rows())
    inv = asyncio.run(scan(str(lake)))
    for name, reason in (("nested", "nested column 'tags'"), ("dv", "unsupported protocol: reader version 3, writer version 7"), ("empty", "the table has no active file")):
        blocked(delta(lake, inv, path=f"{name}/"), reason)
    assert all(version_of(lake / name) == 0 for name in ("nested", "dv", "empty"))  # the independent reader reads all three


def test_hand_edited_logs_outside_the_subset_block(tmp_path):
    lake = tmp_path / "lake"
    dv = {"storageType": "u", "pathOrInlineDv": "f", "offset": 0, "sizeInBytes": 34, "cardinality": 1}
    def struct(kind):
        return json.dumps({"type": "struct", "fields": [{"name": "amount", "type": kind, "nullable": True, "metadata": {}}]})
    cases = [
        (lambda a: replace(a, "protocol", lambda p: {"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["deletionVectors"]}), "unsupported protocol"),
        (lambda a: replace(a, "protocol", lambda p: {"minReaderVersion": 2, "minWriterVersion": 5}), "unsupported protocol"),
        (lambda a: replace(a, "protocol", lambda p: {"minReaderVersion": 1, "minWriterVersion": 1, "readerFeatures": ["domainMetadata"]}), "table features"),
        (lambda a: replace(a, "add", lambda x: x | {"deletionVector": dv}), "deletion vectors"),
        (lambda a: replace(a, "add", lambda x: x | {"baseRowId": 0, "defaultRowCommitVersion": 0}), "row tracking"),
        (lambda a: replace(a, "add", lambda x: x | {"clusteringProvider": "liquid"}), "clustering"),
        (lambda a: replace(a, "add", lambda x: x | {"future": 1}), "add action with unknown fields"),
        (lambda a: a + [{"cdc": {"path": "c.parquet", "partitionValues": {}, "size": 1}}], "unsupported action 'cdc'"),
        (lambda a: a + [{"foo": {}}], "unsupported action 'foo'"),
        (lambda a: a + [{"add": {"path": "x.parquet"}, "remove": {"path": "x.parquet"}}], "exactly one named object"),
        (lambda a: replace(a, "metaData", lambda m: m | {"configuration": {"delta.columnMapping.mode": "name"}}), "unsupported table properties 'delta.columnMapping.mode'"),
        (lambda a: replace(a, "metaData", lambda m: m | {"configuration": {"delta.enableDeletionVectors": "true"}}), "unsupported table properties"),
        (lambda a: replace(a, "metaData", lambda m: m | {"format": {"provider": "orc", "options": {}}}), "unsupported data format 'orc'"),
        (lambda a: replace(a, "metaData", lambda m: m | {"schemaString": struct({"type": "array", "elementType": "long", "containsNull": True})}), "nested column 'amount'"),
        (lambda a: replace(a, "metaData", lambda m: m | {"schemaString": struct("binary")}), "type 'binary', which has no Ossie datatype"),
        (lambda a: replace(a, "metaData", lambda m: m | {"schemaString": struct("timestamp_ntz")}), "no Ossie datatype"),
        (lambda a: replace(a, "metaData", lambda m: m | {"partitionColumns": ["nope"]}), "a partition column is not a table column"),
        (lambda a: replace(a, "metaData", lambda m: m | {"id": "not a uuid!"}), "the table id is not a plain identifier"),
        (lambda a: replace(a, "metaData", lambda m: m | {"future": 1}), "table metadata action with unknown fields"),
    ]
    for i, (change, reason) in enumerate(cases):
        root = table(lake, [10, 20], name=f"t{i}")
        edit_commit(root, 0, change)
        blocked(delta(lake, asyncio.run(scan(str(lake))), path=f"t{i}/"), reason)
    root = table(lake, [10, 20], name="contradictions")  # contradictions between commits
    inv = asyncio.run(scan(str(lake)))
    original = commit(root, 1).read_bytes()
    metadata = one([json.loads(line) for line in commit(root, 0).read_text().splitlines()], "metaData")
    for change, reason in (
        (lambda a: a + [{"add": {"path": one(a, "add")["path"], "partitionValues": {}, "size": 1, "modificationTime": 1, "dataChange": True}}], "is added while active"),
        (lambda a: replace(a, "remove", lambda r: r | {"path": "gone.parquet"}), "'gone.parquet' is removed while not active"),
        (lambda a: a + [{"metaData": metadata | {"id": "00000000-0000-0000-0000-000000000000"}}], "the table id changes within the log"),
    ):
        commit(root, 1).write_bytes(original)
        edit_commit(root, 1, change)
        blocked(delta(lake, inv, path="contradictions/"), reason)


@pytest.mark.parametrize("path", ["../outside.parquet", "/outside.parquet", "s3://other-bucket/x.parquet", "a%2Fb.parquet", "a%20b.parquet", "a\\b.parquet", "", "a/./b.parquet", "a/../b.parquet"])
def test_unbindable_data_paths_block(tmp_path, monkeypatch, path):
    lake = tmp_path / "lake"
    root = table(lake, [10])
    pq.write_table(rows(99), lake / "outside.parquet")  # exists beside the table: never bound, never read
    edit_commit(root, 0, lambda actions: replace(actions, "add", lambda a: a | {"path": path}))
    inv = asyncio.run(scan(str(lake)))
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, inv, "orders/", name="x", **DELTA))
    blocked(finding, "data path rejected (")
    assert fetched(rec) == [f"orders/{LOG}00000000000000000000.json"]  # the only read object is the commit that names it


def test_unsupported_log_entries_block(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    inv = asyncio.run(scan(str(lake)))
    original = commit(root, 1).read_bytes()
    commit(root, 1).write_text("not json\n")
    blocked(delta(lake, inv), "format conflict: commit 00000000000000000001.json is not one JSON action per line")
    commit(root, 1).write_text("[1, 2]\n")
    blocked(delta(lake, inv), "is not exactly one named object")
    commit(root, 1).write_bytes(original)
    deltalake.DeltaTable(root).create_checkpoint()  # from here the checkpoint at 1 replaces commit 1
    inv = asyncio.run(scan(str(lake)))
    assert delta(lake, inv)["status"] == "verified"
    single = checkpoint(root, 1)
    t = pq.read_table(single)
    pq.write_table(t.append_column("v2", pa.array([None] * t.num_rows)), single)  # a v2 checkpoint column
    blocked(delta(lake, inv), "unsupported checkpoint column 'v2'")
    pq.write_table(t, single)
    (root / LOG / "00000000000000000005.checkpoint.0000000001.parquet").write_bytes(b"")  # a part without its total
    blocked(delta(lake, inv), "unsupported log entry '00000000000000000005.checkpoint.0000000001.parquet'")
    (root / LOG / "00000000000000000005.checkpoint.0000000001.parquet").unlink()
    (root / LOG / "_commits").mkdir()  # catalog-managed commits
    blocked(delta(lake, inv), "unsupported entry below orders/_delta_log: a directory")
    (root / LOG / "_commits").rmdir()
    single.write_bytes(b"PAR1 truncated")
    blocked(delta(lake, inv), "format conflict: a checkpoint is not decodable")


def test_conflicting_markers_never_select_or_pass(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    (root / "metadata").mkdir()  # an Iceberg hint beside the Delta log
    inv = asyncio.run(scan(str(lake)))
    candidate = next(c for c in inv["candidates"] if c["path"] == "orders/")
    assert (candidate["kind"], candidate["status"]) == ("conflict", "blocked")
    with pytest.raises(ValueError):
        delta(lake, inv)
    lake2 = tmp_path / "lake2"
    root2 = table(lake2, [10, 20])
    inv2 = asyncio.run(scan(str(lake2)))
    (root2 / "metadata").mkdir()  # the conflict appears after the scan
    blocked(delta(lake2, inv2), "marker found at orders/: Delta and Iceberg hints at this level")
    (root2 / "metadata").rmdir()
    (root2 / LOG).rename(root2 / "log-moved")
    blocked(delta(lake2, inv2), "the selection is now mixed, not a Delta table")
    shutil.rmtree(root2)
    (lake2 / "orders").mkdir()
    pq.write_table(rows(1), lake2 / "orders/a.parquet")
    pq.write_table(rows(2), lake2 / "orders/b.parquet")
    with pytest.raises(ValueError):  # a Parquet group is not a Delta candidate
        delta(lake2, asyncio.run(scan(str(lake2))))


def test_cli_matches_python_and_export_is_strict(tmp_path, capsys):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20])
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(asyncio.run(scan(str(lake)))))
    argv = ["inspect", str(lake), str(inv_file), "--path", "orders/", "--name", "orders", "--as", "delta", "--format", "json"]
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv)
    doc = json.loads(capsys.readouterr().out)
    assert exc.value.code == 0 and doc["binding"]["version"] == 1
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv + ["--progress", "--out", str(tmp_path / "progress.yaml")])
    assert exc.value.code == 0 and "Delta log: version 1, 2 log object(s) to read" in capsys.readouterr().err
    python = asyncio.run(inspect(str(lake), json.loads(inv_file.read_text()), path="orders/", name="orders", **DELTA))
    assert doc | {"generated": "", "used": {}} == python | {"generated": "", "used": {}}
    validate_finding(doc)
    finding_file = tmp_path / "f.json"
    finding_file.write_text(json.dumps(doc))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m"])
    assert exc.value.code == 0 and "source: orders" in capsys.readouterr().out
    commit(root, 0).unlink()
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv)
    assert exc.value.code == 3 and json.loads(capsys.readouterr().out)["status"] == "blocked"
    for patch in (
        {"binding": {"format": "parquet", "path": "orders/"}}, {"binding": python["binding"] | {"version": "1"}},
        {"binding": python["binding"] | {"table_id": "not a uuid!"}}, {"binding": python["binding"] | {"version": -1}},
        {"files": ["outside.parquet"]}, {"files": [python["files"][0], "../x.parquet"]}, {"partition_keys": ["nope"]},
        {"fields": [{"name": "amount", "physical": "array<long>", "logical": None, "nullable": True, "datatype": "Integer"}]},
        {"fields": [{"name": "amount", "physical": "long", "logical": None, "nullable": True, "datatype": "String"}]},
        {"fields": [{"name": "amount", "physical": "INT64", "logical": None, "nullable": True, "datatype": "Integer"}]},
        {"used": python["used"] | {"metadata_bytes": python["budget"]["max_metadata_bytes"] + 1}},
    ):
        with pytest.raises(ValueError):
            validate_finding(python | patch)
    finding_file.write_text(json.dumps(python | {"binding": python["binding"] | {"version": "1"}}))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m"])
    assert exc.value.code == 2 and "usage" not in capsys.readouterr().err


def test_delta_without_the_parquet_extra_fails_before_any_storage_access(tmp_path, monkeypatch):
    real_import = builtins.__import__

    def blocked(name, *args, **kwargs):
        if name.split(".")[0] == "pyarrow":
            raise ImportError("No module named 'pyarrow'")
        return real_import(name, *args, **kwargs)

    lake = tmp_path / "lake"
    table(lake, [10, 20])
    inv = asyncio.run(scan(str(lake)))
    rec = recording.recording_root(lake, monkeypatch)
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    monkeypatch.setattr(builtins, "__import__", blocked)
    with pytest.raises(ImportError, match="lake-discover\\[parquet\\]"):
        asyncio.run(inspect(str(lake), inv, path="orders/", name="x", **DELTA))
    assert rec.calls == []


def test_the_independent_reader_stays_out_of_the_product():
    src = Path(lake_discover.__file__).parent
    assert not any("deltalake" in p.read_text() for p in src.rglob("*.py"))
    runtime, groups = (src.parents[1] / "pyproject.toml").read_text().split("[dependency-groups]")
    assert "deltalake" not in runtime and "deltalake" in groups  # a dev dependency only: never mandatory, never an extra


# Review findings on M11: each test is the regression for one accepted finding.


@pytest.mark.parametrize(("values", "kept"), [([10, 20], [0]), ([10, 20, 30], [0, 1])])
def test_historical_commits_below_a_newer_checkpoint_do_not_block(tmp_path, values, kept):
    lake = tmp_path / "lake"
    root = table(lake, values, checkpoint_after=len(values) - 1)
    for v in range(len(values)):
        if v not in kept:
            commit(root, v).unlink()  # the checkpoint's own commit is gone while older commits remain
    inv = asyncio.run(scan(str(lake)))
    finding = delta(lake, inv)
    version, files, current = oracle(root)
    assert finding["status"] == "verified" and finding["binding"]["version"] == version == len(values) - 1
    assert finding["files"] == ["orders/" + f for f in files] and current == [values[-1]] and amounts(finding["files"], lake) == values[-1]
    newer = write_commit_by_hand(root, len(values), values[-1] + 10)  # the writer of the independent reader refuses to append here: its reader does not
    finding = delta(lake, asyncio.run(scan(str(lake))))
    version, files, current = oracle(root)
    assert finding["status"] == "verified" and finding["binding"]["version"] == version == len(values)
    assert finding["files"] == ["orders/" + f for f in files] and current == sorted([values[-1], values[-1] + 10]) and newer in finding["files"]


def write_commit_by_hand(root, version, value):
    """One valid commit that adds a Parquet file: the shape of commit 0's add with a new path, size and time."""
    add = one([json.loads(line) for line in commit(root, 0).read_text().splitlines()], "add")
    path = root / f"hand-{version}.parquet"
    pq.write_table(rows(value), path)
    commit(root, version).write_text(json.dumps({"commitInfo": {"timestamp": 1, "operation": "WRITE"}}) + "\n" + json.dumps({"add": add | {"path": path.name, "size": path.stat().st_size, "modificationTime": 1}}) + "\n")
    return f"orders/{path.name}"


def test_a_sparse_log_is_a_gap_without_expanding_the_version_range(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10])
    shutil.copy(commit(root, 0), root / LOG / f"{10**15:020d}.json")  # a commit at an absurd version: nothing lies between
    out = inspect_in_a_child(lake, lake.parent / "inv.json")
    assert out.startswith("blocked") and "log gap: commit 00000000000000000001 is missing" in out


def test_a_sparse_part_total_is_incomplete_without_allocating(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20], checkpoint_after=1)
    single = checkpoint(root, 1)
    single.rename(root / LOG / f"{1:020d}.checkpoint.0000000001.9999999999.parquet")  # a part total of ten digits
    out = inspect_in_a_child(lake, lake.parent / "inv.json")
    assert out.startswith("verified")  # the incomplete set is not used; the commits are the state


def inspect_in_a_child(lake, inv_file):
    """One inspection in a subprocess with a deadline: an allocation proportional to an untrusted number must not run."""
    inv_file.write_text(json.dumps(asyncio.run(scan(str(lake)))))
    script = "import asyncio,json,sys;from lake_discover import inspect;f=asyncio.run(inspect(sys.argv[1],json.load(open(sys.argv[2])),path='orders/',name='x',as_format='delta'));print(f['status'],f['reason'])"
    try:
        return subprocess.run([sys.executable, "-c", script, str(lake), str(inv_file)], capture_output=True, text=True, timeout=20, check=True).stdout
    except subprocess.TimeoutExpired:
        pytest.fail("the inspection hangs: a range proportional to an untrusted number was expanded")


def test_multipart_checkpoint_parts_must_agree_on_their_total(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20], checkpoint_after=1)
    single, t = checkpoint(root, 1), pq.read_table(checkpoint(root, 1))
    pq.write_table(t, root / LOG / f"{1:020d}.checkpoint.0000000001.0000000002.parquet")
    alias = root / LOG / f"{1:020d}.checkpoint.0000000001.0000000003.parquet"  # the same part index under another total
    pq.write_table(t, alias)
    single.unlink()
    inv = asyncio.run(scan(str(lake)))
    blocked(delta(lake, inv), "multi-part checkpoint parts at one version disagree on their total")  # never silently one alias
    alias.rename(root / LOG / f"{1:020d}.checkpoint.0000000002.0000000003.parquet")  # parts 1 and 2 under two totals
    blocked(delta(lake, inv), "multi-part checkpoint parts at one version disagree on their total")


def test_multipart_checkpoint_one_index_under_two_spellings_blocks(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    root = table(lake, [10, 20], checkpoint_after=1)
    first = split_checkpoint(root, 1)[0]  # part 1: the tombstone of A and the add of B; part 2: protocol and metadata
    t = pq.read_table(first)
    rows = t.to_pylist()
    rows[1]["add"]["path"] = rows[0]["remove"]["path"]  # the same index under the same total, spelled without leading zeros, adds A instead of B
    pq.write_table(pa.Table.from_pylist(rows, schema=t.schema), root / LOG / f"{1:020d}.checkpoint.1.2.parquet")
    finding, rec = asyncio.run(recording.run(lake, monkeypatch, asyncio.run(scan(str(lake))), "orders/", name="x", **DELTA))
    blocked(finding, "multi-part checkpoint parts at one version name one index twice")  # never one of the two add sets
    assert fetched(rec) == []  # rejected from the listing alone: no part is chosen or read


def test_partition_values_in_a_checkpoint_are_tuple_pairs(tmp_path):
    lake = tmp_path / "lake"
    root = lake / "orders"
    deltalake.write_deltalake(root, pa.table({"amount": pa.array([10, 20], pa.int64()), "label": ["a", "b"]}), partition_by=["amount"])
    deltalake.DeltaTable(root).create_checkpoint()  # its adds carry non-empty partition values as PyArrow map pairs
    inv = asyncio.run(scan(str(lake)))
    finding = delta(lake, inv)
    version, files, current = oracle(root)
    assert finding["status"] == "verified" and finding["binding"]["version"] == version
    assert finding["files"] == sorted("orders/" + f for f in files) and current == [10, 20] and finding["partition_keys"] == ["amount"]


def test_duplicate_keys_are_rejected_before_any_decoder_sees_them(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10])
    path = commit(root, 0)
    lines = path.read_text().splitlines()
    add = one([json.loads(line) for line in lines], "add")
    first = json.dumps({"add": add | {"path": "first.parquet"}})
    path.write_text("\n".join(lines[:-1] + [first.replace('"path": "first.parquet"', '"path": "first.parquet", "path": "second.parquet"')]) + "\n")
    inv = asyncio.run(scan(str(lake)))
    blocked(delta(lake, inv), "carries a duplicate key")  # a lenient reader would bind one of the two paths
    edit_commit(root, 0, lambda a: replace(a, "metaData", lambda m: m | {"schemaString": '{"type": "struct", "fields": [], "fields": []}'}))
    blocked(delta(lake, inv), "the schema string carries a duplicate key")
    with pytest.raises(_delta.Unsupported, match="duplicate key in partition values"):
        _delta._kv([("k", "1"), ("k", "2")], "partition values")  # a materialized map, as a classic checkpoint carries it


def test_checkpoint_tombstones_are_validated_though_never_replayed(tmp_path):
    root = table(tmp_path / "lake", [10, 20], checkpoint_after=1)
    t = pq.read_table(checkpoint(root, 1))
    columns = {name: [row for row in t.column(name).to_pylist() if row is not None] for name in t.column_names}
    dv = {"storageType": "u", "pathOrInlineDv": "f", "offset": 0, "sizeInBytes": 34, "cardinality": 1}
    for patch in ({"path": "../gone.parquet"}, {"path": "s3://other-bucket/gone.parquet"}, {"deletionVector": dv}, {"future": 1}):
        with pytest.raises(_delta.Unsupported):
            _delta.State().checkpoint(dict(columns, remove=[columns["remove"][0] | patch]))
    _delta.State().checkpoint(columns)  # the untampered tombstone passes


def test_an_empty_schema_is_rejected(tmp_path):
    lake = tmp_path / "lake"
    root = table(lake, [10])
    edit_commit(root, 0, lambda a: replace(a, "metaData", lambda m: m | {"schemaString": json.dumps({"type": "struct", "fields": []})}))
    blocked(delta(lake, asyncio.run(scan(str(lake)))), "the table schema has no columns")


@pytest.mark.parametrize(
    ("path", "category"),
    [
        ("X-Amz-Signature=SECRET", "signed query string"),
        ("../SECRET.parquet?X-Amz-Signature=SECRET", "empty, current or parent directory segment"),
        ("/SECRET/x.parquet", "absolute"),
        ("a%2FSECRET", "percent-encoded"),
        ("s3://SECRET/x.parquet", "scheme or drive"),
        ("a\\SECRET", "backslash separator"),
    ],
)
def test_rejected_paths_are_reported_by_category_only(tmp_path, path, category):
    lake = tmp_path / "lake"
    root = table(lake, [10])
    edit_commit(root, 0, lambda actions: replace(actions, "add", lambda a: a | {"path": path}))
    finding = delta(lake, asyncio.run(scan(str(lake))))
    blocked(finding, f"data path rejected ({category})")
    assert "SECRET" not in finding["reason"] and path not in finding["reason"]
