"""Repair pass regressions: one focused failing check per accepted finding, driven through the public surface."""

import asyncio
import decimal
import json
import os
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from obstore.store import MemoryStore
from recording import Recording, recording_root
from test_export import I4_FINDING
from test_hive import AMOUNT, EXPECTED_FIELD, write, z2_lake

import lake_discover
from lake_discover import export_ossie, inspect, inspection, inventory
from lake_discover._store import RootSpec, plan_root
from lake_discover.documents import parse_document
from lake_discover.inspection import map_datatype, validate_finding
from lake_discover.inventory import classify, scan, scan_store, validate_inventory

AMOUNT3 = pa.field("amount", pa.decimal128(12, 3), nullable=False)
OTHER = pa.field("other", pa.string())


def parquet_bytes(field, value="10.00"):
    import io

    buf = io.BytesIO()
    row = {"amount": decimal.Decimal(value)} if pa.types.is_decimal(field.type) else {"other": "x"}
    pq.write_table(pa.Table.from_pylist([row], schema=pa.schema([field])), buf)
    return buf.getvalue()


class Prefixed:
    """A store whose keys all lie below ``prefix`` (what S3Store/LocalStore built with a prefix do)."""

    def __init__(self, inner, prefix):
        self.inner, self.prefix = inner, prefix

    async def list_with_delimiter_async(self, prefix=""):
        res = await self.inner.list_with_delimiter_async(self.prefix + prefix)
        n = len(self.prefix)
        return {"objects": [dict(o, path=o["path"][n:]) for o in res["objects"]], "common_prefixes": [d[n:] for d in res["common_prefixes"]]}

    async def get_async(self, path, *, options=None):
        return await self.inner.get_async(self.prefix + path, options=options)


class FakeGet:
    """A GetResult stand-in: metadata, returned range and body."""

    def __init__(self, meta, range, body):
        self.meta, self.range, self.body = meta, range, body

    async def bytes_async(self):
        return self.body


async def identity_of(result):
    return result.meta, result.range, bytes(await result.bytes_async())


# ---- 1. S3 prefix applied once -------------------------------------------------------------


def test_s3_root_prefix_is_applied_once_in_scan_and_inspect(monkeypatch):
    lake = MemoryStore()
    for key, data in {
        "p/finance/actual.parquet": parquet_bytes(AMOUNT),
        "p/sales/year=2025/a.parquet": parquet_bytes(AMOUNT),
        "p/p/finance/actual.parquet": parquet_bytes(OTHER),  # a nested decoy one prefix deeper
        "p/p/sales/year=2025/a.parquet": parquet_bytes(OTHER),
    }.items():
        lake.put(key, data)
    spec = RootSpec("s3", "s3://lake/p/", "p/", None, {"store": "s3", "ref": None, "endpoint": "http://127.0.0.1:1"}, "lake")
    recording = Recording(Prefixed(lake, "p/"))
    spec.open = lambda: recording
    for module in (inventory, inspection):
        monkeypatch.setattr(module, "plan_root", lambda *a, **k: spec)
    inv = asyncio.run(scan("s3://lake/p/", endpoint_url="http://127.0.0.1:1", allow_http=True))
    kinds = {c["path"]: c["kind"] for c in inv["candidates"]}
    assert inv["root"] == "s3://lake/p/" and kinds == {".": "unknown", "finance/": "file-group", "finance/actual.parquet": "file", "sales/": "hive", "p/": "unknown", "p/finance/": "file-group", "p/finance/actual.parquet": "file", "p/sales/": "hive"}, kinds  # the decoy p/p/ is just a child directory "p/" of the real root
    rep = asyncio.run(inspect("s3://lake/p/", inv, path="finance/actual.parquet", name="actual", endpoint_url="http://127.0.0.1:1", allow_http=True))
    assert rep["status"] == "verified" and rep["fields"] == [EXPECTED_FIELD], rep["reason"]
    rep = asyncio.run(inspect("s3://lake/p/", inv, path="sales/", name="sales", endpoint_url="http://127.0.0.1:1", allow_http=True))
    assert rep["status"] == "verified" and rep["files"] == ["sales/year=2025/a.parquet"]
    assert recording.listed()[:2] == ["", "finance/"]  # store-relative, prefixed once by the store alone
    assert {r[0] for r in recording.ranges()} == {"finance/actual.parquet", "sales/year=2025/a.parquet"}  # never the decoy p/p/


# ---- 2. markers at any level, direct metadata, conflicts -------------------------------------


def test_marker_or_direct_metadata_added_after_the_scan_blocks_at_every_level(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    write(root / "finance" / "actual.parquet", "10.00")
    inv = asyncio.run(scan(str(root)))
    cases = {
        "finance/x.metadata.json": "file", "finance/_delta_log/": "dir", "finance/metadata/": "dir",
        "_delta_log/": "dir", "metadata/": "dir", "x.metadata.json": "file",
    }
    for rel, kind in cases.items():
        target = root / rel
        (target.mkdir() if kind == "dir" else target.write_text("{}"))
        finding, rec = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet"))
        assert finding["status"] == "blocked" and "marker" in finding["reason"], (rel, finding["reason"])
        assert rec.ranges() == [] and finding["files"] == [], rel
        target.rmdir() if kind == "dir" else target.unlink()


async def recording_run(root, monkeypatch, inv, path, *, mutate=None, **options):
    recording = recording_root(root, monkeypatch, mutate=mutate)
    return await inspection.inspect(str(root), inv, path=path, name="actual", **options), recording


def test_delta_plus_direct_iceberg_is_a_conflict_and_a_direct_hit_needs_no_confirmation():
    assert classify(["v1.metadata.json"], ["_delta_log/"])[:3] == ("conflict", "blocked", ["Delta and Iceberg hints at this level: _delta_log/ and *.metadata.json"])
    assert classify([], ["_delta_log/", "metadata/"])[:2] == ("conflict", "blocked")
    assert classify(["v1.metadata.json"], ["metadata/"])[:4] == ("iceberg", "candidate", ["*.metadata.json at this level: 1"], None)
    assert classify(["v1.metadata.json", "part.parquet"], [])[:2] == ("iceberg", "candidate")  # never loose files
    store = MemoryStore()
    for key in ("root/direct/metadata/00001.metadata.json", "root/direct/v1.metadata.json", "root/direct/data.parquet"):
        store.put(key, b"")
    inv = asyncio.run(scan_store(store, "root/", root="/lake", connection={"store": "file", "ref": None, "endpoint": None}))
    assert inv["used"]["calls"] == 2 and inv["candidates"][1]["kind"] == "iceberg"  # root and the table itself only
    assert not [c for c in inv["candidates"] if c["kind"] == "file"]


# ---- 3. explicit environment credentials, no fallback ----------------------------------------


def test_s3_roots_need_explicit_env_credentials_and_use_them_statically(tmp_path, monkeypatch):
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"):
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(ValueError, match="AWS_ACCESS_KEY_ID"):
        plan_root("s3://lake/p/", endpoint_url="http://127.0.0.1:9000", allow_http=True, connection_ref=None)
    with pytest.raises(ValueError, match="AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "lakedummy")
        plan_root("s3://lake/p/", endpoint_url="http://127.0.0.1:9000", allow_http=True, connection_ref=None)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "lakedummy123")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "tok")
    monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(tmp_path / "token"))  # a fallback source that must never be used
    built = {}

    class FakeS3:
        def __init__(self, bucket, **kwargs):
            built.update(bucket=bucket, **kwargs)

    monkeypatch.setattr("obstore.store.S3Store", FakeS3)
    plan_root("s3://lake/p/", endpoint_url="http://127.0.0.1:9000", allow_http=True, connection_ref=None).open()
    assert built == {"bucket": "lake", "prefix": "p/", "endpoint_url": "http://127.0.0.1:9000", "allow_http": True, "credential_provider": built["credential_provider"]}  # no static key words: the store would merge them with the environment
    assert built["credential_provider"]() == {"access_key_id": "lakedummy", "secret_access_key": "lakedummy123", "token": "tok", "expires_at": None}


# ---- 4. identity across reads: swap, append, disappearance, wrong response ------------------


def test_a_same_sized_swap_after_the_magic_read_is_incomplete(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    write(root / "finance" / "actual.parquet", "10.00")
    original = (root / "finance" / "actual.parquet").read_bytes()
    swapped = parquet_bytes(AMOUNT3, "10.000")
    assert len(original) == len(swapped)  # the swap defeats a size check: only identity catches it
    inv = asyncio.run(scan(str(root)))
    swapped_yet = False

    async def swap_after_magic(name, args, kwargs, attr):
        nonlocal swapped_yet
        result = await attr(*args, **kwargs)
        if name == "get_async" and kwargs["options"]["range"] == (0, 4):
            (root / "finance" / "actual.parquet").write_bytes(swapped)
            swapped_yet = True
        return result

    finding, rec = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet", mutate=swap_after_magic))
    assert swapped_yet and finding["status"] == "incomplete", finding
    assert "changed" in finding["reason"] and finding["files"] == finding["fields"] == []
    assert "DECIMAL(12,3)" not in json.dumps(finding)


def test_five_appended_bytes_after_the_magic_read_are_incomplete(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    write(root / "finance" / "actual.parquet", "10.00")
    inv = asyncio.run(scan(str(root)))

    async def append_after_magic(name, args, kwargs, attr):
        result = await attr(*args, **kwargs)
        if name == "get_async" and kwargs["options"]["range"] == (0, 4):
            with open(root / "finance" / "actual.parquet", "ab") as f:
                f.write(b"12345")
        return result

    finding, _ = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet", mutate=append_after_magic))
    assert finding["status"] == "incomplete" and "changed" in finding["reason"] and finding["files"] == []


def test_disappeared_file_and_wrong_response_are_incomplete_not_blocked(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    write(root / "finance" / "actual.parquet", "10.00")
    inv = asyncio.run(scan(str(root)))
    size = (root / "finance" / "actual.parquet").stat().st_size

    async def vanish_after_magic(name, args, kwargs, attr):
        result = await attr(*args, **kwargs)
        if name == "get_async" and kwargs["options"]["range"] == (0, 4):
            (root / "finance" / "actual.parquet").unlink()
        return result

    finding, _ = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet", mutate=vanish_after_magic))
    assert finding["status"] == "incomplete" and "(not-found)" in finding["reason"] and finding["files"] == []

    write(root / "finance" / "actual.parquet", "10.00")
    inv = asyncio.run(scan(str(root)))

    async def clamped_trailer(name, args, kwargs, attr):
        result = await attr(*args, **kwargs)
        if name == "get_async" and kwargs["options"]["range"] == (size - 8, size):
            meta, rng, body = await identity_of(result)
            return FakeGet(meta, (size - 8, size), body[:7])  # a server that delivers less than it says
        return result

    finding, _ = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet", mutate=clamped_trailer))
    assert finding["status"] == "incomplete" and "wrong response" in finding["reason"] and finding["files"] == []

    async def shifted_range(name, args, kwargs, attr):
        result = await attr(*args, **kwargs)
        if name == "get_async" and kwargs["options"]["range"] == (size - 8, size):
            meta, rng, body = await identity_of(result)
            return FakeGet(meta, (size - 9, size - 1), body)  # the right length, a different Content-Range
        return result

    finding, _ = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet", mutate=shifted_range))
    assert finding["status"] == "incomplete" and "wrong response" in finding["reason"]


def test_identity_is_compared_with_the_listing_and_across_reads(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    write(root / "finance" / "actual.parquet", "10.00")
    inv = asyncio.run(scan(str(root)))

    async def other_etag(name, args, kwargs, attr):
        result = await attr(*args, **kwargs)
        if name == "get_async":
            meta, rng, body = await identity_of(result)
            return FakeGet({**meta, "e_tag": '"another"'}, rng, body)
        return result

    finding, _ = asyncio.run(recording_run(root, monkeypatch, inv, "finance/actual.parquet", mutate=other_etag))
    assert finding["status"] == "incomplete" and "changed" in finding["reason"] and finding["files"] == []


# ---- 5. export targets, symlink roots, encoded separators, redaction --------------------------


def test_export_refuses_targets_inside_every_local_finding_root(tmp_path, capsys):
    root = tmp_path / "lake"
    root.mkdir()
    finding = tmp_path / "actual.yaml"
    finding.write_text(I4_FINDING.replace("root: /lake", f"root: {root}"))
    inside = root / "model.yaml"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding), "--model", "finance", "--out", str(inside)])
    assert code.value.code == 2 and not inside.exists() and "outside" in capsys.readouterr().err
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding), "--model", "finance", "--out", str(tmp_path / "model.yaml")])
    assert code.value.code == 0 and (tmp_path / "model.yaml").exists()


def test_symlink_roots_and_encoded_separators_are_rejected(tmp_path):
    real = tmp_path / "real"
    (real / "finance").mkdir(parents=True)
    write(real / "finance" / "actual.parquet", "10.00")
    (tmp_path / "link").symlink_to(real, target_is_directory=True)
    with pytest.raises(ValueError, match="symbolic link"):
        asyncio.run(scan(str(tmp_path / "link")))
    with pytest.raises(ValueError, match="symbolic link"):
        asyncio.run(scan(str(tmp_path / "link" / "finance")))
    with pytest.raises(ValueError):
        plan_root("s3://lake/a%2Fb", endpoint_url=None, allow_http=False, connection_ref=None)
    (real / "finance" / "a%2Fb.parquet").write_bytes(b"PAR1")
    inv = asyncio.run(scan(str(real)))
    assert [c["path"] for c in inv["candidates"]] == [".", "finance/", "finance/actual.parquet"] and inv["candidates"][1]["status"] == "incomplete"
    assert inv["status"] == "incomplete" and "not safely representable" in inv["candidates"][1]["evidence"][-1]
    (real / "finance" / "a%2Fb.parquet").unlink()
    inv = asyncio.run(scan(str(real)))
    with pytest.raises(ValueError):
        asyncio.run(inspect(str(real), inv, path="finance%2Factual.parquet", name="actual"))


def test_diagnostics_redact_document_keys_and_cli_arguments(tmp_path, capsys):
    signed = "X-Amz-Signature=SECRET123"  # a value that must never reach stderr or an exception
    doc = tmp_path / "doc.yaml"
    doc.write_text(f"version: 1\ntype: inventory\n{signed}: 1\n")
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(tmp_path), str(doc), "--path", "x", "--name", "y"])
    assert code.value.code == 2 and "SECRET123" not in capsys.readouterr().err
    doc.write_text(f"version: 1\nversion: 1\n{signed}: 1\n")
    with pytest.raises(ValueError) as info:
        parse_document(doc.read_text())
    assert "SECRET123" not in str(info.value)
    for args in (
        ["scan", str(tmp_path), "--format", f"https://h/x?{signed}"],
        ["scan", str(tmp_path), "--max-calls", signed],
        ["scan", str(tmp_path), "--out"],
        ["inspect", str(tmp_path), str(doc), "--path", signed],  # missing --name: argparse names it, not the value
    ):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(args)
        err = capsys.readouterr().err
        assert code.value.code == 2 and "SECRET123" not in err, err


# ---- 6. validation: suffix/format, budgets, connection values, bindings, types ---------------


def test_inventory_validation_covers_suffix_format_budget_and_connection(tmp_path):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    validate_inventory(inv)
    notes = tmp_path / "lake" / "finance" / "notes.txt"
    notes.write_text("x")
    base = asyncio.run(scan(str(root)))

    def with_candidate(**change):
        doc = json.loads(json.dumps(base))
        doc["candidates"] = [c | change if c["path"] == change["path"] else c for c in doc["candidates"]]
        return doc

    for bad in (
        with_candidate(path="finance/notes.txt", format="parquet"),
        with_candidate(path="finance/actual.parquet", format="unknown"),
        with_candidate(path="finance/actual.parquet", format="PARQUET"),
        base | {"budget": base["budget"] | {"concurrency": 0}},
        base | {"budget": base["budget"] | {"deadline_s": float("nan")}},
        base | {"budget": base["budget"] | {"max_calls": 1000.0}},
        base | {"used": base["used"] | {"calls": -1}},
        base | {"connection": {"store": "s3", "ref": None, "endpoint": None}},
        base | {"connection": {"store": "file", "ref": None, "endpoint": "https://host"}},
        base | {"connection": {"store": "file", "ref": None, "endpoint": "https://host/path?x=1"}},
        base | {"root": str(tmp_path / "lake" / ".." / "lake")},
        base | {"root": "relative/lake"},
        base | {"generated": 20261216},
    ):
        with pytest.raises(ValueError):
            validate_inventory(bad)
    s3_doc = json.loads(json.dumps(inv)) | {"root": "s3://lake/p/", "connection": {"store": "s3", "ref": "lake", "endpoint": "http://127.0.0.1:19001"}}
    validate_inventory(s3_doc)  # the loopback endpoint a MinIO run records stays valid
    with pytest.raises(ValueError):
        validate_inventory(s3_doc | {"connection": {"store": "s3", "ref": None, "endpoint": "http://127.0.0.1:19001/"}})  # not a bare origin
    with pytest.raises(ValueError):
        validate_inventory(s3_doc | {"root": "s3://lake/p"})  # not the canonical prefix form


def test_type_compatibility_follows_the_parquet_format():
    assert map_datatype("INT64", "DATE") is None and map_datatype("INT32", "DATE") == "Date"
    assert map_datatype("INT32", "INTEGER(8,true)") == "Integer" and map_datatype("INT32", "INTEGER(16,false)") == "Integer"
    assert map_datatype("INT32", "INTEGER(64,true)") is None and map_datatype("INT64", "INTEGER(32,true)") is None
    assert map_datatype("INT32", "INTEGER(8)") is None
    assert map_datatype("INT32", "DECIMAL(9,2)") == "Decimal" and map_datatype("INT32", "DECIMAL(10,2)") is None
    assert map_datatype("INT64", "DECIMAL(12,2)") == "Decimal" and map_datatype("INT64", "DECIMAL(19,2)") is None
    assert map_datatype("FIXED_LEN_BYTE_ARRAY(6)", "DECIMAL(12,13)") is None  # scale above precision
    assert map_datatype("INT32", "TIME(isAdjustedToUTC=true,unit=MILLIS)") == "Time" and map_datatype("INT32", "TIME(isAdjustedToUTC=true,unit=MICROS)") is None
    assert map_datatype("INT64", "TIME(isAdjustedToUTC=false,unit=NANOS)") == "Time"
    assert map_datatype("INT64", "TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS)") == "DateTimeTz" and map_datatype("INT32", "TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS)") is None
    assert map_datatype("BYTE_ARRAY", "STRING") == "String" and map_datatype("INT96", None) is None
    sales = parse_document(I4_FINDING.replace("name: sales", "name: Sales"))
    assert export_ossie([sales], model="finance")["datasets"][0]["name"] == "Sales"
    assert export_ossie([parse_document(I4_FINDING)], model="finance")["datasets"][0]["fields"][0]["datatype"] == "Decimal"  # INT64 DECIMAL(12,2)


def test_finding_bindings_need_parquet_files_and_valid_types(tmp_path):
    good = parse_document(I4_FINDING)
    validate_finding(good)
    for files in (["sales/year=2025/month=01/notes.txt", "sales/year=2026/month=02/b.parquet"], ["sales/year=2025/month=01/a.parquet", "sales/year=2026/month=02/b.txt"]):
        with pytest.raises(ValueError):
            validate_finding(good | {"files": files})
    with pytest.raises(ValueError):
        validate_finding(good | {"fields": [EXPECTED_FIELD | {"physical": "INT64", "logical": "DATE", "datatype": "Date"}]})
    with pytest.raises(ValueError):
        validate_finding(good | {"budget": good["budget"] | {"max_footer_bytes": 0}})
    with pytest.raises(ValueError):
        validate_finding(good | {"connection": {"store": "file", "ref": None, "endpoint": "https://host/x"}})
    with pytest.raises(ValueError, match="scan again"):
        validate_inventory({"version": "0", "type": "inventory"})


# ---- 7. bounded scheduling, deterministic marker allocation, range_bytes on admission -------


def test_scan_and_hive_enumeration_never_schedule_more_tasks_than_concurrency(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    for i in range(20):
        write(root / f"d{i:02d}" / "f.parquet", "1.00")
    for i in range(20):
        write(root / "sales" / f"year=200{i:02d}" / "a.parquet", "1.00")
    peak = 0
    real = inventory.lsd

    async def counting(store, prefix):
        nonlocal peak
        peak = max(peak, len(asyncio.all_tasks()) - 1)  # alive tasks besides the caller
        return await real(store, prefix)

    monkeypatch.setattr(inventory, "lsd", counting)
    asyncio.run(scan(str(root), concurrency=3))
    assert peak <= 3, peak
    inv = asyncio.run(scan(str(root)))
    peak = 0
    finding = asyncio.run(inspect(str(root), inv, path="sales/", name="sales", concurrency=3))
    assert finding["status"] == "verified" and peak <= 3, peak


def test_last_call_allocation_between_listing_and_marker_is_deterministic(monkeypatch):
    store = MemoryStore()
    for key in ("root/a/_delta_log/00000000000000000000.json", "root/b/f.parquet", "root/c/f.parquet", "root/d/f.parquet"):
        store.put(key, b"")
    for concurrency in (1, 2, 8):
        inv = asyncio.run(scan_store(store, "root/", root="/lake", connection={"store": "file", "ref": None, "endpoint": None}, max_calls=4, concurrency=concurrency))
        # root, a, b and c are listed in path order; d stays unvisited; a's marker would need the fifth call
        assert [c["path"] for c in inv["candidates"] if c["kind"] != "file"] == [".", "a/", "b/", "c/"], concurrency
        assert inv["unvisited"] == ["a/_delta_log/", "d/"] and inv["used"]["calls"] == 4, concurrency
        a = inv["candidates"][1]
        assert (a["kind"], a["status"]) == ("delta", "incomplete") and "budget exhausted before _delta_log/" in a["evidence"][-1], concurrency


def test_range_bytes_count_only_admitted_reads(tmp_path):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    # 6 listings, then magic and trailer of a.parquet: the footer of a.parquet would be the ninth call
    finding = asyncio.run(inspect(str(root), inv, path="sales/", name="sales", max_calls=8))
    assert finding["status"] == "incomplete" and finding["used"]["range_bytes"] == 12, finding["used"]
    assert finding["files"] == finding["fields"] == []


# ---- pass 3: lexical document roots, encoded separators, urllib echoes, identifiers, decimal capacity ----


def test_document_roots_are_validated_lexically_even_when_the_lake_is_now_a_symlink(tmp_path, capsys, monkeypatch):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    finding = asyncio.run(inspect(str(root), inv, path="finance/actual.parquet", name="actual"))
    shutil.rmtree(root)
    (tmp_path / "lake").symlink_to(tmp_path / "elsewhere", target_is_directory=True)  # the old lake moved away
    finding_file = tmp_path / "actual.yaml"
    finding_file.write_text(yaml.safe_dump(finding, sort_keys=False))
    with pytest.raises(SystemExit) as code:  # an old finding still exports, outside the lake
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "finance", "--out", str(tmp_path / "model.yaml")])
    assert code.value.code == 0 and (tmp_path / "model.yaml").exists(), capsys.readouterr().err
    with pytest.raises(SystemExit) as code:  # but never through the symlink into the lake's new location
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "finance", "--out", str(tmp_path / "lake" / "model.yaml")])
    assert code.value.code == 2 and not (tmp_path / "elsewhere" / "model.yaml").exists() and not (tmp_path / "lake" / "model.yaml").exists()

    def boom(*args, **kwargs):
        raise AssertionError("document validation must not probe the filesystem")

    for name in ("resolve", "exists", "is_symlink", "is_dir"):
        monkeypatch.setattr(Path, name, boom)
    monkeypatch.setattr(os, "lstat", boom)
    monkeypatch.setattr(os, "stat", boom)
    monkeypatch.setattr(os, "readlink", boom)
    validate_inventory(inv)
    validate_finding(finding)
    assert export_ossie([finding], model="finance")["datasets"][0]["name"] == "actual"
    with pytest.raises(ValueError, match="root"):  # lexically wrong roots still fail
        validate_inventory(inv | {"root": str(tmp_path / "lake" / ".." / "lake")})
        validate_inventory(inv | {"root": str(tmp_path / "lake") + "/"})
    monkeypatch.undo()
    with pytest.raises(ValueError, match="symbolic link"):  # the runtime check stays
        asyncio.run(scan(str(tmp_path / "lake")))


def test_file_urls_and_paths_with_encoded_separators_are_rejected_before_decoding(tmp_path):
    for root in (f"file://{tmp_path}/a%2Fb", f"file://{tmp_path}/a%5Cb", str(tmp_path / "a%2Fb"), str(tmp_path / "a%2fb"), str(tmp_path / "b%5cb")):
        with pytest.raises(ValueError) as info:
            plan_root(root, endpoint_url=None, allow_http=False, connection_ref=None)
        assert "a%2Fb" not in str(info.value) and "a%5Cb" not in str(info.value)
    with pytest.raises(ValueError):
        plan_root(f"file://{tmp_path}/a?x=1", endpoint_url=None, allow_http=False, connection_ref=None)


def test_invalid_endpoint_ports_and_ipv6_literals_do_not_echo_the_argument(tmp_path, capsys, monkeypatch):
    for var in ("AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_S3_EXPRESS"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "lakedummy")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "lakedummy123")
    for url in ("https://host:PORTSECRET", "https://[PORTSECRET", "https://host:PORTSECRET/x"):
        with pytest.raises(ValueError) as info:
            plan_root("s3://lake/p/", endpoint_url=url, allow_http=False, connection_ref=None)
        assert "PORTSECRET" not in str(info.value) and (info.value.__cause__ is None or "PORTSECRET" not in str(info.value.__cause__))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/p/", "--endpoint-url", "https://host:PORTSECRET"])
    assert code.value.code == 2 and "PORTSECRET" not in capsys.readouterr().err


@pytest.mark.parametrize("column, identifier", [("amount-usd", "amount_usd"), ("9amount", "c9amount"), ("a b", "a_b"), ("amount.parquet", "amount_parquet")])
def test_a_column_outside_the_identifier_alphabet_is_kept_and_derived(tmp_path, column, identifier):
    """Spec 0005 N1 and N2: the finding keeps the Parquet name; only the Ossie identifier is derived."""
    root = tmp_path / "lake"
    root.mkdir()
    pq.write_table(pa.Table.from_pylist([{column: decimal.Decimal("10.00")}], schema=pa.schema([pa.field(column, pa.decimal128(12, 2), nullable=False)])), root / "lake.parquet")
    inv = asyncio.run(scan(str(root)))
    finding = asyncio.run(inspect(str(root), inv, path="lake.parquet", name="x"))
    assert finding["status"] == "verified" and [f["name"] for f in finding["fields"]] == [column]
    assert lake_discover.export_ossie([finding], model="m")["datasets"][0]["fields"][0]["name"] == identifier


def test_decimal_precision_follows_the_physical_capacity(tmp_path):
    capacity = {  # the Parquet format table: largest precision the physical width can carry
        "FIXED_LEN_BYTE_ARRAY(6)": 14, "FIXED_LEN_BYTE_ARRAY(16)": 38, "FIXED_LEN_BYTE_ARRAY(17)": 40, "FIXED_LEN_BYTE_ARRAY(32)": 76,
        "INT32": 9, "INT64": 18,
    }
    for physical, top in capacity.items():
        assert map_datatype(physical, f"DECIMAL({top},2)") == "Decimal", physical
        assert map_datatype(physical, f"DECIMAL({top + 1},2)") is None, physical
    assert map_datatype("BYTE_ARRAY", "DECIMAL(76,2)") == "Decimal" and map_datatype("BYTE_ARRAY", "DECIMAL(100,0)") == "Decimal"  # no arbitrary cap
    assert map_datatype("BYTE_ARRAY", "DECIMAL(0,0)") is None and map_datatype("BYTE_ARRAY", "DECIMAL(10,11)") is None
    root = tmp_path / "lake"
    root.mkdir()
    wide = decimal.Decimal("1" * 38 + ".99")  # 40 digits with 2 decimals: a Decimal256 value
    pq.write_table(pa.Table.from_pylist([{"amount": wide}], schema=pa.schema([pa.field("amount", pa.decimal256(40, 2), nullable=False)])), root / "wide.parquet")
    inv = asyncio.run(scan(str(root)))
    finding = asyncio.run(inspect(str(root), inv, path="wide.parquet", name="wide"))
    assert finding["status"] == "verified" and finding["fields"] == [{"name": "amount", "physical": "FIXED_LEN_BYTE_ARRAY(17)", "logical": "DECIMAL(40,2)", "nullable": False, "datatype": "Decimal"}], finding
    good = parse_document(I4_FINDING)
    with pytest.raises(ValueError):
        validate_finding(good | {"fields": [EXPECTED_FIELD | {"physical": "FIXED_LEN_BYTE_ARRAY(6)", "logical": "DECIMAL(38,2)"}]})


# ---- pass 4: offline export never probes a saved root, raw-path symlink rejection, strict type syntax, withheld names ----


def _record_filesystem(touched: list) -> None:
    def wrap(obj, name):
        real = getattr(obj, name)

        def wrapped(path, *args, **kwargs):
            touched.append(str(path))
            return real(path, *args, **kwargs)

        setattr(obj, name, wrapped)

    for name in ("lstat", "stat", "readlink"):
        wrap(os, name)
    for name in ("realpath", "islink", "lexists"):
        wrap(os.path, name)


def test_cli_export_to_an_unrelated_target_never_probes_the_saved_root(tmp_path, capsys):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    finding = asyncio.run(inspect(str(root), inv, path="finance/actual.parquet", name="actual"))
    finding_file = tmp_path / "actual.yaml"
    finding_file.write_text(yaml.safe_dump(finding, sort_keys=False))
    (tmp_path / "out").mkdir()
    touched: list = []
    _record_filesystem(touched)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "finance", "--out", str(tmp_path / "out" / "model.yaml")])
    assert code.value.code == 0 and (tmp_path / "out" / "model.yaml").exists()
    saved = str(root)
    assert not [t for t in touched if t == saved or t.startswith(saved + "/")], touched  # an offline export never looks at the lake
    (tmp_path / "alias").symlink_to(root, target_is_directory=True)  # an alias directory pointing into the lake
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "finance", "--out", str(tmp_path / "alias" / "model.yaml")])
    assert code.value.code == 2 and not (root / "model.yaml").exists()
    shutil.rmtree(root)
    (tmp_path / "lake").symlink_to(tmp_path / "elsewhere", target_is_directory=True)  # the old lake became a link
    (tmp_path / "elsewhere").mkdir()
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "finance", "--out", str(tmp_path / "lake" / "model.yaml")])
    assert code.value.code == 2 and not (tmp_path / "elsewhere" / "model.yaml").exists()


def test_runtime_roots_reject_a_symlink_hidden_by_dotdot_and_accept_a_trailing_slash(tmp_path, capsys, monkeypatch):
    lake = z2_lake(tmp_path / "lake")
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    for root in (str(tmp_path / "link" / ".." / "lake"), f"file://{tmp_path}/link/../lake"):
        with pytest.raises(ValueError, match="symbolic link"):
            asyncio.run(scan(root))
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError, match="symbolic link"):
        asyncio.run(scan("link/../lake"))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(tmp_path / "link" / ".." / "lake"), "--format", "json"])
    assert code.value.code == 2 and "symbolic link" in capsys.readouterr().err
    for root in (lake.as_uri() + "/", str(lake) + "/"):  # a trailing slash on a directory root is accepted by the CLI
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", root, "--format", "json"])
        captured = capsys.readouterr()
        assert code.value.code == 0 and json.loads(captured.out)["root"] == str(lake), captured.err
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", lake.as_uri(), "--format", "json"])
    assert code.value.code == 0
    inv = json.loads(capsys.readouterr().out)
    validate_inventory(inv)
    with pytest.raises(ValueError):  # stored roots stay strict
        validate_inventory(inv | {"root": str(lake) + "/"})


def test_tampered_type_syntax_is_rejected_and_decimal256_is_unchanged(tmp_path, capsys):
    good = parse_document(I4_FINDING)  # INT64 DECIMAL(12,2)
    for physical, logical in (
        ("INT64", "DECIMAL(12,2,3)"), ("FIXED_LEN_BYTE_ARRAY(6", "DECIMAL(12,2)"), ("FIXED_LEN_BYTE_ARRAY(06)", "DECIMAL(12,2)"),
        ("FIXED_LEN_BYTE_ARRAY(6,)", "DECIMAL(12,2)"), ("FIXED_LEN_BYTE_ARRAY()", "DECIMAL(12,2)"), ("int64", "DECIMAL(12,2)"),
        ("INT64", "DECIMAL(12, 2)"), ("INT64", "DECIMAL(12,2))"), ("INT64", "decimal(12,2)"), ("INT64 ", "DECIMAL(12,2)"),
        ("INT64", "TIMESTAMP(isAdjustedToUTC=true,unit=MICROS,extra=1)"), ("INT64", "INTEGER(64,true,1)"), ("INT64", "DATE,INT64"),
    ):
        assert map_datatype(physical, logical) is None, (physical, logical)
        with pytest.raises(ValueError):
            validate_finding(good | {"fields": [EXPECTED_FIELD | {"physical": physical, "logical": logical}]})
    for physical, logical in (("INT64", "DECIMAL(12,2)"), ("FIXED_LEN_BYTE_ARRAY(17)", "DECIMAL(40,2)"), ("FIXED_LEN_BYTE_ARRAY(32)", "DECIMAL(76,0)")):
        assert map_datatype(physical, logical) == "Decimal", (physical, logical)
    finding_file = tmp_path / "tampered.yaml"
    finding_file.write_text(yaml.safe_dump(good | {"fields": [EXPECTED_FIELD | {"physical": "INT64", "logical": "DECIMAL(12,2,3)"}]}, sort_keys=False))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "finance", "--out", str(tmp_path / "model.yaml")])
    assert code.value.code == 2 and not (tmp_path / "model.yaml").exists()


def test_names_outside_the_alphabet_are_withheld_from_blocked_reasons(tmp_path, capsys):
    signed = "https://h/x?X-Amz-Signature=SECRET123&X-Amz-Credential=KEY"  # a column name
    signed_file = "part?X-Amz-Signature=SECRET123&X-Amz-Credential=KEY.txt"  # a plain-legal file name beside the data
    root = tmp_path / "lake"
    root.mkdir()
    pq.write_table(pa.Table.from_pylist([{signed: decimal.Decimal("10.00")}], schema=pa.schema([pa.field(signed, pa.decimal128(12, 2), nullable=False)])), root / "bad.parquet")
    write(root / "sales" / "year=2025" / signed_file, "1.00")  # the scan stops at the hive hint; inspect finds it
    write(root / "finance" / signed_file, "1.00")
    inv = asyncio.run(scan(str(root)))
    assert not any("SECRET123" in c["path"] for c in inv["candidates"])  # a signed query in a name is never persisted
    finance = next(c for c in inv["candidates"] if c["path"] == "finance/")
    assert finance["status"] == "incomplete" and "not safely representable" in " ".join(finance["evidence"])
    inv_file = tmp_path / "inventory.json"
    inv_file.write_text(json.dumps(inv))
    for path, name, status in (("bad.parquet", "bad", "blocked"), ("sales/", "sales", "incomplete")):  # a column name outside the alphabet; a signed file beside the data
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["inspect", str(root), str(inv_file), "--path", path, "--name", name, "--format", "json"])
        captured = capsys.readouterr()
        assert code.value.code == 3
        finding = json.loads(captured.out)
        assert finding["status"] == status and finding["files"] == finding["fields"] == []
        assert "SECRET123" not in captured.out + captured.err and "https://" not in captured.out
        assert "signature" in finding["reason"] or "not safely representable" in finding["reason"]
