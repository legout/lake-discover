"""Inspection v1: exact Parquet ranges on an isolated buffer, the fresh way to one file, safe halts (I1–I4)."""

import asyncio
import decimal
import json
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import recording
import yaml
from obstore.exceptions import PermissionDeniedError
from test_repair import FakeGet, identity_of

import lake_discover
from lake_discover import cli, inspection, inventory
from lake_discover.documents import parse_document
from lake_discover.inspection import inspect, map_datatype, validate_finding

DECIMAL = pa.field("amount", pa.decimal128(12, 2), nullable=False)
OTHER = pa.field("other", pa.string())
COMMIT = "00000000000000000000.json"
EXPECTED_FIELD = {"name": "amount", "physical": "FIXED_LEN_BYTE_ARRAY(6)", "logical": "DECIMAL(12,2)", "nullable": False, "datatype": "Decimal"}


def value_for(i, f):
    if pa.types.is_decimal(f.type):
        return decimal.Decimal("10.00")
    if pa.types.is_fixed_size_binary(f.type):
        return bytes(f.type.byte_width)
    if pa.types.is_binary(f.type):
        return b"raw"
    return f"x{i}"


def write_parquet(path, fields, count=3):
    rows = [{f.name: value_for(i, f) for i, f in enumerate(fields)} for _ in range(count)]
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(fields)), path)
    raw = path.read_bytes()
    (length,) = struct.unpack("<i", raw[-8:-4])  # independent knowledge of the footer boundary
    return len(raw), length


def lake(tmp_path):
    root = tmp_path / "lake"
    (root / "finance").mkdir(parents=True)
    size, length = write_parquet(root / "finance" / "actual.parquet", [DECIMAL])
    write_parquet(root / "finance" / "budget.parquet", [OTHER])
    return root, size, length


def run(tmp_path, monkeypatch, inv, path, *, mutate=None, **options):
    return asyncio.run(recording.run(tmp_path / "lake", monkeypatch, inv, path, mutate=mutate, **options))


def recording_root(tmp_path, monkeypatch, *, mutate=None):
    return recording.recording_root(tmp_path / "lake", monkeypatch, mutate=mutate)


def test_decoder_reads_exactly_three_ranges_matching_the_independent_footer_boundary(tmp_path, monkeypatch):
    root, size, length = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet")
    assert (finding["status"], finding["reason"], finding["files"]) == ("verified", None, ["finance/actual.parquet"])
    assert finding["fields"] == [EXPECTED_FIELD]
    assert rec.listed() == ["", "finance/"]  # the way to the file, never an unchosen sibling
    assert rec.ranges() == [
        ("finance/actual.parquet", 0, 4), ("finance/actual.parquet", size - 8, size),
        ("finance/actual.parquet", size - 8 - length, size - 8),
    ]
    assert finding["used"]["range_bytes"] == 4 + 8 + length and finding["used"]["calls"] == 5
    assert {c[0] for c in rec.calls} == {"list_with_delimiter_async", "get_async"}  # no plain get, head or write
    assert all(c[2].get("options", {}).get("range") for c in rec.calls if c[0] == "get_async")  # every get is a ranged one
    validate_finding(finding)


def test_corrupted_footer_length_fails_before_the_third_range(tmp_path, monkeypatch):
    root, size, length = lake(tmp_path)
    bad = root / "finance" / "bad.parquet"
    raw = bytearray((root / "finance" / "actual.parquet").read_bytes())
    raw[-8:-4] = struct.pack("<i", length + 500)
    bad.write_bytes(raw)
    inv = asyncio.run(inventory.scan(str(root)))
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/bad.parquet")
    assert finding["status"] == "blocked" and "impossible footer length" in finding["reason"]
    assert [r[1:] for r in rec.ranges()] == [(0, 4), (size - 8, size)] and finding["files"] == finding["fields"] == []
    (root / "finance" / "short.parquet").write_bytes(b"PAR1" + struct.pack("<i", 500) + b"\0" * 16 + b"PAR1")
    inv = asyncio.run(inventory.scan(str(root)))
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/short.parquet")
    assert finding["status"] == "blocked" and finding["used"]["range_bytes"] == 12  # magic and trailer only


def test_public_check_from_another_directory_with_a_locked_sibling(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    (root / "locked").mkdir()
    (root / "locked" / "f.parquet").touch()
    inv = asyncio.run(inventory.scan(str(root)))

    async def deny_locked(name, args, kwargs, attr):
        if name == "list_with_delimiter_async" and args[0] == "locked/":
            raise PermissionDeniedError("denied")
        return await attr(*args, **kwargs)

    monkeypatch.chdir(tmp_path)
    recording = recording_root(tmp_path, monkeypatch, mutate=deny_locked)
    finding = asyncio.run(inspect("lake", inv, path="finance/actual.parquet", name="actual"))
    assert finding["status"] == "verified" and finding["root"] == str(root)
    assert "locked/" not in recording.listed()  # a denied sibling is never opened
    assert finding["files"] == ["finance/actual.parquet"] and finding["partition_keys"] == [] and finding["kind"] == "file"
    assert finding["budget"] == {"max_calls": 1000, "max_depth": 25, "deadline_s": 120.0, "call_timeout_s": 30.0, "concurrency": 8, "max_footer_bytes": 16777216}
    assert "budget" not in json.dumps(finding["files"]) and finding["name"] == "actual"
    validate_finding(finding)


def test_denied_on_the_way_prevents_release_without_ranges(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))

    async def deny_finances(name, args, kwargs, attr):
        if name == "list_with_delimiter_async" and args[0] == "finance/":
            raise PermissionDeniedError("x")
        return await attr(*args, **kwargs)

    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet", mutate=deny_finances)
    assert (finding["status"], finding["files"], finding["fields"]) == ("incomplete", [], [])
    assert finding["reason"] == "listing finance/ failed (denied): access denied" and rec.ranges() == []


def test_marker_added_after_the_scan_prevents_every_footer_access(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    (root / "finance" / "_delta_log").mkdir()
    (root / "finance" / "_delta_log" / COMMIT).touch()
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet")
    assert finding["status"] == "blocked" and "marker found" in finding["reason"]
    assert rec.ranges() == [] and finding["files"] == finding["fields"] == []


def test_late_marker_on_an_ancestor_blocks_before_any_range(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    (root / "_delta_log").mkdir()
    (root / "_delta_log" / COMMIT).touch()
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet")
    assert finding["status"] == "blocked" and "marker found on the way at ." in finding["reason"]
    assert rec.listed() == [""] and rec.ranges() == []


def test_symlink_appearing_in_the_parent_dir_and_vanished_source_leave_no_binding(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    (root / "outside").write_text("not a lake file")
    (root / "finance" / "link.parquet").symlink_to(root / "outside")
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet")
    assert finding["status"] == "incomplete" and "symlink" in finding["reason"] and rec.ranges() == []
    (root / "finance" / "link.parquet").unlink()
    (root / "finance" / "actual.parquet").unlink()
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet")
    assert finding["status"] == "incomplete" and "no longer listed" in finding["reason"] and rec.ranges() == []


def test_too_large_footer_is_a_budget_limit_without_partial_binding(tmp_path, monkeypatch):
    root, size, length = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    finding, rec = run(tmp_path, monkeypatch, inv, "finance/actual.parquet", max_footer_bytes=length - 1)
    assert finding["status"] == "incomplete" and "above max_footer_bytes" in finding["reason"]
    assert [r[1:] for r in rec.ranges()] == [(0, 4), (size - 8, size)] and finding["used"]["range_bytes"] == 12
    assert finding["files"] == finding["fields"] == []


def test_changed_identity_wrong_content_and_timeout_leave_no_binding(tmp_path, monkeypatch):
    root, size, length = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))

    def listed_size(shift):
        async def mutate(name, args, kwargs, attr):
            res = await attr(*args, **kwargs)
            if name == "list_with_delimiter_async" and args[0] == "finance/":
                res["objects"] = [dict(o, size=o["size"] + shift) if o["path"].endswith("actual.parquet") else o for o in res["objects"]]
            return res

        return mutate

    for shift in (-16, 16):  # the listing disagrees with the object: a changed source, never a format verdict
        finding, _ = run(tmp_path, monkeypatch, inv, "finance/actual.parquet", mutate=listed_size(shift))
        assert finding["status"] == "incomplete" and "source changed" in finding["reason"] and finding["files"] == []

    async def wrong_content(name, args, kwargs, attr):  # consistent identity, range and length: the bytes are the object's
        result = await attr(*args, **kwargs)
        if name == "get_async" and kwargs["options"]["range"] == (size - 8 - length, size - 8):
            meta, rng, body = await identity_of(result)
            return FakeGet(meta, rng, bytes(16) + body[16:-16] + bytes(16))
        return result

    finding, _ = run(tmp_path, monkeypatch, inv, "finance/actual.parquet", mutate=wrong_content)
    assert finding["status"] == "blocked" and "not decodable" in finding["reason"] and finding["fields"] == []

    async def slow(name, args, kwargs, attr):
        if name == "get_async":
            await asyncio.sleep(1)  # the body, not only the headers
        return await attr(*args, **kwargs)

    finding, _ = run(tmp_path, monkeypatch, inv, "finance/actual.parquet", mutate=slow, call_timeout_s=0.05)
    assert finding["status"] == "incomplete" and "timed out after 0.05s" in finding["reason"] and finding["files"] == []


def test_errors_at_their_boundary_before_the_first_call(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    v0 = {"version": 0, **{k: v for k, v in inv.items() if k != "version"}}
    foreign = inv | {"connection": {"store": "s3", "ref": None, "endpoint": None}}
    for bad in (v0, foreign):
        with pytest.raises(ValueError):
            asyncio.run(inspect(str(root), bad, path="finance/actual.parquet", name="actual"))
    with pytest.raises(ValueError, match="does not match"):  # another root than the inventory's
        asyncio.run(inspect(str(root / "sales"), inv, path="finance/actual.parquet", name="actual"))
    for path, name in (
        ("../outside", "actual"), ("/abs/x.parquet", "actual"), ("finance/", "actual"), ("finance/actual.PARQUET", "actual"),
        ("finance", "actual"), ("finance/actual.parquet", "9bad"), ("finance/actual.parquet", "a b"), ("finance/budget.parquet", ""),
    ):
        with pytest.raises(ValueError):
            asyncio.run(inspect(str(root), inv, path=path, name=name))
    with pytest.raises(ValueError, match="duplicate"):
        asyncio.run(inspect(str(root), parse_document(json.dumps(inv).replace('"version": 1', '"version": 1, "version": 1', 1)), path="x", name="actual"))
    with pytest.raises(ValueError, match="anchors"):
        parse_document("version: &a 1\ntype: inventory\nx: *a\n")
    with pytest.raises(ValueError, match="non-finite"):
        parse_document("a: .nan\n")
    exploding = inventory.plan_root(str(root), endpoint_url=None, allow_http=False, connection_ref=None)
    exploding.open = lambda: (_ for _ in ()).throw(AssertionError("no storage access before validation"))
    monkeypatch.setattr(inspection, "plan_root", lambda *a, **k: exploding)
    with pytest.raises(ValueError):
        asyncio.run(inspect(str(root), {"version": 0}, path="x", name="actual"))


def test_missing_extra_is_reported_without_storage_access(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))
    spec = inventory.plan_root(str(root), endpoint_url=None, allow_http=False, connection_ref=None)
    spec.open = lambda: (_ for _ in ()).throw(AssertionError("the source must not be opened"))
    monkeypatch.setattr(inspection, "plan_root", lambda *a, **k: spec)
    monkeypatch.setattr(inspection, "_decoder", lambda: (_ for _ in ()).throw(ImportError("needs the optional extra")))
    with pytest.raises(ImportError, match="optional extra"):
        asyncio.run(inspect(str(root), inv, path="finance/actual.parquet", name="actual"))


def test_cancellation_propagates_without_orphans(tmp_path, monkeypatch):
    root, _, _ = lake(tmp_path)
    inv = asyncio.run(inventory.scan(str(root)))

    async def slow(name, args, kwargs, attr):
        await asyncio.sleep(10)
        return await attr(*args, **kwargs)

    async def scenario():
        recording_root(tmp_path, monkeypatch, mutate=slow)
        task = asyncio.create_task(inspect(str(tmp_path / "lake"), inv, path="finance/actual.parquet", name="actual"))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.01)
        assert not [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]  # no orphaned storage work

    async def scenario_cli():  # the CLI path ends without a new target on KeyboardInterrupt
        out = tmp_path / "finding.yaml"

        def abort(coro):
            coro.close()
            raise KeyboardInterrupt

        monkeypatch.setattr(cli.asyncio, "run", abort)
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["inspect", str(root), str(write_inventory(tmp_path, inv)), "--path", "finance/actual.parquet", "--name", "actual", "--out", str(out)])
        assert code.value.code == 130 and not out.exists()

    asyncio.run(scenario())
    write_inventory(tmp_path, inv)
    asyncio.run(scenario_cli())


def write_inventory(tmp_path, inv):
    path = tmp_path / "inventory.yaml"
    path.write_text(yaml.safe_dump(inv, sort_keys=False), encoding="utf-8")
    return path


def test_cli_writes_findings_in_both_formats_and_exit_codes(tmp_path, capsys, monkeypatch):
    root, _, _ = lake(tmp_path)
    write_parquet(root / "finance" / "opaque.parquet", [pa.field("blob", pa.binary(3))])  # FIXED_LEN_BYTE_ARRAY without annotation
    inv = asyncio.run(inventory.scan(str(root)))
    path = write_inventory(tmp_path, inv)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(path), "--path", "finance/actual.parquet", "--name", "actual", "--format", "json"])
    captured = capsys.readouterr()
    assert code.value.code == 0 and captured.err == ""
    as_json = json.loads(captured.out)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(path), "--path", "finance/actual.parquet", "--name", "actual"])
    captured = capsys.readouterr()

    def without_times(finding):  # two runs: time values vary
        return finding | {"generated": "", "used": finding["used"] | {"elapsed_s": 0}}

    assert code.value.code == 0 and without_times(yaml.safe_load(captured.out)) == without_times(as_json)
    assert as_json["status"] == "verified" and as_json["fields"] == [EXPECTED_FIELD]
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(path), "--path", "finance/opaque.parquet", "--name", "opaque"])
    captured = capsys.readouterr()
    assert code.value.code == 3 and yaml.safe_load(captured.out)["status"] == "blocked" and captured.err == ""
    monkeypatch.setattr(inspection, "_decoder", lambda: (_ for _ in ()).throw(ImportError("Parquet inspection needs the optional extra: uv sync --extra parquet")))
    out = tmp_path / "never.yaml"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(path), "--path", "finance/actual.parquet", "--name", "actual", "--out", str(out)])
    captured = capsys.readouterr()
    assert code.value.code == 1 and "uv sync --extra parquet" in captured.err and captured.out == "" and not out.exists()


def test_type_mapping_rules_and_finding_validation():
    assert map_datatype("INT64", None) == "Integer" and map_datatype("FIXED_LEN_BYTE_ARRAY(6)", "DECIMAL(12,2)") == "Decimal"
    assert map_datatype("INT64", "INTEGER(64,true)") == "Integer" and map_datatype("INT32", "INTEGER(64,true)") is None
    assert map_datatype("INT64", "TIMESTAMP(isAdjustedToUTC=true,unit=MICROS)") == "DateTimeTz"
    assert map_datatype("INT64", "TIMESTAMP(isAdjustedToUTC=false,unit=NANOS)") == "DateTime"
    assert map_datatype("BYTE_ARRAY", "STRING") == "String" and map_datatype("INT32", "STRING") is None  # contradictory
    assert map_datatype("INT32", "DATE") == "Date" and map_datatype("INT64", "TIME(isAdjustedToUTC=false,unit=MICROS)") == "Time"
    assert map_datatype("DOUBLE", None) == "Float" and map_datatype("BOOLEAN", None) == "Boolean"
    for unmappable in ("INT96", "FIXED_LEN_BYTE_ARRAY(3)", "BYTE_ARRAY", "FLOAT", "INT32"):
        assert map_datatype(unmappable, None) is None or unmappable in ("FLOAT", "INT32")
    assert map_datatype("BYTE_ARRAY", "JSON") is None and map_datatype("FIXED_LEN_BYTE_ARRAY(2)", "FLOAT16") is None
    verified = {
        "version": 1, "type": "inspection", "generated": "2026-12-16T15:05:00+00:00", "root": "/lake",
        "connection": {"store": "file", "ref": None, "endpoint": None}, "path": "finance/actual.parquet", "kind": "file",
        "name": "actual", "status": "verified", "reason": None,
        "budget": {"max_calls": 1000, "max_depth": 25, "deadline_s": 120, "call_timeout_s": 30, "concurrency": 8, "max_footer_bytes": 16777216},
        "used": {"calls": 5, "elapsed_s": 0.02, "range_bytes": 1981}, "partition_keys": [], "files": ["finance/actual.parquet"], "fields": [EXPECTED_FIELD],
    }
    validate_finding(verified)
    validate_finding(verified | {"fields": [EXPECTED_FIELD | {"logical": "DECIMAL(12,3)"}]})  # another decimal is still Decimal
    for tamper in ({"datatype": "Integer"}, {"logical": None}, {"nullable": 1}, {"name": "9x"}, {"extra": 1}):
        with pytest.raises(ValueError):
            validate_finding(verified | {"fields": [EXPECTED_FIELD | tamper]})
    with pytest.raises(ValueError):
        validate_finding(verified | {"files": ["finance/budget.parquet"]})
    with pytest.raises(ValueError):
        validate_finding(verified | {"status": "blocked", "reason": "x"})  # a binding under a negative status
    with pytest.raises(ValueError):
        validate_finding(verified | {"status": "incomplete", "reason": None})


def test_integer_annotations_from_other_writers_map_to_integer(tmp_path):
    """DuckDB and Spark annotate integers; PyArrow reports that annotation under the key "Int", not "Integer"."""
    import duckdb

    root = tmp_path / "lake"
    root.mkdir()
    duckdb.sql(f"COPY (SELECT 1::BIGINT AS orderNumber, 2::INTEGER AS id) TO '{root / 'duck.parquet'}' (FORMAT PARQUET)")
    inv = asyncio.run(inventory.scan(str(root)))
    finding = asyncio.run(inspect(str(root), inv, path="duck.parquet", name="duck"))
    assert finding["status"] == "verified", finding["reason"]
    assert [(f["name"], f["physical"], f["logical"], f["datatype"]) for f in finding["fields"]] == [
        ("orderNumber", "INT64", "INTEGER(64,true)", "Integer"),
        ("id", "INT32", "INTEGER(32,true)", "Integer"),
    ]
