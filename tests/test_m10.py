"""M10: explicit Parquet groups and PyDala layout; synthetic local data only."""

import asyncio
import decimal
import shutil

import pyarrow as pa
import pyarrow.parquet as pq

from lake_discover import find, inspect, scan


def test_finance_group_is_explicit_and_binds_exact_files(tmp_path):
    root = tmp_path / "lake"
    finance = root / "finance"
    finance.mkdir(parents=True)
    for name, value in (("actual", "10.00"), ("budget", "900.00")):
        pq.write_table(pa.table({"amount": pa.array([decimal.Decimal(value)], type=pa.decimal128(12, 2))}), finance / f"{name}.parquet")
    inv = asyncio.run(scan(str(root)))
    actual = asyncio.run(inspect(str(root), inv, path="finance/actual.parquet", name="actual"))
    assert actual["files"] == ["finance/actual.parquet"]
    search = asyncio.run(find(str(root), format="parquet"))
    assert "finance/" in [c["path"] for c in search["matches"]]
    group = asyncio.run(inspect(str(root), inv, path="finance/", name="finance", as_format="parquet-group"))
    assert group["version"] == 2 and group["status"] == "verified"
    assert group["files"] == ["finance/actual.parquet", "finance/budget.parquet"]
    total = sum((pq.read_table(root / file)["amount"].to_pylist()[0] for file in group["files"]), decimal.Decimal(0))
    assert total == decimal.Decimal("910.00")


def _write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"amount": pa.array([decimal.Decimal(value)], type=pa.decimal128(12, 2))}), path)


def test_pydala_hive_sidecars_never_read_and_normal_hive_blocks(tmp_path, monkeypatch):
    import recording

    root = tmp_path / "lake"
    _write(root / "sales/year=2025/a.parquet", "20.00")
    _write(root / "sales/year=2026/b.parquet", "30.00")
    for sidecar in ("_metadata", "_common_metadata", "_file_metadata"):
        (root / "sales" / sidecar).write_bytes(b"not a deserializable object")
    before = {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}
    inv = asyncio.run(scan(str(root)))
    candidate = next(c for c in inv["candidates"] if c["path"] == "sales/")
    assert candidate["kind"] == "hive" and "_file_metadata" in " ".join(candidate["evidence"])
    normal = asyncio.run(inspect(str(root), inv, path="sales/", name="sales"))
    assert normal["version"] == 1 and normal["status"] == "blocked" and normal["files"] == []
    finding, rec = asyncio.run(recording.run(root, monkeypatch, inv, "sales/", name="sales", as_format="pydala"))
    assert finding["status"] == "verified" and finding["kind"] == "pydala" and finding["binding"] == {"format": "parquet", "path": "sales/"}
    assert finding["partition_keys"] == ["year"] and finding["files"] == ["sales/year=2025/a.parquet", "sales/year=2026/b.parquet"]
    assert len(rec.ranges()) == 6 and all(not any(s in r[0] for s in ("_metadata", "_common_metadata", "_file_metadata")) for r in rec.ranges())
    assert all(not any(s in call[1] for s in ("_metadata", "_common_metadata", "_file_metadata")) for call in rec.calls if call[0].startswith("get"))
    assert {call[0] for call in rec.calls} <= {"list_with_delimiter_async", "get_async", "get_range_async"}
    assert sum((pq.ParquetFile(root / f).read()["amount"].to_pylist()[0] for f in finding["files"]), decimal.Decimal(0)) == decimal.Decimal("50.00")
    assert before == {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_group_pydala_cli_and_strict_offline_reader(tmp_path, capsys):
    import json

    import pytest

    import lake_discover
    from lake_discover.inspection import validate_finding

    root = tmp_path / "lake"
    _write(root / "finance/actual.parquet", "10.00")
    _write(root / "finance/budget.parquet", "900.00")
    (root / "finance/_metadata").write_bytes(b"malicious sidecar")
    inv = asyncio.run(scan(str(root)))
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(inv))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["inspect", str(root), str(inv_file), "--path", "finance/", "--name", "finance", "--as", "pydala", "--format", "json"])
    assert exc.value.code == 0
    finding = json.loads(capsys.readouterr().out)
    python = asyncio.run(inspect(str(root), inv, path="finance/", name="finance", as_format="pydala"))
    assert finding | {"generated": "", "used": {}} == python | {"generated": "", "used": {}}
    assert finding["version"] == 2 and finding["files"] == ["finance/actual.parquet", "finance/budget.parquet"]
    validate_finding(finding)
    assert lake_discover.export_ossie([finding], model="model")["datasets"][0]["source"] == "finance"
    for patch in ({"binding": None}, {"binding": {"format": "delta", "path": "finance/"}}, {"files": ["outside.parquet", "finance/budget.parquet"]}, {"files": ["finance/actual.parquet"]}):
        with pytest.raises(ValueError):
            validate_finding(finding | patch)
    # Listing is fresh: a foreign file added after the inventory blocks the entire group.
    (root / "finance/notes.txt").write_text("foreign")
    blocked = asyncio.run(inspect(str(root), inv, path="finance/", name="finance", as_format="pydala"))
    assert blocked["status"] == "blocked" and blocked["binding"] is None and blocked["files"] == []


def test_cli_parquet_group_and_find_are_explicit(tmp_path, capsys):
    import json

    import pytest

    import lake_discover

    root = tmp_path / "lake"
    _write(root / "finance/actual.parquet", "10.00")
    _write(root / "finance/budget.parquet", "900.00")
    _write(root / "single/only.parquet", "1.00")
    inv = asyncio.run(scan(str(root)))
    inv_file = tmp_path / "inventory.json"
    inv_file.write_text(json.dumps(inv))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["find", str(root), "--format", "parquet", "--output", "json"])
    search = json.loads(capsys.readouterr().out)
    assert exc.value.code == 0 and {c["path"] for c in search["matches"]} == {"finance/", "finance/actual.parquet", "finance/budget.parquet", "single/only.parquet"}
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["inspect", str(root), str(inv_file), "--path", "finance/", "--name", "finance", "--as", "parquet-group", "--format", "json"])
    finding = json.loads(capsys.readouterr().out)
    assert exc.value.code == 0 and finding["files"] == ["finance/actual.parquet", "finance/budget.parquet"]
    assert finding["binding"] == {"format": "parquet", "path": "finance/"}
    with pytest.raises(ValueError):
        asyncio.run(inspect(str(root), inv, path="finance/", name="finance"))
    # A formerly pure group that gains a subdirectory cannot silently recurse or bind a subset.
    _write(root / "finance/extra/c.parquet", "3.00")
    blocked = asyncio.run(inspect(str(root), inv, path="finance/", name="finance", as_format="parquet-group"))
    assert blocked["status"] == "blocked" and blocked["binding"] is None and not blocked["files"]


def test_foreign_sidecars_and_markers_do_not_fall_back(tmp_path):
    root = tmp_path / "lake"
    _write(root / "group/a.parquet", "1.00")
    _write(root / "group/b.parquet", "2.00")
    inv = asyncio.run(scan(str(root)))
    (root / "group/_foreign_metadata").write_bytes(b"no")
    for mode in ("pydala", "parquet-group"):
        finding = asyncio.run(inspect(str(root), inv, path="group/", name="group", as_format=mode))
        assert finding["status"] == "blocked" and finding["binding"] is None
    (root / "group/_foreign_metadata").unlink()
    (root / "group/_delta_log").mkdir()
    finding = asyncio.run(inspect(str(root), inv, path="group/", name="group", as_format="parquet-group"))
    assert finding["status"] == "blocked" and finding["binding"] is None


def test_pydala_rejects_flat_hive_drift_before_footer_reads(tmp_path, monkeypatch):
    import recording

    flat, hive = tmp_path / "flat", tmp_path / "hive"
    _write(flat / "g/a.parquet", "1.00")
    _write(flat / "g/b.parquet", "2.00")
    _write(hive / "h/year=2025/a.parquet", "1.00")
    _write(hive / "h/year=2026/b.parquet", "2.00")
    inv_flat, inv_hive = asyncio.run(scan(str(flat))), asyncio.run(scan(str(hive)))
    for name, year in (("a.parquet", "2025"), ("b.parquet", "2026")):  # the flat group becomes a valid hive layout
        (flat / f"g/year={year}").mkdir()
        (flat / "g" / name).rename(flat / f"g/year={year}" / name)
    shutil.rmtree(hive / "h/year=2026")  # hive becomes a single-level layout
    for f in list((hive / "h/year=2025").iterdir()):
        f.rename(hive / "h" / f.name)
    _write(hive / "h/b.parquet", "2.00")
    (hive / "h/year=2025").rmdir()
    for root, path in ((flat, "g/"), (hive, "h/")):  # each drifted layout is valid on its own: only the stale selection may block
        assert asyncio.run(inspect(str(root), asyncio.run(scan(str(root))), path=path, name="x", as_format="pydala"))["status"] == "verified"
    for root, inv, path in ((flat, inv_flat, "g/"), (hive, inv_hive, "h/")):
        finding, rec = asyncio.run(recording.run(root, monkeypatch, inv, path, name="x", as_format="pydala"))
        assert finding["status"] == "blocked" and finding["binding"] is None and finding["files"] == []
        assert "layout conflict" in finding["reason"] and not rec.ranges()


def test_missing_version_and_zero_metadata_budget_exit_2(tmp_path, capsys):
    import pytest

    import lake_discover
    from lake_discover.inspection import validate_finding

    with pytest.raises(ValueError):
        validate_finding({})
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["inspect", str(tmp_path), str(tmp_path / "missing.json"), "--path", "a.parquet", "--name", "a", "--max-metadata-bytes", "0"])
    assert exc.value.code == 2
    (tmp_path / "f.json").write_text("{}")
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(tmp_path / "f.json"), "--model", "m"])
    assert exc.value.code == 2 and "usage" not in capsys.readouterr().err  # the document is rejected, not the command line
