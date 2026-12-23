"""M24 (spec 0010 D1 and acceptance 1, 2, 6): a DuckLake data file name is evidence of a table of a catalog, never of loose files.

The names are the documented ones of the DuckLake specification, ``ducklake-<uuid>.parquet`` and
``ducklake-<uuid>-delete.parquet``; the files are plain Parquet written by PyArrow, because the extension is
not available offline in the test environment (``tests/ducklake.py`` documents the same for the catalog). The
expectations come from the specification: a folder with such a name is a ``ducklake-marker``; every inspection of
raw files that meets one is ``blocked`` before the first footer range, whatever ``--files``, ``--sample`` and
an old inventory say; a new inventory never offers the marker or anything below it as a raw selection.
"""

import asyncio
import json
from pathlib import Path

import ducklake
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from recording import recording_root, run

import lake_discover
from lake_discover import export_ossie, inspect, scan
from lake_discover.inspection import validate_finding
from lake_discover.inventory import classify, validate_inventory

U1, U2, U3 = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222", "33333333-3333-4333-8333-333333333333"
DATA = f"ducklake-{U1}.parquet"
DATA2 = f"ducklake-{U2}.parquet"
DELETE = f"ducklake-{U1}-delete.parquet"
HIVE_EVIDENCE = "key=value children"


def write(path: Path, amount: int = 1) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"amount": pa.array([amount], pa.int64())}), path)
    return path


def entry(inventory: dict, path: str) -> dict:
    return next(c for c in inventory["candidates"] if c["path"] == path)


def kinds(inventory: dict) -> dict[str, tuple[str, str]]:
    return {c["path"]: (c["kind"], c["status"]) for c in inventory["candidates"]}


# ---- classification and scan (D1, S1) -------------------------------------------------------------


def test_a_documented_data_file_name_makes_the_folder_a_marker_without_descendants():
    for objs in ([DATA], [DATA, DELETE], [DELETE], [DATA, "other.parquet", "notes.txt"], [f"ducklake-{U1.upper()}.parquet"]):
        kind, status, evidence, marker, keys, expand = classify(objs, [])
        assert (kind, status, marker, keys, expand) == ("ducklake-marker", "uncertain", None, [], False), objs
        assert "--as ducklake" in " ".join(evidence) and "--catalog" in " ".join(evidence)
    kind, status, _, _, _, expand = classify([DATA], ["year=2025/", "year=2026/"])  # a marker is a table boundary: nothing below is looked at
    assert (kind, status, expand) == ("ducklake-marker", "uncertain", False)


def test_a_marker_beside_a_delta_or_iceberg_hint_is_a_conflict():
    for objs, dirs, hint in (([DATA], ["_delta_log/"], "_delta_log/"), ([DATA], ["metadata/"], "metadata/"), ([DATA, "v1.metadata.json"], [], "*.metadata.json")):
        kind, status, evidence, _, _, expand = classify(objs, dirs)
        assert (kind, status, expand) == ("conflict", "blocked", False) and hint in evidence[0] and "ducklake" in evidence[0].lower(), (objs, dirs)
    assert classify([], ["_delta_log/"])[0] == "delta" and classify([DATA], [])[0] == "ducklake-marker"  # each alone keeps its kind


def test_only_the_exact_names_count():
    near = [f"{DATA}.bak", "ducklake-123.parquet", f"ducklake-{U1}-deleted.parquet", f"ducklake-{U1}-0.parquet", f"xducklake-{U1}.parquet", f"ducklake-{U1}.parquet.tmp", f"ducklake-{U1[:-1]}.parquet", f"ducklake-{U1}-delete.txt"]
    kind, status, *_ = classify(near, [])
    assert (kind, status) == ("file-group", "candidate")
    assert classify([], [f"{DATA}/"])[0] == "unknown"  # a directory with such a name is no data file


def test_scan_reports_the_marker_and_keeps_the_hive_stop(tmp_path):
    root = tmp_path / "lake"
    for name in (DATA, DATA2, DELETE):
        write(root / "unpart" / name)
    write(root / "part" / "year=2025" / DATA)  # partitioned, no delete file: the scan stops at the hive level (S1) and sees none of it
    write(root / "part" / "year=2026" / DATA2)
    write(root / "plain" / "a.parquet")
    write(root / "plain" / "b.parquet")
    inventory = asyncio.run(scan(str(root)))
    assert kinds(inventory) == {
        ".": ("unknown", "candidate"), "part/": ("hive", "candidate"), "plain/": ("file-group", "candidate"), "plain/a.parquet": ("file", "candidate"),
        "plain/b.parquet": ("file", "candidate"), "unpart/": ("ducklake-marker", "uncertain"),
    }
    marker = entry(inventory, "unpart/")
    assert marker["children"] == 3 and "format" not in marker and "partition_keys" not in marker and "--catalog" in " ".join(marker["evidence"])
    assert inventory["status"] == "complete"
    validate_inventory(json.loads(json.dumps(inventory)))  # the marker is a kind of inventory version 1
    assert not any(DATA in c["path"] or DELETE in c["path"] for c in inventory["candidates"])  # no file of the table is a candidate
    assert not any(c["path"].startswith("unpart/") and c["path"] != "unpart/" for c in inventory["candidates"])


def test_a_conflict_is_reported_by_the_scan(tmp_path):
    root = tmp_path / "lake"
    write(root / "both" / DATA)
    (root / "both" / "_delta_log").mkdir()
    (root / "both" / "_delta_log" / "00000000000000000000.json").write_text("{}")
    inventory = asyncio.run(scan(str(root)))
    assert kinds(inventory)["both/"] == ("conflict", "blocked")


def test_a_real_catalog_folder_is_found_below_a_data_path(tmp_path):
    """The fixture writes documented names (``ducklake-<uuid>.parquet``); the folder below the catalog's data path is a marker, the unregistered orphan beside it is no extra evidence."""
    lake = ducklake.Lake(tmp_path / "lake")
    table = lake.table(0, "orders")
    lake.commit("inserted_into_table:1")
    table.insert([10])
    lake.close()
    inventory = asyncio.run(scan(str(lake.root)))
    assert kinds(inventory)[f"{lake.data_path}main/orders/"] == ("ducklake-marker", "uncertain")


def test_folders_without_such_names_behave_as_before(tmp_path):
    root = tmp_path / "lake"
    for name in (f"{DATA}.bak", "ducklake-123.parquet", f"ducklake-{U1}-0.parquet"):
        write(root / "near" / name)
    write(root / "near" / "other.parquet")
    inventory = asyncio.run(scan(str(root)))
    assert entry(inventory, "near/")["kind"] == "file-group" and "ducklake" not in " ".join(entry(inventory, "near/")["evidence"]).lower()


# ---- inspect: every raw selection that meets a hit is blocked before the first range (D1, acceptance 1) ---------


def stale_lake(root: Path) -> tuple[Path, dict]:
    """Scan a lake of innocent names, then let the folders become DuckLake tables: the inventory is what an inventory
    of 0.3.x would hold for them (a group, files, a hive hint), and every inspection lists the folders afresh."""
    for name in ("a.parquet", "b.parquet", "c.parquet"):
        write(root / "unpart" / name)
    write(root / "part" / "year=2025" / "p.parquet")
    write(root / "part" / "year=2026" / "q.parquet")
    write(root / "deep" / "inner" / "x.parquet")
    write(root / "deep" / "inner" / "y.parquet")
    write(root / "sales" / "year=2025" / "s.parquet")
    write(root / "sales" / "year=2026" / "t.parquet")
    inventory = asyncio.run(scan(str(root)))
    write(root / "unpart" / DATA)  # unpartitioned, with a delete file
    write(root / "unpart" / DATA2)
    write(root / "unpart" / DELETE)
    (root / "part" / "year=2025" / "p.parquet").rename(root / "part" / "year=2025" / DATA)  # partitioned, no delete file
    (root / "part" / "year=2026" / "q.parquet").rename(root / "part" / "year=2026" / DATA2)
    write(root / "deep" / DATA)  # a hit at an ancestor of the selection
    return root, inventory


def old_candidate(inventory: dict, path: str) -> dict:
    """A candidate of 0.3.x for the hit itself: a file it listed one by one."""
    return inventory | {"candidates": [*inventory["candidates"], {"path": path, "kind": "file", "format": "parquet", "status": "candidate", "evidence": [".parquet"]}]}


def without_marker(inventory: dict) -> dict:
    """The inventory of 0.3.0 and 0.3.1: no ``format`` and no ``name_families`` at a group."""
    return inventory | {"candidates": [{k: v for k, v in c.items() if k not in ("format", "name_families")} if c["kind"] == "file-group" else c for c in inventory["candidates"]]}


SELECTIONS = (
    ("a file that is a hit", "unpart/" + DATA, {}),
    ("a file beside hits", "unpart/a.parquet", {}),
    ("a file below an ancestor with a hit", "deep/inner/x.parquet", {}),
    ("the group", "unpart/", {"as_format": "parquet-group"}),
    ("the group below an ancestor with a hit", "deep/inner/", {"as_format": "parquet-group"}),
    ("a group with --files that leaves the hits out", "unpart/", {"as_format": "parquet-group", "files": "[abc].parquet"}),
    ("a group with --sample", "unpart/", {"as_format": "parquet-group", "sample": 2}),
    ("a flat PyDala layout", "unpart/", {"as_format": "pydala"}),
    ("a Hive dataset", "part/", {}),
    ("a PyDala hive layout", "part/", {"as_format": "pydala"}),
)


@pytest.mark.parametrize("old", (False, True), ids=("inventory of this version", "inventory without the marker"))
@pytest.mark.parametrize(("label", "path", "options"), SELECTIONS, ids=[s[0] for s in SELECTIONS])
def test_every_raw_selection_that_meets_a_hit_is_blocked_before_a_range_request(tmp_path, monkeypatch, label, path, options, old):
    root, inventory = stale_lake(tmp_path / "lake")
    inventory = old_candidate(inventory, "unpart/" + DATA)
    if old:
        inventory = without_marker(inventory)
    finding, recording = asyncio.run(run(root, monkeypatch, inventory, path, **options))
    assert finding["status"] == "blocked", (label, finding)
    assert "DuckLake" in finding["reason"] and "--catalog" in finding["reason"], finding["reason"]  # the way to the catalog
    assert DATA not in finding["reason"] and U1 not in finding["reason"]  # the name itself stays out of the reason
    assert finding["files"] == [] and finding["fields"] == [] and finding["partition_keys"] == []
    assert recording.ranges() == [] and {c[0] for c in recording.calls} <= {"list_with_delimiter_async"}, recording.calls  # not one range, GET or HEAD
    validate_finding(finding)


def test_a_hit_in_one_leaf_of_a_large_hive_dataset_blocks_the_whole_selection(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    for i in range(1, 6):
        write(root / "t" / f"year=202{i}" / "x.parquet")
    inventory = asyncio.run(scan(str(root)))
    (root / "t" / "year=2023" / "x.parquet").rename(root / "t" / "year=2023" / DATA2)
    finding, recording = asyncio.run(run(root, monkeypatch, inventory, "t/"))
    assert finding["status"] == "blocked" and "DuckLake" in finding["reason"] and recording.ranges() == [] and {c[0] for c in recording.calls} <= {"list_with_delimiter_async"}


def test_cli_ends_with_exit_3_and_the_blocked_finding(tmp_path, capsys):
    root, inventory = stale_lake(tmp_path / "lake")
    (tmp_path / "inv.json").write_text(json.dumps(inventory))
    for argv in (["--path", "unpart/a.parquet"], ["--path", "unpart/", "--as", "parquet-group", "--files", "[abc].parquet"], ["--path", "part/"]):
        with pytest.raises(SystemExit) as exit_:
            lake_discover.main(["inspect", str(root), str(tmp_path / "inv.json"), "--name", "x", "--format", "json", *argv])
        finding = json.loads(capsys.readouterr().out)
        assert exit_.value.code == 3 and finding["status"] == "blocked" and "DuckLake" in finding["reason"], argv


# ---- a new inventory offers neither the marker nor anything below it (exit code 2, no access) ------------------


def test_a_new_inventory_never_offers_a_marker_or_a_path_below_it(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    for name in (DATA, DATA2, DELETE):
        write(root / "unpart" / name)
    write(root / "part" / "year=2025" / DATA)
    write(root / "part" / "year=2026" / DATA2)
    inventory = asyncio.run(scan(str(root)))
    recording = recording_root(root, monkeypatch)
    for path in ("unpart/", f"unpart/{DATA}", f"unpart/{DELETE}"):
        for as_format in (None, "parquet-group", "pydala"):
            with pytest.raises(ValueError):
                asyncio.run(inspect(str(root), inventory, path=path, name="x", as_format=as_format))
    for as_format in ("delta", "iceberg"):
        with pytest.raises(ValueError):
            asyncio.run(inspect(str(root), inventory, path="unpart/", name="x", as_format=as_format, metadata_path="metadata/v1.metadata.json" if as_format == "iceberg" else None))
    assert recording.calls == []  # exit code 2 before any listing
    (tmp_path / "inv.json").write_text(json.dumps(inventory))
    for argv in (["--path", "unpart/"], ["--path", f"unpart/{DATA}"], ["--path", "unpart/", "--as", "pydala"], ["--path", "unpart/", "--as", "parquet-group", "--sample", "2"]):
        with pytest.raises(SystemExit) as exit_:
            lake_discover.main(["inspect", str(root), str(tmp_path / "inv.json"), "--name", "x", *argv])
        assert exit_.value.code == 2, argv


# ---- export (D1: old raw findings with a hit are refused; catalog findings are not) -------------------------


def verified_findings(root: Path, monkeypatch) -> dict[str, dict]:
    write(root / "one" / "a.parquet")
    write(root / "grp" / "a.parquet")
    write(root / "grp" / "b.parquet")
    write(root / "hive" / "year=2025" / "a.parquet")
    write(root / "hive" / "year=2026" / "b.parquet")
    inventory = asyncio.run(scan(str(root)))
    out = {}
    for label, path, options in (("file", "one/a.parquet", {}), ("parquet-group", "grp/", {"as_format": "parquet-group"}), ("pydala", "grp/", {"as_format": "pydala"}), ("hive", "hive/", {})):
        out[label] = asyncio.run(run(root, monkeypatch, inventory, path, name=label.replace("-", "_"), **options))[0]
        assert out[label]["status"] == "verified", out[label]
    return out


def with_hit(finding: dict) -> dict:
    """The same finding as an older version of lake-discover would have written it for a folder of a DuckLake table."""
    files = list(finding["files"])
    parent, _, _ = files[0].rpartition("/")
    files[0] = f"{parent}/{DATA}"
    files.sort()
    patched = finding | {"files": files}
    if finding["kind"] == "file":
        patched["path"] = files[0]
    return patched


def test_export_refuses_old_raw_findings_with_a_hit(tmp_path, monkeypatch, capsys):
    findings = verified_findings(tmp_path / "lake", monkeypatch)
    for label, finding in findings.items():
        validate_finding(finding)
        export_ossie([finding], model="m")  # the control: the same finding with an ordinary name exports
        old = with_hit(finding)
        with pytest.raises(ValueError, match="DuckLake"):
            validate_finding(old)
        with pytest.raises(ValueError, match="DuckLake"):
            export_ossie([old], model="m")
        (tmp_path / f"{label}.json").write_text(json.dumps(old))
        with pytest.raises(SystemExit) as exit_:
            lake_discover.main(["export", "ossie", str(tmp_path / f"{label}.json"), "--model", "m"])
        assert exit_.value.code == 2 and "DuckLake" in capsys.readouterr().err, label
    with pytest.raises(ValueError, match="DuckLake"):
        export_ossie([findings["file"], with_hit(findings["hive"])], model="m")  # also beside valid findings: nothing is exported


def test_a_catalog_finding_with_documented_names_still_exports(tmp_path):
    lake = ducklake.Lake(tmp_path / "lake")
    table = lake.table(0, "orders")
    lake.commit("inserted_into_table:1")
    table.insert([10], name=DATA)
    table.insert([20], name=DATA2)
    lake.close()
    finding = asyncio.run(inspect(str(lake.root), None, name="orders", schema="main", table="orders", catalog=str(lake.path), as_format="ducklake"))
    assert finding["status"] == "verified" and [f.rsplit("/", 1)[1] for f in finding["files"]] == [DATA, DATA2]
    validate_finding(finding)
    assert export_ossie([finding], model="m")["datasets"][0]["name"] == "orders"


# ---- acceptance 2: a mixed inventory in the round trip ------------------------------------------------------


def test_a_mixed_inventory_round_trips_with_an_unrelated_parquet_selection(tmp_path, capsys):
    root = tmp_path / "lake"
    for name in (DATA, DATA2, DELETE):
        write(root / "unpart" / name)
    write(root / "part" / "year=2025" / DATA)
    write(root / "part" / "year=2026" / DATA2)
    write(root / "sales" / "year=2025" / "a.parquet", 20)
    write(root / "sales" / "year=2026" / "b.parquet", 30)
    write(root / "flat" / "a.parquet", 1)
    write(root / "flat" / "b.parquet", 2)
    out = tmp_path / "out"
    out.mkdir()
    for ext in ("json", "yaml"):  # both serializations carry the new kind
        with pytest.raises(SystemExit) as exit_:
            lake_discover.main(["scan", str(root), "--format", ext, "--out", str(out / f"inventory.{ext}")])
        assert exit_.value.code == 0
    json_doc = json.loads((out / "inventory.json").read_text())
    assert json_doc["candidates"] == yaml.safe_load((out / "inventory.yaml").read_text())["candidates"]
    assert kinds(json_doc)["unpart/"] == ("ducklake-marker", "uncertain") and kinds(json_doc)["sales/"] == ("hive", "candidate") and kinds(json_doc)["part/"] == ("hive", "candidate")
    validate_inventory(json_doc)
    with pytest.raises(SystemExit) as exit_:
        lake_discover.main(["find", str(root), "--output", "json"])  # a search without a format lists the marker beside the others
    found = json.loads(capsys.readouterr().out)
    assert exit_.value.code == 0 and "ducklake-marker" in {c["kind"] for c in found["matches"]}
    capsys.readouterr()
    for name, argv in (("sales", ["--path", "sales/"]), ("flat", ["--path", "flat/", "--as", "parquet-group"])):
        with pytest.raises(SystemExit) as exit_:
            lake_discover.main(["inspect", str(root), str(out / "inventory.yaml"), "--name", name, "--format", "json", "--out", str(out / f"{name}.json"), *argv])
        assert exit_.value.code == 0, name
    findings = [json.loads((out / f"{n}.json").read_text()) for n in ("sales", "flat")]
    assert [f["status"] for f in findings] == ["verified", "verified"] and findings[0]["files"] == ["sales/year=2025/a.parquet", "sales/year=2026/b.parquet"]
    with pytest.raises(SystemExit) as exit_:
        lake_discover.main(["export", "ossie", str(out / "sales.json"), str(out / "flat.json"), "--model", "m", "--out", str(out / "model.yaml")])
    assert exit_.value.code == 0 and {d["name"] for d in yaml.safe_load((out / "model.yaml").read_text())["datasets"]} == {"sales", "flat"}
    for argv in (["--path", "unpart/"], ["--path", "part/"]):  # the marker is no raw selection; the partitioned folder is a hive hint with a fresh listing behind it
        with pytest.raises(SystemExit) as exit_:
            lake_discover.main(["inspect", str(root), str(out / "inventory.json"), "--name", "x", "--format", "json", *argv])
        text = capsys.readouterr()
        assert exit_.value.code == (2 if argv[1] == "unpart/" else 3), (argv, text.err)
        if argv[1] == "part/":
            assert json.loads(text.out)["status"] == "blocked"
