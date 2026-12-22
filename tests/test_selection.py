"""M19 (spec 0005, G1 selection part, G3, G4, G5): selection, sample and compatibility of Parquet groups.

The synthetic lake of the acceptance (steps 2 to 10 and 12) with real Parquet files written by PyArrow.
"""

import asyncio
import json
import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import recording

import lake_discover
from lake_discover import export_ossie, inspect, scan
from lake_discover.inspection import validate_finding

TS = ("20260101T000000", "20260102T000000", "20260103T000000")
A_FILES = [f"raw/mms2_results_{t}.parquet" for t in TS]
B_FILES = [f"raw/mms2_results_mnl_{t}.parquet" for t in TS[:2]]
C_FILES = [f"raw/mms2_result_mnl_{t}.parquet" for t in TS[:2]]
D_FILES = [f"raw/metrics_{t}.parquet" for t in TS[:2]]


def put(path: Path, columns: dict[str, tuple[pa.DataType, bool]]) -> None:
    """One row per file; ``columns`` maps a name to (type, nullable)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([pa.field(name, t, nullable=nullable) for name, (t, nullable) in columns.items()])
    sample = {pa.int32(): 1, pa.int64(): 1, pa.float64(): 1.5, pa.string(): "s", pa.timestamp("us"): 1}
    pq.write_table(pa.table({name: pa.array([sample[t]], type=t) for name, (t, _) in columns.items()}, schema=schema), path)


def synthetic_lake(tmp_path: Path) -> Path:
    root = tmp_path / "lake"
    a = {"orderNumber": (pa.int64(), False), "value": (pa.float64(), True), "487": (pa.float64(), True), "note": (pa.string(), True)}
    for i, file in enumerate(A_FILES):
        put(root / file, a if i != 1 else {k: v for k, v in a.items() if k != "note"})  # the middle file has no note
    for file in B_FILES:
        put(root / file, {"orderNumber": (pa.string(), True), "station": (pa.string(), True)})
    for file in C_FILES:
        put(root / file, {k: v for k, v in a.items() if k != "487"})
    put(root / D_FILES[0], {"duration": (pa.float64(), True)})
    put(root / D_FILES[1], {"count": (pa.int64(), True)})
    put(root / "raw/notes.parquet", {"text": (pa.string(), True)})
    for name in ("a", "b", "c"):
        put(root / f"misc/{name}.parquet", {"orderNumber": (pa.int64(), True), "487": (pa.float64(), True)})
    for name in ("part-00000", "part-00001"):
        put(root / f"spark/{name}.parquet", {"orderNumber": (pa.int64(), True)})
    (root / "spark/_SUCCESS").touch()
    return root


@pytest.fixture
def lake(tmp_path):
    root = synthetic_lake(tmp_path)
    return root, asyncio.run(scan(str(root)))


def legacy(inv: dict, root: Path) -> dict:
    """The inventory in the shape of 0.3.1: no marker, every file of a group a ``file`` candidate."""
    old = json.loads(json.dumps(inv))
    candidates = []
    for c in old["candidates"]:
        if c["kind"] == "file-group":
            c.pop("format", None)
            c.pop("name_families", None)
            c["evidence"] = c["evidence"][:1]
        candidates.append(c)
    have = {c["path"] for c in candidates}
    for c in list(candidates):
        if c["kind"] == "file-group":
            for f in sorted((root / c["path"]).iterdir()):
                path = c["path"] + f.name
                if path not in have:
                    candidates.append({"path": path, "kind": "file", "format": "parquet" if f.suffix == ".parquet" else "unknown", "status": "candidate", "evidence": [f.suffix]})
    old["candidates"] = sorted(candidates, key=lambda c: (c["path"] != ".", c["path"]))
    return old


def group(root, inv, path="raw/", **options):
    return asyncio.run(inspect(str(root), inv, path=path, name="results", as_format="parquet-group", **options))


def by_name(finding):
    return {f["name"]: f for f in finding["fields"]}


# --- step 2, 3, 4: status, selection, union schema -------------------------------------------------------------------


def test_a_and_b_conflict_on_order_number_and_all_of_raw_shares_no_column(lake):
    root, inv = lake
    conflict = group(root, inv, files="mms2_results_*")
    assert conflict["status"] == "blocked" and conflict["binding"] is None and conflict["files"] == [] and conflict["fields"] == [] and conflict["sample"] is None
    assert "schema conflict" in conflict["reason"] and "'orderNumber'" in conflict["reason"] and "INT64" in conflict["reason"] and "STRING" in conflict["reason"]
    whole = group(root, inv)
    assert whole["status"] == "blocked" and whole["files"] == [] and whole["fields"] == [] and whole["sample"] is None
    assert "no shared column" in whole["reason"]


def test_one_family_with_its_own_schema_is_verified(lake):
    root, inv = lake
    found = group(root, inv, files="mms2_results_mnl_*")
    assert (found["version"], found["kind"], found["status"], found["reason"], found["sample"]) == (2, "parquet-group", "verified", None, None)
    assert found["files"] == B_FILES and found["binding"] == {"format": "parquet", "path": "raw/"}
    assert [(f["name"], f["datatype"], f["missing_in"]) for f in found["fields"]] == [("orderNumber", "String", 0), ("station", "String", 0)]


def test_a_column_missing_in_one_file_is_in_the_union_and_nullable(lake):
    root, inv = lake
    found = group(root, inv, files="mms2_results_2*")
    assert found["status"] == "verified" and found["files"] == A_FILES and found["sample"] is None
    fields = by_name(found)
    assert list(fields) == ["orderNumber", "value", "487", "note"]
    assert (fields["note"]["nullable"], fields["note"]["missing_in"]) == (True, 1) and fields["487"]["datatype"] == "Float"
    assert fields["orderNumber"] | {"missing_in": 0} == {"name": "orderNumber", "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer", "missing_in": 0, "empty_in": 0, "unknown": False}
    validate_finding(found)


def test_the_union_orders_by_the_first_footer_then_by_first_appearance(tmp_path):
    root = tmp_path / "lake"
    put(root / "g/f-1.parquet", {"value": (pa.float64(), True), "orderNumber": (pa.int64(), True)})
    put(root / "g/f-2.parquet", {"note": (pa.string(), True), "orderNumber": (pa.int64(), True), "station": (pa.string(), True)})
    put(root / "g/f-3.parquet", {"station": (pa.string(), True), "orderNumber": (pa.int64(), True), "487": (pa.float64(), True)})
    found = group(root, asyncio.run(scan(str(root))), path="g/")
    assert [(f["name"], f["missing_in"], f["nullable"]) for f in found["fields"]] == [
        ("value", 2, True), ("orderNumber", 0, True), ("note", 2, True), ("station", 1, True), ("487", 2, True),
    ]


def test_nullability_is_kept_when_equal_and_true_when_it_differs_or_the_column_is_missing(tmp_path):
    root = tmp_path / "lake"
    put(root / "g/f-1.parquet", {"orderNumber": (pa.int64(), False), "value": (pa.float64(), False), "note": (pa.string(), False)})
    put(root / "g/f-2.parquet", {"orderNumber": (pa.int64(), False), "value": (pa.float64(), True)})
    found = group(root, asyncio.run(scan(str(root))), path="g/")
    assert found["status"] == "verified"
    assert {f["name"]: (f["nullable"], f["missing_in"]) for f in found["fields"]} == {"orderNumber": (False, 0), "value": (True, 0), "note": (True, 1)}


def test_a_shared_column_with_another_type_blocks_without_widening(tmp_path):
    root = tmp_path / "lake"
    put(root / "g/f-1.parquet", {"orderNumber": (pa.int32(), True)})
    put(root / "g/f-2.parquet", {"orderNumber": (pa.int64(), True)})
    blocked = group(root, asyncio.run(scan(str(root))), path="g/")
    assert blocked["status"] == "blocked" and "schema conflict" in blocked["reason"] and blocked["fields"] == []
    root = tmp_path / "other"  # the same physical type, another logical type
    put(root / "g/f-1.parquet", {"orderNumber": (pa.int64(), True)})
    put(root / "g/f-2.parquet", {"orderNumber": (pa.timestamp("us"), True)})
    assert group(root, asyncio.run(scan(str(root))), path="g/")["status"] == "blocked"


def test_columns_that_differ_only_in_case_between_files_block(tmp_path):
    root = tmp_path / "lake"
    put(root / "g/f-1.parquet", {"orderNumber": (pa.int64(), True), "note": (pa.string(), True)})
    put(root / "g/f-2.parquet", {"orderNumber": (pa.int64(), True), "Note": (pa.string(), True)})
    blocked = group(root, asyncio.run(scan(str(root))), path="g/")
    assert blocked["status"] == "blocked" and "name conflict" in blocked["reason"] and blocked["fields"] == []


# --- step 5: the sample -----------------------------------------------------------------------------------------------


def test_a_sample_reads_the_first_and_the_last_file_and_describes_only_them(lake, monkeypatch):
    root, inv = lake
    found, rec = asyncio.run(recording.run(root, monkeypatch, inv, "raw/", name="results", as_format="parquet-group", files="mms2_results_2*", sample=2))
    assert found["status"] == "sampled" and found["reason"] == "sample: 2 of 3 files read" and found["binding"] is None
    assert found["files"] == [A_FILES[0], A_FILES[2]] and found["sample"] == {"read": 2, "of": 3}
    assert {path for path, _, _ in rec.ranges()} == {A_FILES[0], A_FILES[2]} and len(rec.ranges()) == 6
    assert [(f["name"], f["missing_in"]) for f in found["fields"]] == [("orderNumber", 0), ("value", 0), ("487", 0), ("note", 0)]  # the file without note was not read
    assert found["partition_keys"] == []
    with pytest.raises(ValueError, match="sampled"):
        validate_finding(found)
    with pytest.raises(ValueError):
        export_ossie([found], model="m")


def test_a_sample_of_at_least_the_selection_reads_everything(lake):
    root, inv = lake
    for n in (3, 5, 1000):
        found = group(root, inv, files="mms2_results_2*", sample=n)
        assert found["status"] == "verified" and found["files"] == A_FILES and found["sample"] is None and found["reason"] is None
        assert by_name(found)["note"]["missing_in"] == 1


@pytest.mark.parametrize("m,n", [(10, 4), (7, 3), (10, 3), (10, 9), (25, 2), (5, 4)])
def test_the_sample_index_rule(tmp_path, m, n):
    root = tmp_path / "lake"
    for i in range(m):  # every file has the shared column and one of its own: the union tells which files were read
        put(root / f"g/f-{i:03d}.parquet", {"orderNumber": (pa.int64(), True), **({"note": (pa.string(), True)} if i % 2 else {"station": (pa.string(), True)})})
    found = group(root, asyncio.run(scan(str(root))), path="g/", sample=n)
    expected = [math.floor(i * (m - 1) / (n - 1)) for i in range(n)]
    assert found["status"] == "sampled" and found["sample"] == {"read": n, "of": m}
    assert found["files"] == [f"g/f-{i:03d}.parquet" for i in expected] and expected[0] == 0 and expected[-1] == m - 1
    assert found["reason"] == f"sample: {n} of {m} files read"


# --- step 6, 7: no shared column, minimum, one file, family member ------------------------------------------------------


def test_disjoint_schemas_block_and_a_pure_folder_without_family_is_verified(lake):
    root, inv = lake
    metrics = group(root, inv, files="metrics_*")
    assert metrics["status"] == "blocked" and "no shared column" in metrics["reason"] and metrics["files"] == []
    misc = group(root, inv, path="misc/")
    assert misc["status"] == "verified" and misc["files"] == ["misc/a.parquet", "misc/b.parquet", "misc/c.parquet"]
    assert [f["name"] for f in misc["fields"]] == ["orderNumber", "487"]


def test_fewer_than_two_matches_block_without_footer_access(lake, monkeypatch):
    root, inv = lake
    for pattern in ("notes.parquet", "nothing_*", "MMS2_*"):  # one match, none, and the case-sensitive glob
        found, rec = asyncio.run(recording.run(root, monkeypatch, inv, "raw/", name="results", as_format="parquet-group", files=pattern))
        assert found["status"] == "blocked" and "selection is not a group" in found["reason"] and found["binding"] is None and found["files"] == [] and found["fields"] == []
        assert rec.ranges() == [] and found["used"]["range_bytes"] == 0
        assert pattern not in found["reason"]  # the glob is no listing name, but nothing of it is echoed


def test_a_single_file_without_family_is_inspectable_and_a_member_is_not(lake, monkeypatch):
    root, inv = lake
    notes = asyncio.run(inspect(str(root), inv, path="raw/notes.parquet", name="notes"))
    assert notes["status"] == "verified" and notes["files"] == ["raw/notes.parquet"]
    rec = recording.recording_root(root, monkeypatch)
    with pytest.raises(ValueError):  # a new inventory has no such candidate: refused before any storage access
        asyncio.run(inspect(str(root), inv, path=A_FILES[0], name="member"))
    assert rec.calls == []


def test_a_member_listed_as_a_file_by_an_inventory_of_0_3_1_is_blocked_without_footer_access(lake, monkeypatch):
    root, inv = lake
    old = legacy(inv, root)
    assert any(c["path"] == A_FILES[0] and c["kind"] == "file" for c in old["candidates"])
    found, rec = asyncio.run(recording.run(root, monkeypatch, old, A_FILES[0], name="member"))
    assert (found["version"], found["kind"], found["status"]) == (1, "file", "blocked") and "member of a name family" in found["reason"]
    assert found["files"] == [] and found["fields"] == [] and rec.ranges() == []
    alone = asyncio.run(inspect(str(root), old, path="raw/notes.parquet", name="notes"))  # no family: still inspectable
    assert alone["status"] == "verified"


def test_a_family_member_of_a_folder_with_a_foreign_entry_stays_inspectable(lake):
    root, inv = lake
    found = asyncio.run(inspect(str(root), inv, path="spark/part-00000.parquet", name="part"))  # spark/ is no pure group
    assert found["status"] == "verified"


# --- step 8: budget --------------------------------------------------------------------------------------------------


def test_a_budget_stop_is_incomplete_with_empty_lists_also_during_the_sample(lake):
    root, inv = lake
    # the way takes two calls, every file three: the whole selection needs 11, the sample of two files 8
    for options, stops in (({"files": "mms2_results_2*"}, (3, 5, 6, 7, 8, 9, 10)), ({"files": "mms2_results_2*", "sample": 2}, (3, 5, 6, 7))):
        for calls in stops:
            found = group(root, inv, max_calls=calls, **options)
            assert found["status"] == "incomplete" and found["binding"] is None and found["files"] == [] and found["fields"] == [] and found["sample"] is None, (options, calls)
    assert group(root, inv, max_calls=11, files="mms2_results_2*")["status"] == "verified"
    assert group(root, inv, max_calls=8, files="mms2_results_2*", sample=2)["status"] == "sampled"


# --- step 9: export and the offline rules ------------------------------------------------------------------------------


def test_export_of_the_selections_gives_one_model_with_the_c487_name(lake):
    root, inv = lake
    one = group(root, inv, files="mms2_results_mnl_*")
    two = group(root, inv, files="mms2_results_2*")
    misc = group(root, inv, path="misc/")
    for finding, name in ((one, "mnl"), (two, "a"), (misc, "misc")):
        finding["name"] = name
    model = export_ossie([one, two, misc], model="m")
    by_dataset = {d["name"]: d for d in model["datasets"]}
    assert [f["name"] for f in by_dataset["a"]["fields"]] == ["orderNumber", "value", "c487", "note"]
    assert {"name": "c487", "expression": {"sql": '"487"'}, "datatype": "Float"} in by_dataset["misc"]["fields"]


def test_a_finding_of_0_3_x_without_sample_and_missing_in_is_valid_and_exports(lake):
    root, inv = lake
    found = group(root, inv, path="misc/")
    legacy_finding = json.loads(json.dumps(found))
    del legacy_finding["sample"]
    for f in legacy_finding["fields"]:
        del f["missing_in"]
    validate_finding(legacy_finding)
    assert export_ossie([legacy_finding], model="m")["datasets"][0]["name"] == "results"
    of_flat = found | {"kind": "pydala"}  # a field of another kind may not carry the new keys
    with pytest.raises(ValueError):
        validate_finding(of_flat)


def test_contradictory_missing_in_and_foreign_sample_values_are_rejected_offline(lake):
    root, inv = lake
    two = group(root, inv, files="mms2_results_mnl_*")  # two files read
    for patch in (
        {"missing_in": 2},  # not smaller than the read files
        {"missing_in": 1},  # more than zero with nullable false
        {"missing_in": -1},
        {"missing_in": True},
        {"missing_in": "1"},
    ):
        bad = json.loads(json.dumps(two))
        bad["fields"][0].update(patch, nullable=False)
        with pytest.raises(ValueError):
            validate_finding(bad)
        with pytest.raises(ValueError):
            export_ossie([bad], model="m")
    ok = json.loads(json.dumps(two))
    ok["fields"][0].update(missing_in=1, nullable=True)
    validate_finding(ok)  # one of two files without the column is consistent
    disjoint = json.loads(json.dumps(two))  # what the check of the two metrics files would have ended as blocked: no column in both files
    disjoint["fields"] = [
        {"name": "duration", "physical": "DOUBLE", "logical": None, "nullable": True, "datatype": "Float", "missing_in": 1},
        {"name": "count", "physical": "INT64", "logical": None, "nullable": True, "datatype": "Integer", "missing_in": 1},
    ]
    with pytest.raises(ValueError, match="every file"):
        validate_finding(disjoint)
    with pytest.raises(ValueError):
        export_ossie([disjoint], model="m")
    shared = json.loads(json.dumps(disjoint))  # one column of both files makes it a possible result; a field of 0.3.x without the key counts as in every file
    shared["fields"].append({"name": "id", "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer"})
    validate_finding(shared)
    assert export_ossie([shared], model="m")["datasets"][0]["fields"][-1]["name"] == "id"
    zero = json.loads(json.dumps(shared))
    zero["fields"][-1]["missing_in"] = 0
    validate_finding(zero)
    for patch in ({"sample": {"read": 2, "of": 3}}, {"sample": {}}, {"sample": 2}):
        bad = json.loads(json.dumps(two)) | patch
        with pytest.raises(ValueError):
            validate_finding(bad)
    blocked = json.loads(json.dumps(group(root, inv, files="metrics_*")))
    validate_finding(blocked)
    with pytest.raises(ValueError):
        validate_finding(blocked | {"sample": {"read": 2, "of": 2}})


def test_a_sampled_finding_is_refused_by_the_export_command_with_exit_2(lake, tmp_path, capsys):
    root, inv = lake
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(inv))
    base = ["inspect", str(root), str(inv_file), "--path", "raw/", "--name", "results", "--as", "parquet-group", "--files", "mms2_results_2*", "--format", "json"]
    with pytest.raises(SystemExit) as code:
        lake_discover.main([*base, "--sample", "2", "--out", str(tmp_path / "sampled.json")])
    assert code.value.code == 3
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(tmp_path / "sampled.json"), "--model", "m"])
    assert code.value.code == 2
    capsys.readouterr()
    with pytest.raises(SystemExit) as code:
        lake_discover.main([*base, "--sample", "5", "--out", str(tmp_path / "verified.json")])
    assert code.value.code == 0
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(tmp_path / "verified.json"), "--model", "m"])
    assert code.value.code == 0


# --- step 10: a folder with a foreign entry ---------------------------------------------------------------------------


def test_a_folder_with_a_foreign_entry_is_no_parquet_group_in_a_new_inventory(lake, monkeypatch):
    root, inv = lake
    spark = next(c for c in inv["candidates"] if c["path"] == "spark/")
    assert spark["kind"] == "file-group" and "format" not in spark
    rec = recording.recording_root(root, monkeypatch)
    with pytest.raises(ValueError):
        group(root, inv, path="spark/")
    assert rec.calls == []
    pydala = asyncio.run(inspect(str(root), inv, path="spark/", name="spark", as_format="pydala"))  # still a valid selection; its listing blocks on _SUCCESS as before
    assert pydala["status"] == "blocked" and "layout conflict" in pydala["reason"] and "sample" not in pydala


def test_a_folder_with_a_foreign_entry_is_blocked_after_the_listing_with_an_inventory_of_0_3_1(lake, monkeypatch):
    root, inv = lake
    old = legacy(inv, root)
    found, rec = asyncio.run(recording.run(root, monkeypatch, old, "spark/", name="spark", as_format="parquet-group"))
    assert found["status"] == "blocked" and "foreign entry" in found["reason"] and found["files"] == [] and found["binding"] is None
    assert rec.ranges() == [] and found["sample"] is None
    pure = group(root, old, path="misc/")  # a pure group without marker is still a group
    assert pure["status"] == "verified" and len(pure["files"]) == 3


def test_an_old_inventory_of_only_a_folder_with_a_foreign_entry_is_indistinguishable_and_exit_2(lake):
    """Owner decision of 22.12.2026: no pure group without marker gives such an inventory away as one of 0.3.x,
    so it is treated like a new inventory and the selection is invalid input before any access."""
    root, inv = lake
    old = legacy(inv, root)
    old["candidates"] = [c for c in old["candidates"] if c["path"] == "." or c["path"].startswith("spark/")]
    with pytest.raises(ValueError):
        group(root, old, path="spark/")


def test_a_foreign_entry_that_appears_after_the_scan_blocks_the_selection(lake):
    root, inv = lake
    (root / "raw/_SUCCESS").touch()
    found = group(root, inv, files="mms2_results_mnl_*")
    assert found["status"] == "blocked" and "foreign entry" in found["reason"] and found["files"] == []


# --- invalid input before any storage access -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "options",
    [
        {"files": ""}, {"files": 3}, {"sample": 1}, {"sample": 0}, {"sample": 1001}, {"sample": True}, {"sample": 2.0}, {"sample": "5"},
    ],
)
def test_invalid_files_or_sample_are_refused_before_any_access(lake, monkeypatch, options):
    root, inv = lake
    rec = recording.recording_root(root, monkeypatch)
    with pytest.raises(ValueError):
        group(root, inv, **options)
    assert rec.calls == []


@pytest.mark.parametrize("as_format", [None, "pydala"])
@pytest.mark.parametrize("options", [{"files": "*"}, {"sample": 2}])
def test_files_and_sample_need_the_parquet_group_mode(lake, monkeypatch, as_format, options):
    root, inv = lake
    rec = recording.recording_root(root, monkeypatch)
    with pytest.raises(ValueError):
        asyncio.run(inspect(str(root), inv, path="misc/" if as_format else "raw/notes.parquet", name="x", as_format=as_format, **options))
    assert rec.calls == []


def test_the_border_values_of_the_sample_are_valid(lake):
    root, inv = lake
    assert group(root, inv, path="misc/", sample=2)["status"] == "sampled"
    assert group(root, inv, path="misc/", sample=1000)["status"] == "verified"


# --- the command line ---------------------------------------------------------------------------------------------------------


def cli(args, capsys):
    with pytest.raises(SystemExit) as code:
        lake_discover.main(args)
    out = capsys.readouterr()
    return code.value.code, out.out, out.err


def test_the_command_line_gives_the_python_document(lake, tmp_path, capsys):
    root, inv = lake
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(inv))
    base = ["inspect", str(root), str(inv_file), "--path", "raw/", "--name", "results", "--as", "parquet-group", "--format", "json"]
    mask = {"generated": "", "used": {}}
    for options, status, exit_code in (
        (["--files", "mms2_results_2*", "--sample", "2"], "sampled", 3),
        (["--files", "mms2_results_2*", "--sample", "5"], "verified", 0),
        (["--files", "mms2_results_2*"], "verified", 0),
        (["--files", "mms2_results_*"], "blocked", 3),
        (["--files", "notes.parquet"], "blocked", 3),
        ([], "blocked", 3),
        (["--max-calls", "5", "--files", "mms2_results_2*"], "incomplete", 3),
    ):
        code, out, _ = cli([*base, *options], capsys)
        document = json.loads(out)
        keywords = {}
        if "--files" in options:
            keywords["files"] = options[options.index("--files") + 1]
        if "--sample" in options:
            keywords["sample"] = int(options[options.index("--sample") + 1])
        if "--max-calls" in options:
            keywords["max_calls"] = int(options[options.index("--max-calls") + 1])
        assert (code, document["status"]) == (exit_code, status), options
        assert document | mask == group(root, inv, **keywords) | mask


def test_the_command_line_refuses_invalid_input_with_exit_2_before_any_access(lake, tmp_path, capsys, monkeypatch):
    root, inv = lake
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(inv))
    rec = recording.recording_root(root, monkeypatch)
    base = ["inspect", str(root), str(inv_file), "--name", "x"]
    for args in (
        ["--path", "misc/", "--as", "parquet-group", "--sample", "1"],
        ["--path", "misc/", "--as", "parquet-group", "--sample", "1001"],
        ["--path", "misc/", "--as", "parquet-group", "--files", ""],
        ["--path", "misc/", "--files", "*"],
        ["--path", "misc/", "--as", "pydala", "--sample", "2"],
        ["--path", "raw/notes.parquet", "--sample", "2"],
        ["--path", "spark/", "--as", "parquet-group"],
        ["--path", A_FILES[0]],
    ):
        assert cli([*base, *args], capsys)[0] == 2, args
    assert rec.calls == []


def test_an_invalid_sample_or_glob_ends_with_exit_2_before_the_root_or_the_inventory_is_looked_at(tmp_path, capsys):
    missing = str(tmp_path / "missing-inventory.json")
    for root in (str(tmp_path / "no-such-root"), str(tmp_path)):
        for args in (
            ["--as", "parquet-group", "--sample", "1"], ["--as", "parquet-group", "--sample", "1001"], ["--as", "parquet-group", "--files", ""],
            ["--files", "*"], ["--sample", "2"], ["--as", "pydala", "--sample", "2"], ["--as", "pydala", "--files", "*"],
        ):
            code, out, err = cli(["inspect", root, missing, "--path", "raw/", "--name", "a", *args], capsys)
            assert code == 2 and out == "" and "Traceback" not in err, (root, args)
    code, out, err = cli(["inspect", str(tmp_path), missing, "--path", "raw/", "--name", "a", "--as", "parquet-group", "--sample", "2"], capsys)
    assert code != 0 and out == "" and "sample" not in err  # a valid option goes on to the missing inventory, whose own error follows


# --- step 11: Hive and PyDala keep the exact comparison -------------------------------------------------------------------------


def test_a_flat_pydala_group_with_differing_schemas_stays_blocked(tmp_path):
    root = tmp_path / "lake"
    put(root / "g/f-1.parquet", {"orderNumber": (pa.int64(), True), "note": (pa.string(), True)})
    put(root / "g/f-2.parquet", {"orderNumber": (pa.int64(), True)})
    inv = asyncio.run(scan(str(root)))
    blocked = asyncio.run(inspect(str(root), inv, path="g/", name="g", as_format="pydala"))
    assert blocked["status"] == "blocked" and "does not match the first file's columns" in blocked["reason"]
    assert "sample" not in blocked and group(root, inv, path="g/")["status"] == "verified"  # only the parquet-group mode builds the union
    assert "missing_in" not in json.dumps(blocked)


def test_a_hive_dataset_keeps_its_exact_comparison(tmp_path):
    root = tmp_path / "lake"
    put(root / "h/year=2025/a.parquet", {"orderNumber": (pa.int64(), True), "note": (pa.string(), True)})
    put(root / "h/year=2026/b.parquet", {"orderNumber": (pa.int64(), True)})
    inv = asyncio.run(scan(str(root)))
    blocked = asyncio.run(inspect(str(root), inv, path="h/", name="h", as_format="pydala"))
    assert blocked["status"] == "blocked" and "does not match the first file's columns" in blocked["reason"]
    assert asyncio.run(inspect(str(root), inv, path="h/", name="h"))["status"] == "blocked"
