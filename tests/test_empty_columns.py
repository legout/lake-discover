"""M21 (spec 0006): empty columns are no type, and findings and candidates carry structured fields.

Synthetic local Parquet files written by PyArrow. The expected values come from the specification's
acceptance cases (E1 to E4, S1), worked out by hand, not from the implementation's output.
"""

import asyncio
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

import lake_discover
from lake_discover import export_ossie, inspect, scan
from lake_discover.inspection import validate_finding
from lake_discover.inventory import validate_inventory

NULLS = pa.array([None, None], pa.float64())  # a column without a single value, written as DOUBLE
VALUES = pa.array([1.5, None], pa.float64())
STRINGS = pa.array(["x", "y"], pa.string())
ID = pa.array([1, 2], pa.int64())


def put(path: Path, e: pa.Array | None, statistics: bool = True, **more: pa.Array) -> None:
    """Two rows: ``id`` INT64 and, unless ``e`` is None, the column ``E`` (and any further columns)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = {"id": ID, **({"E": e} if e is not None else {}), **more}
    pq.write_table(pa.table(columns), path, write_statistics=statistics)


def group(root, inv, path="g/", **options):
    return asyncio.run(inspect(str(root), inv, path=path, name="g", as_format="parquet-group", **options))


def lake(tmp_path, a, b, **options):
    """Two files in ``g/``: ``a.parquet`` and ``b.parquet`` hold the column E as given."""
    put(tmp_path / "g/a.parquet", a, **options)
    put(tmp_path / "g/b.parquet", b)
    return tmp_path, asyncio.run(scan(str(tmp_path)))


def column(finding, name="E"):
    return next(f for f in finding["fields"] if f["name"] == name)


# --- acceptance 1 (E1, E2): empty against typed is compatible --------------------------------------------------------


def test_an_empty_double_column_beside_a_string_column_is_verified_as_string(tmp_path):
    root, inv = lake(tmp_path, NULLS, STRINGS)
    found = group(root, inv)
    assert found["status"] == "verified" and found["reason"] is None and found["conflicts"] == []
    assert found["files"] == ["g/a.parquet", "g/b.parquet"] and found["binding"] == {"format": "parquet", "path": "g/"}
    assert column(found) == {
        "name": "E", "physical": "BYTE_ARRAY", "logical": "STRING", "nullable": True, "datatype": "String",
        "missing_in": 0, "empty_in": 1, "empty_types": ["DOUBLE"], "unknown": False,
    }
    assert (column(found, "id")["empty_in"], column(found, "id")["unknown"]) == (0, False)
    validate_finding(found)
    model = export_ossie([found], model="m")
    assert [f["datatype"] for f in model["datasets"][0]["fields"]] == ["Integer", "String"]


def test_the_order_of_the_files_does_not_matter_for_empty_against_typed(tmp_path):
    root, inv = lake(tmp_path, STRINGS, NULLS)
    found = group(root, inv)
    assert found["status"] == "verified"
    assert (column(found)["physical"], column(found)["datatype"], column(found)["empty_in"], column(found)["nullable"]) == ("BYTE_ARRAY", "String", 1, True)


def test_an_empty_column_beside_the_same_type_needs_no_rule_but_is_counted_and_nullable(tmp_path):
    put(tmp_path / "g/a.parquet", pa.array([1.0, 2.0], pa.float64()))
    put(tmp_path / "g/b.parquet", NULLS)
    found = group(tmp_path, asyncio.run(scan(str(tmp_path))))
    assert found["status"] == "verified"
    assert (column(found)["physical"], column(found)["nullable"], column(found)["empty_in"], column(found)["unknown"]) == ("DOUBLE", True, 1, False)


def test_a_column_that_is_empty_where_present_and_absent_elsewhere_is_unknown(tmp_path):
    put(tmp_path / "g/a.parquet", NULLS)
    put(tmp_path / "g/b.parquet", None)
    found = group(tmp_path, asyncio.run(scan(str(tmp_path))))
    assert found["status"] == "verified"
    assert (column(found)["missing_in"], column(found)["empty_in"], column(found)["unknown"]) == (1, 1, True)


# --- acceptance 2 (E2): two typed types stay blocked, with structured conflicts ---------------------------------------


def test_a_double_with_values_against_strings_stays_blocked_and_names_both_sides(tmp_path):
    root, inv = lake(tmp_path, VALUES, STRINGS)
    found = group(root, inv)
    assert found["status"] == "blocked" and found["files"] == [] and found["fields"] == [] and found["binding"] is None
    assert "schema conflict" in found["reason"] and "'E'" in found["reason"]  # the display text stays
    assert found["conflicts"] == [{
        "column": "E",
        "a": {"type": "DOUBLE", "file": "g/a.parquet"},
        "b": {"type": "BYTE_ARRAY STRING", "file": "g/b.parquet"},
    }]
    validate_finding(found)


def test_a_conflict_in_a_name_outside_the_plain_alphabet_is_withheld_in_the_structure_too(tmp_path):
    odd = 'a" + "b'
    put(tmp_path / "g/a.parquet", None, **{odd: VALUES})
    put(tmp_path / "g/b.parquet", None, **{odd: STRINGS})
    found = group(tmp_path, asyncio.run(scan(str(tmp_path))))
    assert found["status"] == "blocked"
    assert found["conflicts"][0]["column"] == "<name withheld>" and odd not in json.dumps(found)


# --- acceptance 3 (E3): empty everywhere is unknown and not exportable ------------------------------------------------


def test_a_column_empty_in_every_file_is_unknown_and_the_export_names_it(tmp_path):
    root, inv = lake(tmp_path, NULLS, NULLS)
    found = group(root, inv)
    assert found["status"] == "verified" and found["conflicts"] == []
    assert column(found) == {
        "name": "E", "physical": None, "logical": None, "nullable": True, "datatype": None,
        "missing_in": 0, "empty_in": 2, "empty_types": ["DOUBLE"], "unknown": True,
    }
    validate_finding(found)
    with pytest.raises(ValueError, match=r"'E'"):
        export_ossie([found], model="m")


def test_the_export_command_refuses_an_unknown_column_with_exit_2_and_names_it(tmp_path, capsys):
    root, inv = lake(tmp_path, NULLS, NULLS)
    (tmp_path / "finding.json").write_text(json.dumps(group(root, inv)))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(tmp_path / "finding.json"), "--model", "m"])
    assert code.value.code == 2 and "'E'" in capsys.readouterr().err


def test_an_unknown_column_does_not_hide_a_name_the_export_may_not_print(tmp_path):
    odd = "order number"  # a valid column name; the export may name it, it passed the name checks
    put(tmp_path / "g/a.parquet", None, **{odd: NULLS})
    put(tmp_path / "g/b.parquet", None, **{odd: NULLS})
    found = group(tmp_path, asyncio.run(scan(str(tmp_path))))
    with pytest.raises(ValueError, match="order number"):
        export_ossie([found], model="m")


# --- E1 to E3: an all-null column without an Ossie mapping is empty, not unmappable ----------------------------------

BYTES_NULL = pa.array([None, None], pa.binary())  # BYTE_ARRAY without annotation: no Ossie datatype, and not one value
BYTES = pa.array([b"a", None], pa.binary())


@pytest.mark.parametrize("columns", [(BYTES_NULL, STRINGS), (STRINGS, BYTES_NULL)])
def test_an_all_null_unannotated_byte_array_beside_a_string_is_empty_and_verified_as_string(tmp_path, columns):
    root, inv = lake(tmp_path, *columns)  # E1, E2
    found = group(root, inv)
    assert found["status"] == "verified" and found["conflicts"] == []
    assert column(found) == {
        "name": "E", "physical": "BYTE_ARRAY", "logical": "STRING", "nullable": True, "datatype": "String",
        "missing_in": 0, "empty_in": 1, "empty_types": ["BYTE_ARRAY"], "unknown": False,
    }
    validate_finding(found)
    assert [f["datatype"] for f in export_ossie([found], model="m")["datasets"][0]["fields"]] == ["Integer", "String"]


@pytest.mark.parametrize("columns", [(BYTES_NULL, NULLS), (NULLS, BYTES_NULL), (BYTES_NULL, BYTES_NULL)])
def test_an_all_null_unannotated_byte_array_beside_empty_columns_is_unknown(tmp_path, columns):
    root, inv = lake(tmp_path, *columns)  # E3
    found = group(root, inv)
    assert found["status"] == "verified" and found["conflicts"] == []
    assert column(found) == {
        "name": "E", "physical": None, "logical": None, "nullable": True, "datatype": None,
        "missing_in": 0, "empty_in": 2, "empty_types": sorted({"DOUBLE" if c is NULLS else "BYTE_ARRAY" for c in columns}), "unknown": True,
    }
    validate_finding(found)
    with pytest.raises(ValueError, match=r"'E'"):
        export_ossie([found], model="m")
    assert [f["name"] for f in export_ossie([found], model="m", unknown="skip")["datasets"][0]["fields"]] == ["id"]


@pytest.mark.parametrize("columns", [(BYTES, STRINGS), (STRINGS, BYTES), (BYTES, BYTES)])
def test_an_unannotated_byte_array_with_values_still_blocks(tmp_path, columns):
    root, inv = lake(tmp_path, *columns)
    found = group(root, inv)
    assert found["status"] == "blocked" and "no Ossie datatype" in found["reason"] and "'E'" in found["reason"]
    assert found["files"] == [] and found["fields"] == []


def test_an_unannotated_byte_array_without_statistics_still_blocks(tmp_path):
    root, inv = lake(tmp_path, BYTES_NULL, STRINGS, statistics=False)  # the footer cannot show that it is empty
    found = group(root, inv)
    assert found["status"] == "blocked" and "no Ossie datatype" in found["reason"]


def test_a_single_file_with_an_all_null_unannotated_byte_array_still_blocks(tmp_path):
    put(tmp_path / "one.parquet", BYTES_NULL)  # only a Parquet group reads emptiness
    found = asyncio.run(inspect(str(tmp_path), asyncio.run(scan(str(tmp_path))), path="one.parquet", name="one"))
    assert found["status"] == "blocked" and "no Ossie datatype" in found["reason"]


# --- acceptance 4 (E4): a missing statistic where types collide is incomplete ------------------------------------------


def test_a_file_without_statistics_that_collides_in_type_is_incomplete_not_blocked(tmp_path):
    root, inv = lake(tmp_path, VALUES, STRINGS, statistics=False)
    found = group(root, inv)
    assert found["status"] == "incomplete" and found["files"] == [] and found["fields"] == [] and found["binding"] is None
    assert "statistics missing" in found["reason"] and "'E'" in found["reason"] and found["conflicts"] == []


def test_a_collision_with_a_file_without_statistics_is_incomplete_whichever_file_comes_first(tmp_path):
    put(tmp_path / "g/a.parquet", STRINGS)
    put(tmp_path / "g/b.parquet", NULLS, statistics=False)
    found = group(tmp_path, asyncio.run(scan(str(tmp_path))))
    assert found["status"] == "incomplete" and "statistics missing" in found["reason"]


def test_missing_statistics_do_not_matter_without_a_collision(tmp_path):
    root, inv = lake(tmp_path, VALUES, pa.array([3.0, 4.0], pa.float64()), statistics=False)
    found = group(root, inv)
    assert found["status"] == "verified" and (column(found)["physical"], column(found)["empty_in"], column(found)["unknown"]) == ("DOUBLE", 0, False)


def test_a_footer_without_statistics_for_an_all_null_column_is_not_taken_as_empty(tmp_path):
    root, inv = lake(tmp_path, NULLS, STRINGS, statistics=False)  # all-null, but the footer cannot show it
    assert group(root, inv)["status"] == "incomplete"


# --- E1: a sampled finding and the other kinds are untouched ---------------------------------------------------------


def test_emptiness_reads_every_row_group_of_a_file(tmp_path):
    put_two_groups = tmp_path / "g/a.parquet"
    put_two_groups.parent.mkdir(parents=True)
    table = pa.table({"id": pa.array([1, 2], pa.int64()), "E": pa.array([None, 2.5], pa.float64())})
    pq.write_table(table, put_two_groups, row_group_size=1)  # the first group of E is all null, the second is not
    put(tmp_path / "g/b.parquet", STRINGS)
    found = group(tmp_path, asyncio.run(scan(str(tmp_path))))
    assert found["status"] == "blocked" and found["conflicts"][0]["a"]["type"] == "DOUBLE"


def test_a_sampled_finding_carries_the_same_fields(tmp_path):
    for i in range(4):
        put(tmp_path / f"g/f{i}.parquet", NULLS if i == 0 else STRINGS)
    inv = asyncio.run(scan(str(tmp_path)))
    found = group(tmp_path, inv, sample=2)  # the first and the last file
    assert found["status"] == "sampled" and found["files"] == ["g/f0.parquet", "g/f3.parquet"]
    assert (column(found)["datatype"], column(found)["empty_in"], column(found)["unknown"]) == ("String", 1, False)


def test_hive_and_single_files_compare_schemas_exactly_and_carry_no_emptiness(tmp_path):
    put(tmp_path / "one.parquet", NULLS)
    found = asyncio.run(inspect(str(tmp_path), asyncio.run(scan(str(tmp_path))), path="one.parquet", name="one"))
    assert found["status"] == "verified" and "conflicts" not in found
    assert column(found) == {"name": "E", "physical": "DOUBLE", "logical": None, "nullable": True, "datatype": "Float"}
    put(tmp_path / "h/k=1/a.parquet", NULLS)
    put(tmp_path / "h/k=2/a.parquet", VALUES)  # same type, other statistics: still the same schema
    found = asyncio.run(inspect(str(tmp_path), asyncio.run(scan(str(tmp_path))), path="h/", name="h"))
    assert found["status"] == "verified" and "empty_in" not in column(found)


# --- the finding document ---------------------------------------------------------------------------------------------


def test_older_findings_without_the_new_keys_stay_valid_and_forged_ones_are_refused(tmp_path):
    root, inv = lake(tmp_path, NULLS, STRINGS)
    found = group(root, inv)
    old = json.loads(json.dumps(found))
    old.pop("conflicts")
    for f in old["fields"]:
        f.pop("empty_in"), f.pop("unknown"), f.pop("empty_types", None)
    validate_finding(old)  # 0.4.0 and earlier: absent keys mean no empty file and no conflict
    forged = json.loads(json.dumps(found))
    column(forged)["empty_in"] = 5  # more empty files than files read
    with pytest.raises(ValueError):
        validate_finding(forged)
    forged = json.loads(json.dumps(found))
    column(forged)["unknown"] = True  # claims an undetermined type for a column that has one
    with pytest.raises(ValueError):
        validate_finding(forged)
    forged = json.loads(json.dumps(found))
    column(forged)["nullable"] = False  # an empty file makes the column nullable
    with pytest.raises(ValueError):
        validate_finding(forged)
    forged = json.loads(json.dumps(found))
    forged["conflicts"] = [{"column": "E", "a": {"type": "x", "file": "g/a.parquet"}, "b": {"type": "y", "file": "g/b.parquet"}}]  # a verified finding has no conflict
    with pytest.raises(ValueError):
        validate_finding(forged)


def test_the_command_line_gives_the_python_document(tmp_path, capsys):
    root, inv = lake(tmp_path, NULLS, STRINGS)
    inv_file = tmp_path / "inv.json"
    inv_file.write_text(json.dumps(inv))
    for a, b, status, exit_code in ((NULLS, STRINGS, "verified", 0), (VALUES, STRINGS, "blocked", 3), (NULLS, NULLS, "verified", 0)):
        put(tmp_path / "g/a.parquet", a)
        put(tmp_path / "g/b.parquet", b)
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["inspect", str(root), str(inv_file), "--path", "g/", "--name", "g", "--as", "parquet-group", "--format", "json"])
        document = json.loads(capsys.readouterr().out)
        assert (code.value.code, document["status"]) == (exit_code, status)
        mask = {"generated": "", "used": {}}
        assert document | mask == group(root, inv) | mask


# --- acceptance 5 (S1): name families as a structured candidate field -------------------------------------------------


def families_lake(tmp_path, extra=()):
    names = ["alpha_1", "alpha_2", "alpha_3", "beta_1", "beta_2", "delta_7", "delta_8", "single", *extra]
    for name in names:
        put(tmp_path / f"raw/{name}.parquet", STRINGS)
    return asyncio.run(scan(str(tmp_path)))


def test_a_group_with_three_families_lists_pattern_count_and_first_file(tmp_path):
    inv = families_lake(tmp_path)
    raw = next(c for c in inv["candidates"] if c["path"] == "raw/")
    # worked out by hand: digits become #; the largest family first, equal counts by pattern; ``single`` has no family
    assert raw["name_families"] == [
        {"pattern": "alpha_#", "count": 3, "first": "alpha_1.parquet"},
        {"pattern": "beta_#", "count": 2, "first": "beta_1.parquet"},
        {"pattern": "delta_#", "count": 2, "first": "delta_7.parquet"},
    ]
    assert raw["evidence"][1:4] == [  # the display text is unchanged
        "name family alpha_#: 3 files, first alpha_1.parquet",
        "name family beta_#: 2 files, first beta_1.parquet",
        "name family delta_#: 2 files, first delta_7.parquet",
    ]
    validate_inventory(inv)


def test_only_a_pure_group_with_families_carries_name_families(tmp_path):
    inv = families_lake(tmp_path)
    for c in inv["candidates"]:
        if c["path"] != "raw/":
            assert "name_families" not in c, c["path"]
    put(tmp_path / "plain/a.parquet", STRINGS)
    put(tmp_path / "plain/b.parquet", STRINGS)
    plain = next(c for c in asyncio.run(scan(str(tmp_path)))["candidates"] if c["path"] == "plain/")
    assert plain["format"] == "parquet" and plain["name_families"] == []  # a pure group without any family


def test_name_families_show_ten_families_like_the_evidence_and_withhold_odd_names(tmp_path):
    letters = "abcdefghijk"  # eleven families of two files
    inv = families_lake(tmp_path, [f"{x}_{i}" for x in letters for i in (1, 2)] + ["x y_1", "x y_2"])
    raw = next(c for c in inv["candidates"] if c["path"] == "raw/")
    assert len(raw["name_families"]) == 10 and raw["name_families"][0]["pattern"] == "alpha_#"
    assert [f["pattern"] for f in raw["name_families"][:3]] == ["alpha_#", "a_#", "b_#"]  # 3 files first, then twos by pattern ("a_#" < "b_#" < ... < "beta_#")


def test_a_withheld_name_stays_withheld_in_the_structure(tmp_path):
    for name in ("x y_1", "x y_2"):
        put(tmp_path / f"w/{name}.parquet", STRINGS)
    put(tmp_path / "w/z.parquet", STRINGS)
    w = next(c for c in asyncio.run(scan(str(tmp_path)))["candidates"] if c["path"] == "w/")
    assert w["name_families"] == [{"pattern": "<name withheld>", "count": 2, "first": "<name withheld>"}]


def test_an_inventory_without_name_families_stays_valid_and_a_malformed_one_is_refused(tmp_path):
    inv = families_lake(tmp_path)
    old = json.loads(json.dumps(inv))
    for c in old["candidates"]:
        c.pop("name_families", None)
    validate_inventory(old)  # 0.4.0 and earlier
    for bad in (
        {"pattern": "a", "count": 1, "first": "a.parquet"},  # a family has at least two files
        {"pattern": "a", "count": 2},
        {"pattern": "a", "count": "2", "first": "a.parquet"},
        {"pattern": "a", "count": 2, "first": "a.parquet", "x": 1},
    ):
        forged = json.loads(json.dumps(inv))
        next(c for c in forged["candidates"] if c["path"] == "raw/")["name_families"] = [bad]
        with pytest.raises(ValueError):
            validate_inventory(forged)
    forged = json.loads(json.dumps(inv))
    next(c for c in forged["candidates"] if c["path"] == ".")["name_families"] = []  # the root is no marked group
    with pytest.raises(ValueError):
        validate_inventory(forged)


# --- unknown="skip": the export leaves an untyped column out and says so ---------------------------------------------


def test_unknown_skip_leaves_an_empty_column_out_and_names_it(tmp_path):
    root, inv = lake(tmp_path, NULLS, NULLS)
    found = group(root, inv)
    with pytest.raises(ValueError, match=r"'E'"):
        export_ossie([found], model="m")  # the default still refuses
    dataset = export_ossie([found], model="m", unknown="skip")["datasets"][0]
    assert [f["name"] for f in dataset["fields"]] == ["id"]
    assert "E" in dataset["description"]


def test_unknown_skip_refuses_a_dataset_without_any_typed_column_and_a_bad_value(tmp_path):
    root, inv = lake(tmp_path, NULLS, NULLS)
    found = group(root, inv)
    only = {**found, "fields": [f for f in found["fields"] if f["unknown"]]}
    with pytest.raises(ValueError):
        export_ossie([only], model="m", unknown="skip")
    with pytest.raises(ValueError, match="unknown must be"):
        export_ossie([found], model="m", unknown="string")


def export_command(tmp_path, out, *extra):
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(tmp_path / "finding.json"), "--model", "m", "--out", str(out), *extra])
    return code.value.code


def test_the_export_command_takes_unknown_skip_and_defaults_to_error(tmp_path, capsys, tmp_path_factory):
    root, inv = lake(tmp_path, NULLS, NULLS)
    (tmp_path / "finding.json").write_text(json.dumps(group(root, inv)))
    out = tmp_path_factory.mktemp("out")
    assert export_command(tmp_path, out / "default.yaml") == 2 and "'E'" in capsys.readouterr().err  # the default is error
    assert export_command(tmp_path, out / "error.yaml", "--unknown", "error") == 2
    assert not (out / "default.yaml").exists() and not (out / "error.yaml").exists()
    capsys.readouterr()
    assert export_command(tmp_path, out / "skip.yaml", "--unknown", "skip") == 0
    model = yaml.safe_load((out / "skip.yaml").read_text())
    assert model == export_ossie([group(root, inv)], model="m", unknown="skip")  # the same document as Python
    assert [f["name"] for f in model["datasets"][0]["fields"]] == ["id"] and "E" in model["datasets"][0]["description"]


def test_the_export_command_refuses_another_unknown_value_with_exit_2(tmp_path, capsys, tmp_path_factory):
    root, inv = lake(tmp_path, NULLS, NULLS)
    (tmp_path / "finding.json").write_text(json.dumps(group(root, inv)))
    out = tmp_path_factory.mktemp("out") / "m.yaml"
    assert export_command(tmp_path, out, "--unknown", "string") == 2 and not out.exists()
    assert "--unknown" in capsys.readouterr().err
