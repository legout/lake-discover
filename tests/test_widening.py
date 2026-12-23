"""M22 (spec 0007): opt-in type widening to STRING for Parquet groups.

Synthetic local Parquet files written by PyArrow. The expected values come from the specification's
acceptance cases (W1 to W5), worked out by hand, not from the implementation's output.
"""

import asyncio
import copy
import datetime as dt
import itertools
import json
import os
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import lake_discover
from lake_discover import export_ossie, inspect, scan
from lake_discover.inspection import validate_finding

DOUBLES = pa.array([1.5, 2.5], pa.float64())
NULLS = pa.array([None, None], pa.float64())  # a DOUBLE column without a single value
STRINGS = pa.array(["x", "y"], pa.string())
ID = pa.array([1, 2], pa.int64())


@pytest.fixture
def lake(tmp_path):
    return type(tmp_path)(os.path.realpath(tmp_path))  # macOS: no symlinked temporary path


def put(path, e=None, name="E", **more):
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = {"id": ID, **({name: e} if e is not None else {}), **more}
    pq.write_table(pa.table(columns), path)


def files(root, *columns, name="E"):
    """``g/f0.parquet``, ``g/f1.parquet`` ...: one file per given column of the name ``name``."""
    for i, e in enumerate(columns):
        put(root / f"g/f{i}.parquet", e, name=name)
    return asyncio.run(scan(str(root)))


def group(root, inv, **options):
    return asyncio.run(inspect(str(root), inv, path="g/", name="g", as_format="parquet-group", **options))


def column(finding, name="E"):
    return next(f for f in finding["fields"] if f["name"] == name)


# --- acceptance 1 (W1 to W4): DOUBLE in one file, STRING in the other --------------------------------------------------


def test_double_against_string_is_widened_to_string_and_exported_with_a_cast(lake):
    found = group(lake, files(lake, DOUBLES, STRINGS), widen="string")
    assert found["status"] == "verified" and found["conflicts"] == []
    assert found["files"] == ["g/f0.parquet", "g/f1.parquet"] and found["binding"] == {"format": "parquet", "path": "g/"}
    assert column(found) == {
        "name": "E", "physical": "BYTE_ARRAY", "logical": "STRING", "nullable": True, "datatype": "String",
        "missing_in": 0, "empty_in": 0, "unknown": False, "widened": True,
    }
    assert column(found, "id")["widened"] is False and column(found, "id")["datatype"] == "Integer"
    assert found["widened"] == [{"column": "E", "from": ["DOUBLE"], "to": "STRING"}]
    assert "'E'" in found["reason"] and "DOUBLE" in found["reason"] and "STRING" in found["reason"]  # the display text names it
    validate_finding(found)
    fields = export_ossie([found], model="m")["datasets"][0]["fields"]
    by_name = {f["name"]: f for f in fields}
    assert by_name["E"]["expression"] == {"sql": 'CAST("E" AS VARCHAR)'} and by_name["E"]["datatype"] == "String"
    assert "widen" in by_name["E"]["description"].lower() and "DOUBLE" in by_name["E"]["description"]
    assert by_name["id"]["expression"] == {"sql": '"id"'} and "description" not in by_name["id"]  # the others are untouched


def test_the_order_of_the_files_does_not_matter(lake):
    found = group(lake, files(lake, STRINGS, DOUBLES), widen="string")
    assert found["status"] == "verified" and found["widened"] == [{"column": "E", "from": ["DOUBLE"], "to": "STRING"}]
    assert (column(found)["datatype"], column(found)["widened"]) == ("String", True)


# --- acceptance 2 (W1): without the request nothing changes ----------------------------------------------------------


def test_without_widen_the_conflict_stays_blocked_and_the_document_has_no_new_key(lake):
    inv = files(lake, DOUBLES, STRINGS)
    found = group(lake, inv)
    assert found["status"] == "blocked" and "schema conflict" in found["reason"] and found["fields"] == []
    assert "widened" not in found
    assert found["conflicts"][0]["a"] == {"type": "DOUBLE", "file": "g/f0.parquet"}
    same = group(lake, inv, widen=None)
    mask = {"generated": "", "used": {}}
    assert same | mask == found | mask


def test_a_verified_group_without_a_request_carries_no_widened_keys(lake):
    found = group(lake, files(lake, DOUBLES, DOUBLES))
    assert found["status"] == "verified" and "widened" not in found and all("widened" not in f for f in found["fields"])


@pytest.mark.parametrize("value", ["String", "STRING", "str", "", "integer", True, 1, ["string"]])
def test_every_other_value_of_widen_is_refused_before_any_access(lake, value):
    inv = files(lake, DOUBLES, STRINGS)
    with pytest.raises(ValueError, match="widen"):
        group(lake, inv, widen=value)


def test_widen_is_only_for_a_parquet_group(lake):
    inv = files(lake, DOUBLES, STRINGS)
    with pytest.raises(ValueError, match="widen"):
        asyncio.run(inspect(str(lake), inv, path="g/f0.parquet", name="one", widen="string"))
    with pytest.raises(ValueError, match="widen"):
        asyncio.run(inspect(str(lake), inv, path="g/", name="g", as_format="pydala", widen="string"))


# --- acceptance 3 (W2, W3): several number types and a string --------------------------------------------------------


def test_two_number_types_and_a_string_are_widened_and_both_number_types_are_named(lake):
    found = group(lake, files(lake, pa.array([1, 2], pa.int64()), DOUBLES, STRINGS), widen="string")
    assert found["status"] == "verified"
    assert found["widened"] == [{"column": "E", "from": ["DOUBLE", "INT64"], "to": "STRING"}]  # sorted, whatever the file order
    assert (column(found)["datatype"], column(found)["widened"]) == ("String", True)
    validate_finding(found)


def test_an_annotated_integer_counts_as_a_number(lake):
    found = group(lake, files(lake, pa.array([1, 2], pa.int8()), STRINGS), widen="string")  # INT32 with the INTEGER(8,true) annotation
    assert found["status"] == "verified"
    assert found["widened"] == [{"column": "E", "from": ["INT32 INTEGER(8,true)"], "to": "STRING"}]


def test_a_number_type_that_is_only_empty_somewhere_is_not_a_source_type(lake):
    # f0 holds DOUBLE without a value (E1: no type), f1 DOUBLE with values, f2 strings
    found = group(lake, files(lake, NULLS, DOUBLES, STRINGS), widen="string")
    assert found["status"] == "verified" and found["widened"] == [{"column": "E", "from": ["DOUBLE"], "to": "STRING"}]
    assert (column(found)["empty_in"], column(found)["widened"]) == (1, True)


# --- acceptance 4 (W2): only numbers and booleans widen --------------------------------------------------------------


STAMPS = pa.array([dt.datetime(2025, 1, 1), dt.datetime(2025, 1, 2)], pa.timestamp("us"))
DECIMALS = pa.array([Decimal("1.50"), Decimal("2.50")], pa.decimal128(5, 2))
BINARY = pa.array([b"x", b"y"], pa.binary())


@pytest.mark.parametrize(
    "a, b, types",
    [
        (DOUBLES, STAMPS, ("DOUBLE", "INT64 TIMESTAMP(isAdjustedToUTC=false,unit=MICROS)")),
        (pa.array([1, 2], pa.int32()), pa.array([1, 2], pa.int64()), ("INT32", "INT64")),  # numbers only: no string
        (DOUBLES, pa.array([True, False]), ("DOUBLE", "BOOLEAN")),  # a number against a boolean: no string
        (DECIMALS, STRINGS, ("FIXED_LEN_BYTE_ARRAY(3) DECIMAL(5,2)", "BYTE_ARRAY STRING")),
    ],
)
def test_every_other_combination_stays_blocked_with_widen(lake, a, b, types):
    found = group(lake, files(lake, a, b), widen="string")
    assert found["status"] == "blocked" and "schema conflict" in found["reason"]
    assert found["files"] == [] and found["fields"] == [] and found["binding"] is None
    assert found["widened"] == []
    assert [found["conflicts"][0]["a"]["type"], found["conflicts"][0]["b"]["type"]] == list(types)
    validate_finding(found)


def test_raw_bytes_are_no_string_and_no_type_at_all(lake):
    found = group(lake, files(lake, BINARY, STRINGS), widen="string")  # blocked by the type mapping, as without widen
    assert found["status"] == "blocked" and "no Ossie datatype" in found["reason"] and found["widened"] == []


@pytest.mark.parametrize("order", [(0, 1, 2), (0, 2, 1), (1, 2, 0), (2, 1, 0)])
def test_a_third_type_that_cannot_widen_blocks_the_whole_column_in_any_order(lake, order):
    kinds = (DOUBLES, STRINGS, STAMPS)
    found = group(lake, files(lake, *(kinds[i] for i in order)), widen="string")
    assert found["status"] == "blocked" and found["widened"] == [] and found["conflicts"][0]["column"] == "E"


def test_a_timestamp_beside_two_widenable_types_names_the_pair_that_cannot_widen(lake):
    found = group(lake, files(lake, DOUBLES, STRINGS, STAMPS), widen="string")
    assert found["status"] == "blocked"
    pair = {found["conflicts"][0]["a"]["type"], found["conflicts"][0]["b"]["type"]}
    assert pair & {"INT64 TIMESTAMP(isAdjustedToUTC=false,unit=MICROS)"} and pair != {"DOUBLE", "BYTE_ARRAY STRING"}


def test_a_missing_statistic_in_a_colliding_type_is_still_incomplete_with_widen(lake):
    put(lake / "g/f0.parquet", DOUBLES)
    put(lake / "g/f1.parquet", STRINGS)
    pq.write_table(pa.table({"id": ID, "E": DOUBLES}), lake / "g/f2.parquet", write_statistics=False)
    found = group(lake, asyncio.run(scan(str(lake))), widen="string")
    assert found["status"] == "incomplete" and "statistics missing" in found["reason"] and found["widened"] == []


# --- acceptance 5: boolean against string; equal types are not widened ----------------------------------------------


def test_boolean_against_string_is_widened_and_an_equal_type_beside_it_is_not(lake):
    put(lake / "g/f0.parquet", pa.array([True, False]), F=DOUBLES)
    put(lake / "g/f1.parquet", STRINGS, F=DOUBLES)
    found = group(lake, asyncio.run(scan(str(lake))), widen="string")
    assert found["status"] == "verified"
    assert found["widened"] == [{"column": "E", "from": ["BOOLEAN"], "to": "STRING"}]  # F is DOUBLE in both files
    assert (column(found)["datatype"], column(found)["widened"]) == ("String", True)
    assert (column(found, "F")["datatype"], column(found, "F")["widened"]) == ("Float", False)
    assert found["reason"] is not None and "'F'" not in found["reason"]
    validate_finding(found)
    by_name = {f["name"]: f for f in export_ossie([found], model="m")["datasets"][0]["fields"]}
    assert by_name["E"]["expression"] == {"sql": 'CAST("E" AS VARCHAR)'} and by_name["F"]["expression"] == {"sql": '"F"'}


# --- two integer notations of different width beside a string, in any file order (W2, W3, I1) -------------------------


@pytest.mark.parametrize("order", list(itertools.permutations(["plain32", "small16", "string"])))
def test_an_integer_with_and_without_a_narrow_annotation_beside_a_string_is_widened_in_any_file_order(lake, order):
    columns = {"plain32": pa.array([1, 2], pa.int32()), "small16": pa.array([1, 2], pa.int16()), "string": STRINGS}
    found = group(lake, files(lake, *(columns[k] for k in order)), widen="string")
    # W2: one string and otherwise only numbers (an annotated integer too): widened; I1: INTEGER(16,true) is no INT32 plain
    assert found["status"] == "verified" and found["conflicts"] == []
    assert found["widened"] == [{"column": "E", "from": ["INT32", "INT32 INTEGER(16,true)"], "to": "STRING"}]
    assert (column(found)["datatype"], column(found)["widened"]) == ("String", True)
    validate_finding(found)
    assert export_ossie([found], model="m")["datasets"][0]["fields"][1]["expression"] == {"sql": 'CAST("E" AS VARCHAR)'}


# --- acceptance 6: empty against typed keeps the rule of spec 0006 ---------------------------------------------------


@pytest.mark.parametrize("columns", [(NULLS, STRINGS), (STRINGS, NULLS)])
def test_an_empty_double_against_a_string_is_no_widening(lake, columns):
    found = group(lake, files(lake, *columns), widen="string")
    assert found["status"] == "verified" and found["reason"] is None
    assert found["widened"] == [] and (column(found)["widened"], column(found)["datatype"], column(found)["empty_in"]) == (False, "String", 1)
    validate_finding(found)
    assert export_ossie([found], model="m")["datasets"][0]["fields"][1]["expression"] == {"sql": '"E"'}  # no cast: nothing was widened


# --- names outside the plain alphabet (N3), sampling ----------------------------------------------------------------


def test_a_widened_column_with_a_space_in_its_name_is_listed_but_never_quoted_in_the_reason(lake):
    found = group(lake, files(lake, DOUBLES, STRINGS, name="order number"), widen="string")
    assert found["status"] == "verified" and found["widened"] == [{"column": "order number", "from": ["DOUBLE"], "to": "STRING"}]
    assert "order number" not in found["reason"] and "<name withheld>" in found["reason"]
    field = next(f for f in export_ossie([found], model="m")["datasets"][0]["fields"] if f["name"] == "order_number")
    assert field["expression"] == {"sql": 'CAST("order number" AS VARCHAR)'}


def test_a_sampled_finding_reports_the_widening_of_the_files_read(lake):
    inv = files(lake, DOUBLES, DOUBLES, DOUBLES, STRINGS)
    found = group(lake, inv, widen="string", sample=2)  # f0 and f3
    assert found["status"] == "sampled" and found["files"] == ["g/f0.parquet", "g/f3.parquet"]
    assert found["widened"] == [{"column": "E", "from": ["DOUBLE"], "to": "STRING"}] and found["binding"] is None
    assert found["reason"].startswith("sample: 2 of 4 files read")
    with pytest.raises(ValueError):
        export_ossie([found], model="m")


# --- W5: the finding document -----------------------------------------------------------------------------------------


def widened_finding(lake):
    return group(lake, files(lake, DOUBLES, STRINGS), widen="string")


def test_an_older_finding_without_the_new_keys_stays_valid(lake):
    found = group(lake, files(lake, DOUBLES, DOUBLES))
    validate_finding(found)
    export_ossie([found], model="m")


def mutated(found, change):
    forged = copy.deepcopy(found)
    change(forged)
    return forged


def test_forged_widening_is_refused(lake):
    found = widened_finding(lake)
    validate_finding(found)

    def entry(d):
        return d["widened"][0]

    forgeries = {
        "field flag without a list entry": lambda d: d.update(widened=[]),
        "list entry without a field flag": lambda d: column(d).update(widened=False),
        "entry for a column that does not exist": lambda d: entry(d).update(column="nope"),
        "a key missing from the entry": lambda d: entry(d).pop("to"),
        "another target": lambda d: entry(d).update(to="DOUBLE"),
        "no source type": lambda d: entry(d).update({"from": []}),
        "a source type that never widens": lambda d: entry(d).update({"from": ["INT64 TIMESTAMP(isAdjustedToUTC=false,unit=MICROS)"]}),
        "the string type as its own source": lambda d: entry(d).update({"from": ["BYTE_ARRAY STRING"]}),
        "a repeated source type": lambda d: entry(d).update({"from": ["DOUBLE", "DOUBLE"]}),
        "a column listed twice": lambda d: d["widened"].append(dict(entry(d))),
        "a widened column that is no string": lambda d: column(d).update(physical="DOUBLE", logical=None, datatype="Float"),
        "no reason for a widening": lambda d: d.update(reason=None),
        "a field flag that is not a bool": lambda d: column(d).update(widened="yes"),
        "the list without the flags": lambda d: [f.pop("widened") for f in d["fields"]],
        "flags without the list": lambda d: d.pop("widened"),
    }
    for label, change in forgeries.items():
        with pytest.raises(ValueError):
            validate_finding(mutated(found, change))
            pytest.fail(label)


def test_a_widening_needs_a_distinct_file_for_every_source_and_for_the_string(lake):
    # W2: every source type and the string type is typed in a file of its own, so len(from) + 1 files that have values;
    # I1: the two notations of one integer are one source
    two = widened_finding(lake)  # DOUBLE, STRING
    forged = mutated(two, lambda d: column(d).update(empty_in=1))  # one of the two files is empty: only the string can be left
    with pytest.raises(ValueError):
        validate_finding(forged)
    with pytest.raises(ValueError):
        export_ossie([forged], model="m")
    three = group(lake, files(lake, DOUBLES, pa.array([1, 2], pa.int64()), STRINGS), widen="string")
    assert three["widened"][0]["from"] == ["DOUBLE", "INT64"]
    validate_finding(three)
    for spelled in (["INT32", "INT32 INTEGER(32,true)"], ["INT64", "INT64 INTEGER(64,true)"]):
        forged = mutated(three, lambda d: d["widened"][0].update({"from": spelled}))
        with pytest.raises(ValueError):
            validate_finding(forged)
        with pytest.raises(ValueError):
            export_ossie([forged], model="m")
    for missing in (1, 2):  # a file that lacks the column holds no type of it
        forged = mutated(three, lambda d: column(d).update(missing_in=missing))
        with pytest.raises(ValueError):
            validate_finding(forged)
    validate_finding(mutated(three, lambda d: d["widened"][0].update({"from": ["INT32", "INT32 INTEGER(16,true)"]})))  # distinct, and three files


def test_widened_keys_are_refused_outside_a_parquet_group_and_a_reason_needs_a_widening(lake):
    found = group(lake, files(lake, DOUBLES, DOUBLES), widen="string")
    assert found["widened"] == [] and found["reason"] is None
    validate_finding(found)
    with pytest.raises(ValueError):
        validate_finding(mutated(found, lambda d: d.update(reason="widened to STRING")))  # nothing was widened
    put(lake / "one.parquet", DOUBLES)  # a lone file: a group member would not be selectable
    one = asyncio.run(inspect(str(lake), asyncio.run(scan(str(lake))), path="one.parquet", name="one"))
    with pytest.raises(ValueError):
        validate_finding(one | {"widened": []})


# --- acceptance 7: CLI and Python give the same document -----------------------------------------------------------


def run_cli(capsys, lake, inv_file, *extra):
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(lake), str(inv_file), "--path", "g/", "--name", "g", "--as", "parquet-group", "--format", "json", *extra])
    out = capsys.readouterr()
    return code.value.code, out.out, out.err


def test_the_command_line_gives_the_python_document(lake, capsys):
    inv = files(lake, DOUBLES, STRINGS)
    inv_file = lake / "inv.json"
    inv_file.write_text(json.dumps(inv))
    mask = {"generated": "", "used": {}}
    exit_code, out, _ = run_cli(capsys, lake, inv_file, "--widen", "string")
    assert exit_code == 0 and json.loads(out) | mask == group(lake, inv, widen="string") | mask
    assert json.loads(out)["widened"] == [{"column": "E", "from": ["DOUBLE"], "to": "STRING"}]
    exit_code, out, _ = run_cli(capsys, lake, inv_file)
    assert exit_code == 3 and json.loads(out)["status"] == "blocked" and "widened" not in json.loads(out)
    assert json.loads(out) | mask == group(lake, inv) | mask


def test_the_command_line_refuses_another_value_and_the_wrong_mode_with_exit_2(lake, capsys):
    inv = files(lake, DOUBLES, STRINGS)
    inv_file = lake / "inv.json"
    inv_file.write_text(json.dumps(inv))
    exit_code, out, err = run_cli(capsys, lake, inv_file, "--widen", "int")
    assert (exit_code, out) == (2, "") and "'int'" not in err
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(lake), str(inv_file), "--path", "g/f0.parquet", "--name", "one", "--widen", "string"])
    assert code.value.code == 2 and "widen" in capsys.readouterr().err


def test_the_export_command_writes_the_cast(lake, capsys, tmp_path_factory):
    finding_file = lake / "finding.json"
    finding_file.write_text(json.dumps(widened_finding(lake)))
    out = tmp_path_factory.mktemp("out") / "model.yaml"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m", "--out", str(out)])
    assert code.value.code == 0
    assert 'CAST("E" AS VARCHAR)' in out.read_text()
