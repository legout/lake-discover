"""M23 (spec 0008): equivalent notations of a signed full-width integer in a Parquet group.

Synthetic local Parquet files. ``INT32``/``INT64`` without annotation are written by PyArrow, the same type with
the ``INTEGER(32,true)``/``INTEGER(64,true)`` annotation by DuckDB (PyArrow writes no such annotation for a signed
full-width integer). Every file's footer notation is read back by PyArrow itself (``written``), so the
fixtures cannot silently write another notation. The expected values come from the specification's acceptance
cases (I1 to I3), worked out by hand, not from the implementation's output.
"""

import asyncio
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import lake_discover
from lake_discover import export_ossie, inspect, scan
from lake_discover.inspection import map_datatype, validate_finding

duckdb = pytest.importorskip("duckdb", reason="the independent writer of the annotated integers (dev group) is not installed")

KEY = pa.array(["x", "y"], pa.string())
STRINGS = pa.array(["x", "y"], pa.string())

# (name, how a file is written, footer notation) of the types the cases below combine
PLAIN32 = ("plain32", ("arrow", pa.int32()), ("INT32", None))
ANNOT32 = ("annot32", ("duck", "INTEGER"), ("INT32", "INTEGER(32,true)"))
PLAIN64 = ("plain64", ("arrow", pa.int64()), ("INT64", None))
ANNOT64 = ("annot64", ("duck", "BIGINT"), ("INT64", "INTEGER(64,true)"))
UNSIGNED32 = ("unsigned32", ("arrow", pa.uint32()), ("INT32", "INTEGER(32,false)"))
UNSIGNED64 = ("unsigned64", ("arrow", pa.uint64()), ("INT64", "INTEGER(64,false)"))
SMALL16 = ("small16", ("arrow", pa.int16()), ("INT32", "INTEGER(16,true)"))
BYTE8 = ("byte8", ("arrow", pa.int8()), ("INT32", "INTEGER(8,true)"))


@pytest.fixture
def lake(tmp_path):
    return type(tmp_path)(os.path.realpath(tmp_path))  # macOS: no symlinked temporary path


def written(path, column="E"):
    """The footer notation of a column, read by PyArrow from the file: the independent probe of the fixtures."""
    schema = pq.ParquetFile(path).metadata.schema
    c = next(schema.column(i) for i in range(len(schema)) if schema.column(i).name == column)
    logical = json.loads(c.logical_type.to_json())
    notation = None if logical["Type"] == "None" else f"INTEGER({logical['bitWidth']},{str(logical['isSigned']).lower()})"
    return c.physical_type, notation


def put(path, kind, **options):
    """One file ``k`` (a string) and ``E`` (the given integer type), with the footer notation proven."""
    _, (writer, how), notation = kind
    path.parent.mkdir(parents=True, exist_ok=True)
    if writer == "arrow":
        pq.write_table(pa.table({"k": KEY, "E": pa.array([1, 2], how)}), path, **options)
    else:
        duckdb.sql(f"COPY (SELECT 'x' AS k, 1::{how} AS E) TO '{path}' (FORMAT parquet)")
    assert written(path) == notation


def files(root, *kinds):
    """``g/f0.parquet``, ``g/f1.parquet`` ...: one file per kind; a kind that is ``STRINGS`` is a string column."""
    for i, kind in enumerate(kinds):
        if kind is STRINGS:
            (root / "g").mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({"k": KEY, "E": STRINGS}), root / f"g/f{i}.parquet")
        else:
            put(root / f"g/f{i}.parquet", kind)
    return asyncio.run(scan(str(root)))


def group(root, inv, **options):
    return asyncio.run(inspect(str(root), inv, path="g/", name="g", as_format="parquet-group", **options))


def column(finding, name="E"):
    return next(f for f in finding["fields"] if f["name"] == name)


# --- acceptance 1 (I1, I3): the same integer written in two ways -------------------------------------------------------


@pytest.mark.parametrize("plain, annotated", [(PLAIN32, ANNOT32), (PLAIN64, ANNOT64)])
@pytest.mark.parametrize("plain_first", [True, False])
def test_an_integer_with_and_without_the_annotation_is_one_type(lake, plain, annotated, plain_first):
    kinds = (plain, annotated) if plain_first else (annotated, plain)
    found = group(lake, files(lake, *kinds))
    assert found["status"] == "verified" and found["reason"] is None and found["conflicts"] == []
    assert found["files"] == ["g/f0.parquet", "g/f1.parquet"] and found["binding"] == {"format": "parquet", "path": "g/"}
    assert "widened" not in found
    physical, logical = kinds[0][2]  # I3: the notation of the first file where the column is typed, as before
    assert column(found) == {
        "name": "E", "physical": physical, "logical": logical, "nullable": True, "datatype": "Integer",
        "missing_in": 0, "empty_in": 0, "unknown": False,
    }
    validate_finding(found)
    fields = export_ossie([found], model="m")["datasets"][0]["fields"]
    assert {f["name"]: f["datatype"] for f in fields}["E"] == "Integer"


@pytest.mark.parametrize("plain, annotated", [(PLAIN32, ANNOT32), (PLAIN64, ANNOT64)])
def test_three_files_in_two_notations_are_still_one_type(lake, plain, annotated):
    found = group(lake, files(lake, plain, annotated, plain))
    assert found["status"] == "verified" and found["conflicts"] == [] and column(found)["logical"] is None


def test_both_notations_map_to_the_same_ossie_datatype():
    # I2: the mapping of the type itself never differed; the pair is checked so that it cannot start to
    assert map_datatype("INT32", None) == map_datatype("INT32", "INTEGER(32,true)") == "Integer"
    assert map_datatype("INT64", None) == map_datatype("INT64", "INTEGER(64,true)") == "Integer"


def test_a_missing_statistic_in_one_of_two_equivalent_notations_is_no_collision(lake):
    files(lake, PLAIN32, ANNOT32)
    pq.write_table(pa.table({"k": KEY, "E": pa.array([1, 2], pa.int32())}), lake / "g/f0.parquet", write_statistics=False)
    found = group(lake, asyncio.run(scan(str(lake))))
    assert found["status"] == "verified" and found["reason"] is None


# --- acceptance 2 (I1): everything else still blocks -------------------------------------------------------------------


@pytest.mark.parametrize(
    "a, b",
    [
        (PLAIN32, PLAIN64),
        (PLAIN32, ANNOT64),
        (ANNOT32, PLAIN64),
        (ANNOT32, ANNOT64),
        (ANNOT32, UNSIGNED32),
        (PLAIN32, UNSIGNED32),
        (PLAIN64, UNSIGNED64),
        (ANNOT64, UNSIGNED64),
        (SMALL16, PLAIN32),
        (SMALL16, ANNOT32),
        (BYTE8, PLAIN32),
        (PLAIN64, SMALL16),
    ],
)
def test_every_other_pair_of_integers_stays_blocked(lake, a, b):
    found = group(lake, files(lake, a, b))
    assert found["status"] == "blocked" and "schema conflict" in found["reason"]
    assert found["files"] == [] and found["fields"] == [] and found["binding"] is None
    assert len(found["conflicts"]) == 1 and found["conflicts"][0]["column"] == "E"
    names = [" ".join(p for p in kind[2] if p) for kind in (a, b)]
    assert [found["conflicts"][0]["a"]["type"], found["conflicts"][0]["b"]["type"]] == names
    validate_finding(found)


def test_an_equivalent_pair_does_not_hide_a_third_type_that_blocks(lake):
    found = group(lake, files(lake, PLAIN32, ANNOT32, PLAIN64))
    assert found["status"] == "blocked" and found["conflicts"][0]["column"] == "E"
    assert {found["conflicts"][0]["a"]["type"], found["conflicts"][0]["b"]["type"]} <= {"INT32", "INT32 INTEGER(32,true)", "INT64"}
    assert "INT64" in {found["conflicts"][0]["a"]["type"], found["conflicts"][0]["b"]["type"]}


# --- acceptance 3 (I2): with widen="string" an equivalent pair is no widening ----------------------------------------


@pytest.mark.parametrize("plain, annotated", [(PLAIN32, ANNOT32), (PLAIN64, ANNOT64)])
def test_with_widen_an_equivalent_pair_is_not_widened(lake, plain, annotated):
    found = group(lake, files(lake, plain, annotated), widen="string")
    assert found["status"] == "verified" and found["reason"] is None and found["conflicts"] == []
    assert found["widened"] == [] and (column(found)["widened"], column(found)["datatype"]) == (False, "Integer")
    validate_finding(found)
    by_name = {f["name"]: f for f in export_ossie([found], model="m")["datasets"][0]["fields"]}
    assert by_name["E"]["expression"] == {"sql": '"E"'}  # no cast: nothing was widened


@pytest.mark.parametrize("kinds, source", [((PLAIN32, ANNOT32, STRINGS), "INT32"), ((ANNOT32, PLAIN32, STRINGS), "INT32 INTEGER(32,true)")])
def test_a_widened_column_names_an_equivalent_integer_once(lake, kinds, source):
    found = group(lake, files(lake, *kinds), widen="string")
    assert found["status"] == "verified"
    assert found["widened"] == [{"column": "E", "from": [source], "to": "STRING"}]  # the notation of the first file, once
    assert (column(found)["datatype"], column(found)["widened"]) == ("String", True)
    validate_finding(found)


def test_with_widen_a_pair_that_is_not_equivalent_stays_blocked(lake):
    found = group(lake, files(lake, PLAIN32, UNSIGNED32), widen="string")
    assert found["status"] == "blocked" and found["widened"] == [] and found["conflicts"][0]["column"] == "E"


# --- acceptance 4: the command line gives the Python document -------------------------------------------------------


def run_cli(capsys, lake, inv_file, *extra):
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(lake), str(inv_file), "--path", "g/", "--name", "g", "--as", "parquet-group", "--format", "json", *extra])
    out = capsys.readouterr()
    return code.value.code, out.out


def test_the_command_line_gives_the_python_document(lake, capsys):
    inv = files(lake, PLAIN32, ANNOT32)
    inv_file = lake / "inv.json"
    inv_file.write_text(json.dumps(inv))
    mask = {"generated": "", "used": {}}
    exit_code, out = run_cli(capsys, lake, inv_file)
    assert exit_code == 0 and json.loads(out)["status"] == "verified" and json.loads(out) | mask == group(lake, inv) | mask
    exit_code, out = run_cli(capsys, lake, inv_file, "--widen", "string")
    assert exit_code == 0 and json.loads(out) | mask == group(lake, inv, widen="string") | mask
    assert json.loads(out)["widened"] == []
