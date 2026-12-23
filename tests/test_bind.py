"""M28 (spec 0009 B1-B4, acceptance 5 and 6) and the recorded types of empty files (0009 B3, consumer: 0011 K2).

Synthetic local Parquet files written by PyArrow (and DuckDB, the independent reader the glob and the loss claims are
measured against). Expected values come from the specification's criteria, worked out by hand, not from the
implementation's output. Nothing here touches a cloud, a credential or a real lake.
"""

import asyncio
import copy
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

import lake_discover
from lake_discover import export_ossie, inspect, scan
from lake_discover.documents import dump_yaml
from lake_discover.inspection import validate_finding

NULLS = pa.array([None, None], pa.float64())  # a DOUBLE column without a single value
INTS = pa.array([1, 2], pa.int64())
STRINGS = pa.array(["x", "y"], pa.string())
ID = pa.array([1, 2], pa.int64())


@pytest.fixture
def lake(tmp_path):
    return type(tmp_path)(os.path.realpath(tmp_path))  # macOS: no symlinked temporary path


def put(path, e=None, name="E", **more):
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = {"id": ID, **({name: e} if e is not None else {}), **more}
    pq.write_table(pa.table(columns), path)


def files(root, **columns):
    """``g/<name>.parquet`` for every keyword: the column ``E`` as given."""
    for stem, e in columns.items():
        put(root / f"g/{stem}.parquet", e)
    return asyncio.run(scan(str(root)))


def group(root, inv, **options):
    return asyncio.run(inspect(str(root), inv, path="g/", name="g", as_format="parquet-group", **options))


def column(finding, name="E"):
    return next(f for f in finding["fields"] if f["name"] == name)


def source(model, i=0):
    return model["datasets"][i]["source"]


# --- a synthetic finding of a group for the cases that need exact control of its shape -------------------------------

BASE = {
    "version": 2, "type": "inspection", "generated": "2026-12-23T12:00:00+00:00", "root": "/lake",
    "connection": {"store": "file", "ref": None, "endpoint": None}, "path": "g/", "kind": "parquet-group", "name": "g",
    "status": "verified", "reason": None,
    "budget": {"max_calls": 1000, "max_depth": 25, "deadline_s": 120, "call_timeout_s": 30, "concurrency": 8, "max_footer_bytes": 16777216, "max_metadata_bytes": 67108864},
    "used": {"calls": 8, "elapsed_s": 0.1, "range_bytes": 400, "metadata_bytes": 0},
    "partition_keys": [], "files": ["g/a1.parquet", "g/a2.parquet", "g/a3.parquet", "g/a4.parquet"],
    "fields": [{"name": "id", "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer", "missing_in": 0, "empty_in": 0, "unknown": False}],
    "binding": {"format": "parquet", "path": "g/"}, "sample": None, "conflicts": [], "selection": None,
}
S3 = {"store": "s3", "ref": None, "endpoint": None}


def doc(**change):
    d = copy.deepcopy(BASE)
    d.update(copy.deepcopy(change))
    return d


def with_e(d, physical, logical, datatype, empty_in, empty_types=None, nullable=True):
    e = {"name": "E", "physical": physical, "logical": logical, "nullable": nullable, "datatype": datatype, "missing_in": 0, "empty_in": empty_in, "unknown": False}
    if empty_types is not None:
        e["empty_types"] = empty_types
    d["fields"] = [*d["fields"], e]
    return d


# --- selection: recorded by a new group finding ----------------------------------------------------------------------


def test_a_whole_group_records_a_null_selection_and_a_file_selection_records_its_glob(lake):
    inv = files(lake, a1=INTS, a2=INTS, b1=INTS)
    assert group(lake, inv)["selection"] is None and "selection" in group(lake, inv)
    found = group(lake, inv, files="a*")
    assert found["selection"] == "a*" and found["files"] == ["g/a1.parquet", "g/a2.parquet"]
    validate_finding(found)


def test_a_blocked_and_a_sampled_group_finding_record_the_selection_too(lake):
    inv = files(lake, a1=INTS, a2=STRINGS, a3=INTS)
    blocked = group(lake, inv, files="a*")
    assert blocked["status"] == "blocked" and blocked["selection"] == "a*"
    sampled = group(lake, files(lake, a1=INTS, a2=INTS, a3=INTS), files="a*", sample=2)
    assert sampled["status"] == "sampled" and sampled["selection"] == "a*"


def test_no_other_kind_carries_a_selection(lake):
    put(lake / "g/a.parquet", INTS)
    put(lake / "g/b.parquet", INTS)
    inv = asyncio.run(scan(str(lake)))
    pydala = asyncio.run(inspect(str(lake), inv, path="g/", name="g", as_format="pydala"))
    assert pydala["status"] == "verified" and "selection" not in pydala
    forged = doc(kind="pydala")
    forged["selection"] = None
    with pytest.raises(ValueError, match="Parquet group"):
        validate_finding(forged)


@pytest.mark.parametrize("value", ["", 1, True, ["a*"], {"a": "*"}])
def test_a_forged_selection_is_refused(value):
    with pytest.raises(ValueError):
        validate_finding(doc(selection=value))


def test_an_older_group_finding_without_a_selection_stays_valid_and_exports_unbound():
    old = doc()
    del old["selection"]
    validate_finding(old)
    assert source(export_ossie([old], model="m")) == "g"


# --- empty_types: the types of the empty files, recorded additively --------------------------------------------------


def test_a_column_that_is_empty_in_a_file_records_the_type_of_that_file(lake):
    found = group(lake, files(lake, a=INTS, b=NULLS))
    e = column(found)
    assert (e["physical"], e["empty_in"], e["empty_types"]) == ("INT64", 1, ["DOUBLE"])
    assert "empty_types" not in column(found, "id")  # nothing empty: no key, the document stays as small as before
    validate_finding(found)


def test_the_distinct_types_of_the_empty_files_are_listed_sorted(lake):
    found = group(lake, files(lake, a=INTS, b=NULLS, c=pa.array([None, None], pa.float32()), d=NULLS))
    assert column(found)["empty_in"] == 3 and column(found)["empty_types"] == ["DOUBLE", "FLOAT"]


def test_an_empty_type_in_another_integer_notation_is_the_same_type(lake):
    duckdb = pytest.importorskip("duckdb")
    put(lake / "g/a.parquet", INTS)
    put(lake / "g/c.parquet", INTS)
    duckdb.sql(f"COPY (SELECT 1::BIGINT AS id, NULL::BIGINT AS E) TO '{lake / 'g/b.parquet'}' (FORMAT parquet)")
    duckdb.sql(f"COPY (SELECT 2::BIGINT AS id, NULL::BIGINT AS E) TO '{lake / 'g/d.parquet'}' (FORMAT parquet)")
    put(lake / "g/e.parquet", pa.array([None, None], pa.int64()))  # INT64 without annotation, empty
    found = group(lake, asyncio.run(scan(str(lake))))
    assert found["status"] == "verified"
    assert column(found)["empty_in"] == 3
    assert column(found)["empty_types"] == ["INT64 INTEGER(64,true)"]  # 0008 I1: the two notations are one type, listed once, as the first empty file wrote it
    validate_finding(found)


def test_a_column_that_is_empty_wherever_it_is_present_records_its_types_too(lake):
    found = group(lake, files(lake, a=NULLS, b=NULLS))
    e = column(found)
    assert (e["unknown"], e["empty_in"], e["empty_types"]) == (True, 2, ["DOUBLE"])
    validate_finding(found)


def test_an_older_finding_without_empty_types_stays_valid_and_exports_unbound():
    old = with_e(doc(), "INT64", None, "Integer", 1)
    validate_finding(old)
    assert [f["datatype"] for f in export_ossie([old], model="m")["datasets"][0]["fields"]] == ["Integer", "Integer"]


@pytest.mark.parametrize(
    "empty_in, types",
    [
        (1, "DOUBLE"), (1, [1]), (1, []), (0, ["DOUBLE"]), (1, ["DOUBLE", "FLOAT"]), (1, ["FLOAT", "DOUBLE"]), (2, ["FLOAT", "DOUBLE"]),
        (2, ["DOUBLE", "DOUBLE"]), (2, ["INT64", "INT64 INTEGER(64,true)"]), (2, ["INT32", "INT32 INTEGER(32,true)"]), (1, ["NOPE"]),
        (1, ["DOUBLE JUNK("]), (1, ["FIXED_LEN_BYTE_ARRAY(0)"]), (1, [" DOUBLE"]), (1, ["double"]),
    ],
)
def test_forged_empty_types_are_refused(empty_in, types):
    forged = with_e(doc(), "INT64", None, "Integer", empty_in, types)
    with pytest.raises(ValueError):
        validate_finding(forged)


@pytest.mark.parametrize("types", [["DOUBLE"], ["INT64 INTEGER(64,true)"], ["BYTE_ARRAY STRING", "DOUBLE"], ["FIXED_LEN_BYTE_ARRAY(6) DECIMAL(12,2)"]])
def test_well_formed_empty_types_are_accepted(types):
    validate_finding(with_e(doc(), "INT64", None, "Integer", len(types), types))


def test_empty_types_are_only_for_a_group_field():
    forged = doc(kind="pydala", version=2)
    del forged["selection"]
    forged["fields"][0]["empty_types"] = ["DOUBLE"]
    with pytest.raises(ValueError):
        validate_finding(forged)


# --- B1: without --bind the output is byte-identical -----------------------------------------------------------------


def test_without_bind_the_model_is_byte_identical_with_or_without_the_new_keys(lake):
    found = group(lake, files(lake, a=INTS, b=NULLS))
    stripped = copy.deepcopy(found)
    del stripped["selection"]
    del column(stripped)["empty_types"]
    plain = dump_yaml(export_ossie([found], model="m"))
    assert plain == dump_yaml(export_ossie([stripped], model="m")) == dump_yaml(export_ossie([found], model="m", bind=False))
    assert yaml.safe_load(plain)["datasets"][0]["source"] == "g"  # the logical name, as before


def test_bind_must_be_a_bool():
    with pytest.raises(ValueError):
        export_ossie([doc()], model="m", bind="yes")


# --- B2: the source form ---------------------------------------------------------------------------------------------


def test_a_whole_group_binds_to_its_parquet_glob(lake):
    found = group(lake, files(lake, a1=INTS, a2=INTS))
    model = export_ossie([found], model="m", bind=True)
    assert source(model) == f"read_parquet('{lake}/g/*.parquet')"
    assert model["datasets"][0]["name"] == "g"  # the logical name stays the name
    assert model["datasets"][0]["fields"] == export_ossie([found], model="m")["datasets"][0]["fields"]


def test_a_file_selection_binds_to_its_glob(lake):
    found = group(lake, files(lake, a1=INTS, a2=INTS, b1=INTS), files="a*")
    assert source(export_ossie([found], model="m", bind=True)) == f"read_parquet('{lake}/g/a*')"


def test_a_single_file_binds_to_its_path(lake):
    put(lake / "g/notes.parquet", INTS)
    found = asyncio.run(inspect(str(lake), asyncio.run(scan(str(lake))), path="g/notes.parquet", name="notes"))
    assert found["kind"] == "file" and found["status"] == "verified"
    assert source(export_ossie([found], model="m", bind=True)) == f"read_parquet('{lake}/g/notes.parquet')"


def test_the_root_point_is_dropped_and_a_quote_is_doubled():
    assert source(export_ossie([doc(path=".", binding={"format": "parquet", "path": "."}, files=["a1.parquet", "a2.parquet"])], model="m", bind=True)) == "read_parquet('/lake/*.parquet')"
    quoted = doc(root="/it's/lake", path="o'k/", binding={"format": "parquet", "path": "o'k/"}, files=["o'k/a1.parquet", "o'k/a2.parquet"])
    assert source(export_ossie([quoted], model="m", bind=True)) == "read_parquet('/it''s/lake/o''k/*.parquet')"
    assert source(export_ossie([doc(root="/", files=["g/a1.parquet", "g/a2.parquet"])], model="m", bind=True)) == "read_parquet('/g/*.parquet')"


def test_an_s3_prefix_binds_without_connection_data():
    one = doc(root="s3://bucket/some/prefix/", connection={**S3, "ref": "lodl", "endpoint": "https://s3.example.org"})
    model = export_ossie([one], model="m", bind=True)
    assert source(model) == "read_parquet('s3://bucket/some/prefix/g/*.parquet')"
    text = dump_yaml(model)
    assert "example.org" not in text and "lodl" not in text  # B4: a path or s3://bucket/prefix, never endpoint, profile, region or key
    assert source(export_ossie([doc(root="s3://bucket/", connection=S3)], model="m", bind=True)) == "read_parquet('s3://bucket/g/*.parquet')"


def test_every_finding_of_the_export_is_bound(lake):
    one, two = doc(), doc(name="h", path="h/", binding={"format": "parquet", "path": "h/"}, files=["h/a1.parquet", "h/a2.parquet"])
    model = export_ossie([one, two], model="m", bind=True)
    assert [d["source"] for d in model["datasets"]] == ["read_parquet('/lake/g/*.parquet')", "read_parquet('/lake/h/*.parquet')"]


# --- B3: refuse instead of guessing ----------------------------------------------------------------------------------


def refused(*findings, match=None, **options):
    with pytest.raises(ValueError, match=match):
        export_ossie(list(findings), model="m", bind=True, **options)
    export_ossie(list(findings), model="m", **options)  # the same findings export unbound: only the binding is refused


def test_a_group_finding_without_a_selection_is_refused_bound_and_exports_unbound():
    old = doc()
    del old["selection"]
    refused(old, match="selection")


def test_a_file_of_the_finding_that_the_glob_does_not_match_is_refused():
    refused(doc(selection="a*", files=["g/a1.parquet", "g/b1.parquet"]), match="glob")


def test_a_file_that_a_foreign_family_adds_to_a_selection_is_refused_even_beside_a_valid_finding():
    good = doc(name="ok")
    refused(good, doc(name="g", selection="a*", files=["g/a1.parquet", "g/ab1.parquet", "g/b1.parquet"]), match="glob")


def test_a_whole_group_file_that_the_parquet_glob_does_not_match_is_refused():
    refused(doc(files=["g/B1.PARQUET", "g/a1.parquet"]), match="glob")  # DuckDB globs are case-sensitive


@pytest.mark.parametrize("glob", ["**", "a/**", "**/*.parquet", "a[12]*", "a[!1]*", "[ab]*", "a]*", "a\\*", "a/*", "a*/b"])
def test_a_glob_that_duckdb_reads_differently_is_refused(glob):
    refused(doc(selection=glob, files=["g/a1.parquet", "g/a2.parquet"]))


def test_a_question_mark_is_fine_locally_and_refused_in_s3():
    local = doc(selection="a?.parquet", files=["g/a1.parquet", "g/a2.parquet"])
    assert source(export_ossie([local], model="m", bind=True)) == "read_parquet('/lake/g/a?.parquet')"
    refused(doc(root="s3://bucket/", connection=S3, selection="a?.parquet", files=["g/a1.parquet", "g/a2.parquet"]), match="S3")


def test_a_hash_in_an_s3_path_is_refused():
    refused(doc(root="s3://bucket/", connection=S3, path="g#1/", binding={"format": "parquet", "path": "g#1/"}, files=["g#1/a1.parquet", "g#1/a2.parquet"]))


@pytest.mark.parametrize("name", ["a\\1.parquet", "a\\2.parquet"])
def test_a_file_name_with_a_backslash_is_refused_because_the_glob_skips_it(name):
    refused(doc(selection="a*", files=["g/a1.parquet", f"g/{name}"]))


@pytest.mark.parametrize("root, path", [("/lake*", "g/"), ("/la?ke", "g/"), ("/lake[1]", "g/"), ("/lake", "g*/"), ("/lake", "g/h?/"), ("/lake", "g[1]/"), ("/lake", "*/"), ("/la\\ke", "g/"), ("/lake", "g\\h/")])
def test_glob_characters_in_the_root_or_the_path_are_refused(root, path):
    prefix = "" if path == "." else path
    refused(doc(root=root, path=path, binding={"format": "parquet", "path": path}, files=[prefix + "a1.parquet", prefix + "a2.parquet"]))


def test_a_single_file_whose_path_holds_a_glob_character_is_refused():
    one = {
        "version": 1, "type": "inspection", "generated": "2026-12-23T12:00:00+00:00", "root": "/lake", "connection": {"store": "file", "ref": None, "endpoint": None},
        "path": "g/a[1].parquet", "kind": "file", "name": "a", "status": "verified", "reason": None,
        "budget": {"max_calls": 1000, "max_depth": 25, "deadline_s": 120, "call_timeout_s": 30, "concurrency": 8, "max_footer_bytes": 16777216},
        "used": {"calls": 8, "elapsed_s": 0.1, "range_bytes": 400}, "partition_keys": [], "files": ["g/a[1].parquet"],
        "fields": [{"name": "id", "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer"}],
    }
    refused(one)
    one["path"], one["files"] = "g/a.parquet", ["g/a.parquet"]
    assert source(export_ossie([one], model="m", bind=True)) == "read_parquet('/lake/g/a.parquet')"


HIVE = {
    "version": 1, "type": "inspection", "generated": "2026-12-23T12:00:00+00:00", "root": "/lake", "connection": {"store": "file", "ref": None, "endpoint": None},
    "path": "sales/", "kind": "hive", "name": "sales", "status": "verified", "reason": None,
    "budget": {"max_calls": 1000, "max_depth": 25, "deadline_s": 120, "call_timeout_s": 30, "concurrency": 8, "max_footer_bytes": 16777216},
    "used": {"calls": 8, "elapsed_s": 0.1, "range_bytes": 400}, "partition_keys": ["year"],
    "files": ["sales/year=2025/a.parquet", "sales/year=2026/b.parquet"],
    "fields": [{"name": "amount", "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer"}],
}


def test_a_hive_layout_is_refused():
    refused(HIVE, match="Hive|hive")


def test_a_pydala_layout_is_refused(lake):
    put(lake / "g/a.parquet", INTS)
    put(lake / "g/b.parquet", INTS)
    found = asyncio.run(inspect(str(lake), asyncio.run(scan(str(lake))), path="g/", name="g", as_format="pydala"))
    assert found["status"] == "verified"
    refused(found, match="pydala")


def table(kind, binding, files):
    forged = doc(kind=kind, binding=binding, files=files)
    for key in ("selection", "sample", "conflicts"):
        del forged[key]
    forged["fields"] = [{"name": "id", "physical": "int64" if kind == "ducklake" else "long", "logical": None, "nullable": False, "datatype": "Integer"}]
    return forged


def test_a_table_format_is_refused():
    refused(table("delta", {"format": "delta", "path": "g/", "table_id": "t-1", "version": 3}, ["g/part-0.parquet"]), match="delta")
    iceberg = {"format": "iceberg", "path": "g/", "table_uuid": "123e4567-e89b-12d3-a456-426614174000", "metadata_path": "g/metadata/v1.metadata.json", "snapshot_id": 1}
    refused(table("iceberg", iceberg, ["g/data/a.parquet"]), match="iceberg")
    ducklake = {"format": "ducklake", "path": "g/", "schema": "main", "table": "t", "table_id": 1, "snapshot_id": 1}
    refused(table("ducklake", ducklake, ["g/a.parquet"]), match="ducklake")


@pytest.mark.parametrize(
    "root, store",
    [("az://account/container/", "az"), ("gs://bucket/", "gs"), ("onelake://11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222/Files/", "onelake")],
)
def test_a_root_that_is_no_path_and_no_s3_prefix_is_refused(root, store):
    refused(doc(root=root, connection={"store": store, "ref": None, "endpoint": None}), match="local path or s3")


# B3: lossless reading, from the recorded types of the empty files


def test_a_bigint_beside_an_empty_double_is_refused():
    refused(with_e(doc(), "INT64", None, "Integer", 1, ["DOUBLE"]), match="empty")


def test_a_bigint_beside_an_empty_date_and_an_empty_string_is_refused():
    refused(with_e(doc(), "INT64", None, "Integer", 1, ["INT32 DATE"]))
    refused(with_e(doc(), "INT64", None, "Integer", 1, ["BYTE_ARRAY STRING"]))


def test_a_double_beside_an_empty_int64_is_refused_and_one_wrong_entry_among_good_ones_is_enough():
    refused(with_e(doc(), "DOUBLE", None, "Float", 1, ["INT64"]))
    refused(with_e(doc(), "INT64", None, "Integer", 2, ["DOUBLE", "INT64"]))


@pytest.mark.parametrize(
    "physical, logical, datatype, types",
    [
        ("INT64", None, "Integer", ["INT64"]),
        ("INT64", None, "Integer", ["INT64 INTEGER(64,true)"]),  # 0008: the same type in another notation
        ("INT32", "INTEGER(32,true)", "Integer", ["INT32"]),
        ("DOUBLE", None, "Float", ["DOUBLE"]),
        ("BYTE_ARRAY", "STRING", "String", ["DOUBLE"]),  # a string column reads any empty neighbour: its values stay as they were
        ("BYTE_ARRAY", "STRING", "String", ["BYTE_ARRAY STRING", "FIXED_LEN_BYTE_ARRAY(6) DECIMAL(12,2)", "INT64"]),
    ],
)
def test_an_empty_type_equal_to_the_column_type_or_a_string_column_is_accepted(physical, logical, datatype, types):
    model = export_ossie([with_e(doc(), physical, logical, datatype, len(types), types)], model="m", bind=True)
    assert source(model) == "read_parquet('/lake/g/*.parquet')"


def test_an_empty_file_without_a_recorded_type_is_refused_beside_any_column():
    refused(with_e(doc(), "INT64", None, "Integer", 1))  # an older finding: nothing proves the empty file reads losslessly
    refused(with_e(doc(), "BYTE_ARRAY", "STRING", "String", 1))  # not even beside a string: the file may be a UUID or a JSON


def test_a_column_that_is_left_out_as_unknown_needs_no_type_check():
    d = doc()
    d["fields"] = [*d["fields"], {"name": "E", "physical": None, "logical": None, "nullable": True, "datatype": None, "missing_in": 2, "empty_in": 2, "unknown": True, "empty_types": ["DOUBLE"]}]
    validate_finding(d)
    with pytest.raises(ValueError, match="undetermined"):
        export_ossie([d], model="m", bind=True)
    model = export_ossie([d], model="m", bind=True, unknown="skip")
    assert source(model) == "read_parquet('/lake/g/*.parquet')" and "E" not in [f["name"] for f in model["datasets"][0]["fields"]]


def test_a_widened_column_is_a_string_and_binds(lake):
    found = group(lake, files(lake, a=pa.array([1.5, 2.5], pa.float64()), b=STRINGS, c=NULLS), widen="string")
    assert column(found)["widened"] and column(found)["empty_types"] == ["DOUBLE"]
    model = export_ossie([found], model="m", bind=True)
    assert source(model) == f"read_parquet('{lake}/g/*.parquet')"
    assert model["datasets"][0]["fields"][1]["expression"] == {"sql": 'CAST("E" AS VARCHAR)'}


def test_the_refusal_is_the_whole_export(lake):
    good = group(lake, files(lake, a=INTS, b=INTS))
    bad = with_e(doc(name="bad"), "INT64", None, "Integer", 1, ["DOUBLE"])
    with pytest.raises(ValueError):
        export_ossie([good, bad], model="m", bind=True)


# --- measured against DuckDB: the claims behind B3 -------------------------------------------------------------------


@pytest.fixture
def duck():
    duckdb = pytest.importorskip("duckdb", reason="the independent reader of the glob and loss claims (dev group) is not installed")
    con = duckdb.connect(":memory:", config={"allow_persistent_secrets": False, "autoinstall_known_extensions": False, "autoload_known_extensions": False})
    yield con
    con.close()


def read(con, bound, *select):
    """What DuckDB reads from an exported source: the source as written, plus the options a reader adds (0009 A1)."""
    assert bound.startswith("read_parquet('") and bound.endswith("')")
    return con.execute(f"SELECT {', '.join(select) or '*'} FROM {bound[:-1]}, union_by_name=true, filename=true)").fetchall()


def names(rows):
    return sorted({os.path.basename(r[-1]) for r in rows})


def test_duckdb_reads_the_whole_group_and_exactly_the_files_of_a_selection(lake, duck):
    for stem in ("a_1", "a_2", "b_1", "b_2", "ab_1"):
        put(lake / f"g/{stem}.parquet", INTS)
    inv = asyncio.run(scan(str(lake)))
    whole = export_ossie([group(lake, inv)], model="m", bind=True)
    assert names(read(duck, source(whole), "id", "filename")) == sorted(f"{s}.parquet" for s in ("a_1", "a_2", "b_1", "b_2", "ab_1"))
    only_a = group(lake, inv, files="a_*")
    assert only_a["files"] == ["g/a_1.parquet", "g/a_2.parquet"]
    rows = read(duck, source(export_ossie([only_a], model="m", bind=True)), "id", "filename")
    assert names(rows) == ["a_1.parquet", "a_2.parquet"] and len(rows) == 4  # a foreign family brings nothing unchecked along


def test_duckdb_glob_is_case_sensitive_and_skips_a_backslash_name_which_is_why_both_are_refused(lake, duck):
    put(lake / "g/B.PARQUET", INTS)
    put(lake / "g/a1.parquet", INTS)
    put(lake / "g/w\\v.parquet", INTS)
    assert names(read(duck, f"read_parquet('{lake}/g/*.parquet')", "id", "filename")) == ["a1.parquet"]  # no .PARQUET, no backslash name
    assert names(read(duck, f"read_parquet('{lake}/g/*')", "id", "filename")) == ["B.PARQUET", "a1.parquet"]


def test_duckdb_question_mark_is_one_character_not_one_byte(lake, duck):
    put(lake / "g/\u00e91.parquet", INTS)
    put(lake / "g/a1.parquet", INTS)
    found = group(lake, asyncio.run(scan(str(lake))), files="?1.parquet")
    assert found["files"] == ["g/a1.parquet", "g/\u00e91.parquet"]
    assert names(read(duck, source(export_ossie([found], model="m", bind=True)), "id", "filename")) == ["a1.parquet", "\u00e91.parquet"]


def test_duckdb_reads_a_group_with_a_missing_first_column_a_widened_column_and_an_empty_file(lake, duck):
    put(lake / "g/a.parquet", pa.array([1.5, 2.5], pa.float64()), name="E")
    pq.write_table(pa.table({"id": pa.array([3], pa.int64()), "E": pa.array(["x"], pa.string()), "late": pa.array([7], pa.int64())}), lake / "g/b.parquet")
    put(lake / "g/c.parquet", NULLS, name="E")
    found = group(lake, asyncio.run(scan(str(lake))), widen="string")
    assert found["status"] == "verified"
    model = export_ossie([found], model="m", bind=True)
    rows = duck.execute(f'SELECT id, CAST("E" AS VARCHAR) AS e, "late" FROM {source(model)[:-1]}, union_by_name=true) ORDER BY id, e').fetchall()
    assert rows == [(1, "1.5", None), (1, None, None), (2, "2.5", None), (2, None, None), (3, "x", 7)]


def test_duckdb_makes_a_large_bigint_beside_an_empty_double_a_double_which_is_why_it_is_refused(lake, duck):
    big = 2**60 + 1
    put(lake / "g/a.parquet", pa.array([big, 5], pa.int64()))
    put(lake / "g/b.parquet", NULLS)
    found = group(lake, asyncio.run(scan(str(lake))))
    assert column(found)["empty_types"] == ["DOUBLE"] and column(found)["physical"] == "INT64"
    value = duck.execute(f"SELECT max(E) FROM read_parquet('{lake}/g/*.parquet', union_by_name=true)").fetchone()[0]
    assert value != big  # the oracle: 2**60 + 1 is not a double; the read lost the value the finding calls an Integer
    with pytest.raises(ValueError):
        export_ossie([found], model="m", bind=True)
    assert export_ossie([found], model="m")  # unbound: nothing changed


def test_duckdb_keeps_the_values_of_a_string_column_beside_an_empty_double(lake, duck):
    put(lake / "g/a.parquet", STRINGS)
    put(lake / "g/b.parquet", NULLS)
    found = group(lake, asyncio.run(scan(str(lake))))
    assert column(found)["datatype"] == "String"
    rows = duck.execute(f"SELECT E FROM {source(export_ossie([found], model='m', bind=True))[:-1]}, union_by_name=true) ORDER BY E NULLS LAST").fetchall()
    assert rows == [("x",), ("y",), (None,), (None,)]


# --- the command line ------------------------------------------------------------------------------------------------


def run_cli(capsys, *argv):
    with pytest.raises(SystemExit) as stop:
        lake_discover.main(list(argv))
    out = capsys.readouterr()
    return stop.value.code, out.out, out.err


def write_finding(path, d):
    path.write_text(dump_yaml(d))
    return str(path)


def test_the_command_line_binds_with_bind_and_stays_byte_identical_without(lake, tmp_path_factory, capsys):
    found = group(lake, files(lake, a1=INTS, a2=INTS))
    work = tmp_path_factory.mktemp("work")
    f = write_finding(work / "f.yaml", found)
    code, plain, _ = run_cli(capsys, "export", "ossie", f, "--model", "m")
    assert code == 0 and plain == dump_yaml(export_ossie([found], model="m"))
    assert "source: g\n" in plain
    code, bound, _ = run_cli(capsys, "export", "ossie", f, "--model", "m", "--bind")
    assert code == 0 and yaml.safe_load(bound)["datasets"][0]["source"] == f"read_parquet('{lake}/g/*.parquet')"
    assert yaml.safe_load(bound)["datasets"][0]["fields"] == yaml.safe_load(plain)["datasets"][0]["fields"]


def test_the_command_line_refuses_a_bound_export_with_exit_2_and_writes_nothing(tmp_path, capsys):
    old = doc()
    del old["selection"]
    f = write_finding(tmp_path / "f.yaml", old)
    out = tmp_path / "out.yaml"
    code, stdout, err = run_cli(capsys, "export", "ossie", f, "--model", "m", "--bind", "--out", str(out))
    assert code == 2 and stdout == "" and "selection" in err and not out.exists()


def test_the_help_says_that_bind_discloses_the_root(capsys):
    code, out, _ = run_cli(capsys, "export", "--help")
    flat = " ".join(out.split())
    assert code == 0 and "--bind" in flat and "discloses the root" in flat and "s3://bucket/prefix" in flat


# --- review 1: a file the store does not list, that the bound glob reads ---------------------------------------------


def hidden_lake(root):
    """``g/a1.parquet``, ``g/a2.parquet`` and ``g/a1.parquet#1``: the file system holds three, the store lists two (a name
    ending in ``#`` and digits is a partial upload to object_store)."""
    for stem in ("a1.parquet", "a2.parquet", "a1.parquet#1"):
        put(root / f"g/{stem}", INTS)
    return asyncio.run(scan(str(root)))


def test_duckdb_reads_the_hidden_file_that_the_listing_omits(lake, duck):
    hidden_lake(lake)
    assert names(read(duck, f"read_parquet('{lake}/g/a*')", "id", "filename")) == ["a1.parquet", "a1.parquet#1", "a2.parquet"]  # the oracle
    assert names(read(duck, f"read_parquet('{lake}/g/*.parquet')", "id", "filename")) == ["a1.parquet", "a2.parquet"]


def test_a_selection_that_a_hidden_file_matches_is_blocked_and_one_that_it_does_not_match_is_verified(lake):
    inv = hidden_lake(lake)
    blocked = group(lake, inv, files="a*")
    assert blocked["status"] == "blocked" and blocked["files"] == [] and blocked["binding"] is None
    assert "not listed" in blocked["reason"] and "a1.parquet#1" not in blocked["reason"]  # the name is not echoed
    whole = group(lake, inv)
    assert whole["status"] == "verified" and whole["files"] == ["g/a1.parquet", "g/a2.parquet"]  # *.parquet does not read it
    assert group(lake, inv, files="*.parquet")["status"] == "verified"


def test_a_hidden_file_that_no_selection_reads_changes_nothing(lake):
    put(lake / "g/a1.parquet", INTS)
    put(lake / "g/a2.parquet", INTS)
    put(lake / "g/b1.parquet#7", INTS)
    inv = asyncio.run(scan(str(lake)))
    found = group(lake, inv, files="a*")
    assert found["status"] == "verified" and found["files"] == ["g/a1.parquet", "g/a2.parquet"]


# --- review 2: what DuckDB reads is not always what the finding calls it ----------------------------------------------


D = __import__("decimal").Decimal


def write_e(path, kind, nulls=False):
    """One file ``id`` and ``E`` of a named kind (all null if asked), with the footer notation the case names."""
    arrays = {
        "double": (pa.float64(), [1.5, 2.5]), "decimal40": (pa.decimal256(40, 2), [D("123456789012345678901234567890123456.99"), D("-1")]),
        "decimal20": (pa.decimal128(20, 2), [D("123456789012345678.99"), D("-1")]), "ts_ns": (pa.timestamp("ns"), [1577840523456789123, 0]),
        "date": (pa.date32(), [__import__("datetime").date(2020, 2, 29), __import__("datetime").date(1900, 1, 1)]), "bool": (pa.bool_(), [True, False]),
        "string": (pa.string(), ["x", "y"]), "int64": (pa.int64(), [2**60 + 1, 5]),
        "binary": (pa.binary(), [b"a", b"\xff"]), "fixed": (pa.binary(6), [b"a" * 6, b"b" * 6]), "uuid": (pa.uuid(), [b"a" * 16, b"b" * 16]), "json": (pa.json_(), ["1", "[2]"]),
    }
    t, vals = arrays[kind]
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"id": ID, "E": pa.array([None, None], t) if nulls else pa.array(vals, t)}), path, **({"store_decimal_as_integer": True} if kind == "decimal9" else {}))


def test_a_decimal_above_38_digits_is_read_as_a_double_and_the_bound_export_is_refused(lake, duck):
    write_e(lake / "g/a.parquet", "decimal40")
    inv = asyncio.run(scan(str(lake)))
    found = asyncio.run(inspect(str(lake), inv, path="g/a.parquet", name="a"))
    assert found["status"] == "verified" and column(found)["logical"] == "DECIMAL(40,2)"
    assert duck.execute(f"SELECT typeof(E) FROM read_parquet('{lake}/g/a.parquet')").fetchone()[0] == "DOUBLE"  # the oracle: precision is gone
    with pytest.raises(ValueError, match="DuckDB"):
        export_ossie([found], model="m", bind=True)
    assert export_ossie([found], model="m")  # unbound: nothing changed


def test_a_decimal_above_38_digits_in_a_group_is_refused_too(lake):
    write_e(lake / "g/a.parquet", "decimal40")
    write_e(lake / "g/b.parquet", "decimal40")
    found = group(lake, asyncio.run(scan(str(lake))))
    assert found["status"] == "verified"
    with pytest.raises(ValueError, match="DuckDB"):
        export_ossie([found], model="m", bind=True)


@pytest.mark.parametrize("kind", ["decimal20", "ts_ns", "date", "bool", "int64", "double"])
def test_a_type_that_duckdb_reads_exactly_binds(lake, duck, kind):
    write_e(lake / "g/a.parquet", kind)
    write_e(lake / "g/b.parquet", kind)
    found = group(lake, asyncio.run(scan(str(lake))))
    rows = duck.execute(f"SELECT CAST(E AS VARCHAR) FROM {source(export_ossie([found], model='m', bind=True))[:-1]}, union_by_name=true) ORDER BY id, 1").fetchall()
    assert len(rows) == 4 and all(r[0] is not None for r in rows)


@pytest.mark.parametrize(
    "empty, lossless",
    [
        ("double", True), ("decimal40", True), ("decimal20", True), ("ts_ns", True), ("date", True), ("bool", True), ("int64", True), ("string", True),
        ("binary", False), ("fixed", False), ("uuid", False), ("json", False),
    ],
)
def test_a_string_column_beside_an_empty_file_binds_exactly_when_duckdb_keeps_its_values(lake, duck, empty, lossless):
    write_e(lake / "g/a.parquet", "string")
    write_e(lake / "g/b.parquet", empty, nulls=True)
    found = group(lake, asyncio.run(scan(str(lake))))
    assert found["status"] == "verified" and column(found)["datatype"] == "String"
    try:  # the oracle: the strings come back as strings, and the empty file adds only nulls
        rows = duck.execute(f"SELECT E, typeof(E) FROM read_parquet('{lake}/g/*.parquet', union_by_name=true) ORDER BY E NULLS LAST").fetchall()
        kept = [r[0] for r in rows] == ["x", "y", None, None] and {r[1] for r in rows} == {"VARCHAR"}
    except Exception:
        kept = False
    assert kept is lossless
    if lossless:
        assert export_ossie([found], model="m", bind=True)
    else:
        with pytest.raises(ValueError, match="DuckDB"):
            export_ossie([found], model="m", bind=True)
        assert export_ossie([found], model="m")


def test_a_decimal_stored_as_an_integer_beside_a_string_is_read_as_before(lake, duck):
    put(lake / "g/a.parquet", STRINGS)
    pq.write_table(pa.table({"id": ID, "E": pa.array([None, None], pa.decimal128(9, 2))}), lake / "g/b.parquet", store_decimal_as_integer=True)
    found = group(lake, asyncio.run(scan(str(lake))))
    assert column(found)["empty_types"] == ["INT32 DECIMAL(9,2)"]
    assert export_ossie([found], model="m", bind=True)
    assert [r[0] for r in duck.execute(f"SELECT E FROM read_parquet('{lake}/g/*.parquet', union_by_name=true) ORDER BY E NULLS LAST").fetchall()] == ["x", "y", None, None]


def test_an_empty_type_that_is_not_released_is_refused_beside_a_string_even_in_forged_form():
    for t in ("BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY(16) UUID", "BYTE_ARRAY JSON", "FIXED_LEN_BYTE_ARRAY(6)", "BYTE_ARRAY ENUM", "BYTE_ARRAY DECIMAL(12,2)", "INT64 TIME(isAdjustedToUTC=true,unit=MICROS)"):
        refused(with_e(doc(), "BYTE_ARRAY", "STRING", "String", 1, [t]), match="DuckDB")


@pytest.mark.parametrize("physical, logical", [("INT64", "TIME(isAdjustedToUTC=true,unit=MICROS)"), ("BYTE_ARRAY", "DECIMAL(12,2)"), ("FIXED_LEN_BYTE_ARRAY(17)", "DECIMAL(40,2)")])
def test_a_column_type_that_duckdb_does_not_read_as_the_finding_names_it_is_refused(physical, logical):
    datatype = "Time" if "TIME" in logical else "Decimal"
    refused(with_e(doc(), physical, logical, datatype, 0), match="DuckDB")


# --- review 3: a signature in a selection is never stored, shown or accepted --------------------------------------------

SIGNED = "a?X-Amz-Signature=deadbeef0123*"


def test_a_signed_pattern_is_refused_before_any_access_and_never_echoed(lake):
    inv = files(lake, a1=INTS, a2=INTS)
    with pytest.raises(ValueError) as caught:
        group(lake, inv, files=SIGNED)
    assert "deadbeef" not in str(caught.value)
    with pytest.raises(ValueError) as caught:
        group(lake, inv, files="a\x01*")  # a control character as in a name (spec 0005 N1)
    assert "\x01" not in str(caught.value)


def test_the_command_line_refuses_a_signed_pattern_without_output(lake, tmp_path_factory, capsys):
    inv = files(lake, a1=INTS, a2=INTS)
    work = tmp_path_factory.mktemp("work")
    inv_file = work / "inv.json"
    inv_file.write_text(__import__("json").dumps(inv))
    out = work / "f.yaml"
    code, stdout, err = run_cli(capsys, "inspect", str(lake), str(inv_file), "--path", "g/", "--name", "g", "--as", "parquet-group", "--files", SIGNED, "--out", str(out))
    assert code == 2 and "deadbeef" not in stdout + err and not out.exists()


def test_a_signed_selection_in_a_finding_is_refused_offline_without_echo_bound_or_not():
    for options in ({}, {"bind": True}):
        with pytest.raises(ValueError) as caught:
            export_ossie([doc(selection=SIGNED, files=["g/a1.parquet", "g/a2.parquet"])], model="m", **options)
        assert "deadbeef" not in str(caught.value) and "Signature" not in str(caught.value)
    with pytest.raises(ValueError):
        validate_finding(doc(selection=SIGNED))


@pytest.mark.parametrize("glob", ["a/**secretXYZ", "a[secretXYZ]*", "a\\secretXYZ*"])
def test_a_refused_glob_is_not_echoed(glob):
    with pytest.raises(ValueError) as caught:
        export_ossie([doc(selection=glob, files=["g/a1.parquet", "g/a2.parquet"])], model="m", bind=True)
    assert "secretXYZ" not in str(caught.value)


# --- a backslash: refused where DuckDB's glob would misread it, allowed where the path is exact --------------------------


def test_a_single_file_with_a_backslash_in_its_name_binds_because_duckdb_reads_an_exact_path(lake, duck):
    put(lake / "g/w\\v.parquet", INTS)
    found = asyncio.run(inspect(str(lake), asyncio.run(scan(str(lake))), path="g/w\\v.parquet", name="w"))
    assert found["status"] == "verified"
    bound = source(export_ossie([found], model="m", bind=True))
    assert bound == f"read_parquet('{lake}/g/w\\v.parquet')"
    assert names(read(duck, bound, "id", "filename")) == ["w\\v.parquet"]


def test_a_single_file_in_a_directory_with_a_backslash_binds_and_a_group_there_does_not(lake, duck):
    put(lake / "d\\e/a.parquet", INTS)
    put(lake / "d\\e/b.parquet", INTS)
    inv = asyncio.run(scan(str(lake)))
    one = asyncio.run(inspect(str(lake), inv, path="d\\e/a.parquet", name="a"))
    assert names(read(duck, source(export_ossie([one], model="m", bind=True)), "id", "filename")) == ["a.parquet"]
    with pytest.raises(Exception):  # the oracle: a glob in such a directory finds nothing
        duck.execute(f"SELECT * FROM read_parquet('{lake}/d\\e/*.parquet')").fetchall()
    both = asyncio.run(inspect(str(lake), inv, path="d\\e/", name="g", as_format="parquet-group"))
    assert both["status"] == "verified"
    with pytest.raises(ValueError, match="glob"):
        export_ossie([both], model="m", bind=True)
