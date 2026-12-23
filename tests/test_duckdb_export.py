"""M34 (spec 0011 K1-K5 and acceptance 1-5): one DuckDB view per verified dataset, as a .sql script or a .duckdb file.

Synthetic Parquet and Delta files written by PyArrow and deltalake; DuckDB, an independent reader, runs the script and opens
the file. Expected values come from the source data and from the specification, worked out by hand, never from the
export's own output. Nothing here touches a cloud, a credential or the user's ~/.duckdb: every test runs with its own HOME,
and DuckDB's httpfs is not installed there (no extension is ever downloaded). The S3 steps that need httpfs therefore run
against a fake of the ``duckdb`` module (what the export sends and what it lets out), and the two loopback tests run only
where the owner points ``LAKE_DISCOVER_DUCKDB_HOME`` at a HOME that already has the extension.
"""

import asyncio
import copy
import decimal
import os
import socket
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from loops3 import LoopS3

import lake_discover
from lake_discover import duckdb_export, export_sql, inspect, scan
from lake_discover._store import plan_root
from lake_discover.documents import dump_yaml, parse_document

deltalake = pytest.importorskip("deltalake", reason="the independent Delta reader (dev group) is not installed")

KEY, SECRET, TOKEN, ENDPOINT = "AKIAFAKEKEYID", "fakesecretvalue", "faketokenvalue", "http://127.0.0.1:9123"


@pytest.fixture(autouse=True)
def private_home(tmp_path_factory, monkeypatch):
    """DuckDB reads its extension directory from HOME: never the user's."""
    home = tmp_path_factory.mktemp("home")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("UV_OFFLINE", "1")
    return home


@pytest.fixture
def work(tmp_path):
    root = Path(os.path.realpath(tmp_path))  # macOS: no symlinked temporary path
    (root / "out").mkdir()
    return root


def put(path, **columns):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), path)


def check(root, path, name, **options):
    inv = asyncio.run(scan(str(root)))
    return asyncio.run(inspect(str(root), inv, path=path, name=name, **options))


def lake(work):
    """A group under ``area=42`` whose files have a column ``area`` (a folder must not override it), a widened column and a column
    the first file lacks; a Delta table below the same folder with two commits (the first file is dead); one file; a Hive dataset."""
    root = work / "lake"
    put(root / "area=42/g/a.parquet", id=[1, 2], v=pa.array([10, 20], pa.int64()), area=[7, 8])
    put(root / "area=42/g/b.parquet", id=[3, 4], v=["x", "y"], extra=[100, 200], area=[9, 9])
    for i, values in enumerate(([1, 2], [3])):
        table = pa.table({"amount": pa.array(values, pa.int64()), "area": pa.array([7] * len(values), pa.int64())})
        deltalake.write_deltalake(root / "area=42/d", table, mode="error" if i == 0 else "overwrite")
    put(root / "one.parquet", id=[5])
    for year, month, value in (("2025", "01", "20.00"), ("2026", "02", "30.00")):
        amount = pa.array([decimal.Decimal(value)], pa.decimal128(12, 2))
        put(root / f"sales/year={year}/month={month}/{value[:2]}.parquet", amount=amount)
    return root


def findings(root):
    return [
        check(root, "area=42/g/", "g", as_format="parquet-group", widen="string"),
        check(root, "one.parquet", "order"),  # a reserved word: the view needs its quotes
        check(root, "sales/", "sales"),
        check(root, "area=42/d/", "d", as_format="delta"),
    ]


EXPECTED = {
    "g": [
        {"id": 1, "v": "10", "area": 7, "extra": None}, {"id": 2, "v": "20", "area": 8, "extra": None},
        {"id": 3, "v": "x", "area": 9, "extra": 100}, {"id": 4, "v": "y", "area": 9, "extra": 200},
    ],
    "order": [{"id": 5}],
    "sales": [
        {"amount": decimal.Decimal("20.00"), "year": "2025", "month": "01"},
        {"amount": decimal.Decimal("30.00"), "year": "2026", "month": "02"},
    ],
    "d": [{"amount": 3, "area": 7}],
}


def rows(con, view):
    cursor = con.execute(f'SELECT * FROM "{view}"')
    names = [d[0] for d in cursor.description]
    return sorted((dict(zip(names, row, strict=True)) for row in cursor.fetchall()), key=lambda r: repr(sorted(r.items())))


def expected(view):
    return sorted(EXPECTED[view], key=lambda r: repr(sorted(r.items())))


def run_script(sql):
    con = duckdb.connect(":memory:", config={"autoinstall_known_extensions": False, "autoload_known_extensions": False})
    con.execute(sql)
    return con


def cli(capsys, *argv):
    with pytest.raises(SystemExit) as stop:
        lake_discover.main([str(a) for a in argv])
    captured = capsys.readouterr()
    return stop.value.code, captured.out, captured.err


def files_of(findings_, work):
    paths = []
    for i, finding in enumerate(findings_):
        path = work / f"f{i}.yaml"
        path.write_text(dump_yaml(finding))
        paths.append(str(path))
    return paths


def refused(*docs, match, **options):
    with pytest.raises(ValueError, match=match):
        export_sql(list(docs), **options)


# --- acceptance 1 and 2: local datasets, values from the source files ---------------------------------------------------


def test_every_local_kind_is_a_view_with_the_values_of_its_files_as_a_script(work):
    root = lake(work)
    script = export_sql(findings(root))
    con = run_script(script)
    for view in EXPECTED:
        assert rows(con, view) == expected(view), view
    assert "*.parquet" not in script and "/*" not in script  # an exact file list, never a glob


def test_every_local_kind_is_a_view_with_the_values_of_its_files_in_a_database_file(work, capsys):
    root = lake(work)
    out = work / "out/lake.duckdb"
    code, stdout, err = cli(capsys, "export", "duckdb", *files_of(findings(root), work), "--out", out, "--root", root)
    assert (code, stdout, err) == (0, "", "")
    assert sorted(os.listdir(work / "out")) == ["lake.duckdb"]  # no temporary file, no write-ahead log
    con = duckdb.connect(str(out), read_only=True)
    assert sorted(r[0] for r in con.execute("SELECT view_name FROM duckdb_views() WHERE NOT internal").fetchall()) == ["d", "g", "order", "sales"]
    assert con.execute("SELECT count(*) FROM duckdb_tables()").fetchone() == (0,)  # only views
    for view in EXPECTED:
        assert rows(con, view) == expected(view), view


def test_a_file_or_a_column_added_later_does_not_appear(work, capsys):
    root = lake(work)
    found = findings(root)
    out = work / "out/lake.duckdb"
    assert cli(capsys, "export", "duckdb", *files_of(found, work), "--out", out, "--root", root)[0] == 0
    put(root / "area=42/g/c.parquet", id=[99], v=["z"], extra=[1], late=[5])  # a new file with a new column
    put(root / "sales/year=2027/month=03/c.parquet", amount=pa.array([decimal.Decimal("99.00")], pa.decimal128(12, 2)))
    for con in (duckdb.connect(str(out), read_only=True), run_script(export_sql(found))):
        assert rows(con, "g") == expected("g") and rows(con, "sales") == expected("sales")
        assert "late" not in [d[0] for d in con.execute('SELECT * FROM "g"').description]


@pytest.mark.parametrize("folder", ["br]ack", "ha#sh", "we\\ird"])
def test_a_name_with_a_bracket_a_hash_or_a_backslash_is_read_as_written(work, folder):
    root = work / "lake"
    put(root / folder / "a.parquet", id=[1, 2])
    put(root / folder / "b.parquet", id=[3])
    con = run_script(export_sql([check(root, f"{folder}/", "g", as_format="parquet-group")]))
    assert [r["id"] for r in rows(con, "g")] == [1, 2, 3]


# --- the findings the export needs for the cases below --------------------------------------------------------------------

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


def group(path="g/", names=("a1.parquet", "a2.parquet"), **change):
    return doc(path=path, files=[path + n for n in names], binding={"format": "parquet", "path": path}, **change)


def with_e(d, physical, logical, datatype, empty_in, empty_types=None):
    e = {"name": "E", "physical": physical, "logical": logical, "nullable": True, "datatype": datatype, "missing_in": 0, "empty_in": empty_in, "unknown": False}
    if empty_types is not None:
        e["empty_types"] = empty_types
    d["fields"] = [*d["fields"], e]
    return d


HIVE = parse_document(
    """\
version: 1
type: inspection
generated: '2026-12-16T15:05:00+00:00'
root: /lake
connection: {store: file, ref: null, endpoint: null}
path: sales/
kind: hive
name: sales
status: verified
reason: null
budget: {max_calls: 1000, max_depth: 25, deadline_s: 120, call_timeout_s: 30, concurrency: 8, max_footer_bytes: 16777216}
used: {calls: 12, elapsed_s: 0.03, range_bytes: 984}
partition_keys: [year]
files: [sales/year=2025/a.parquet, sales/year=2026/b.parquet]
fields:
  - {name: amount, physical: INT64, logical: null, nullable: false, datatype: Integer}
"""
)


def hive(root="/lake", path="sales/", keys=("year",), column="amount"):
    d = copy.deepcopy(HIVE)
    d["root"], d["path"], d["partition_keys"] = root, path, list(keys)
    d["files"] = [f"{path}{'/'.join(f'{k}={v}' for k, v in zip(keys, ('2025', '1', '2'), strict=False))}/a.parquet"]
    d["fields"][0]["name"] = column
    return d


def table(kind, binding, files, keys=()):
    forged = doc(kind=kind, binding=binding, files=files, partition_keys=list(keys))
    for key in ("selection", "sample", "conflicts"):
        del forged[key]
    forged["fields"] = [{"name": "id", "physical": "int64" if kind == "ducklake" else "long", "logical": None, "nullable": False, "datatype": "Integer"}]
    return forged


# --- acceptance 3: every refusal gives no output --------------------------------------------------------------------------


def test_a_finding_that_is_not_verified_and_a_name_given_twice_refuse_the_whole_export(work):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1])
    put(root / "g/b.parquet", id=pa.array(["x"]))
    blocked = check(root, "g/", "bad", as_format="parquet-group")
    assert blocked["status"] == "blocked"
    refused(doc(), blocked, match="not verified")
    refused(doc(), doc(name="G"), match="more than once")


def test_a_table_format_a_partitioned_delta_table_and_a_pydala_layout_refuse():
    delta = {"format": "delta", "path": "g/", "table_id": "t-1", "version": 3}
    iceberg = {"format": "iceberg", "path": "g/", "table_uuid": "123e4567-e89b-12d3-a456-426614174000", "metadata_path": "g/metadata/v1.metadata.json", "snapshot_id": 1}
    ducklake = {"format": "ducklake", "path": "g/", "schema": "main", "table": "t", "table_id": 1, "snapshot_id": 1}
    assert "part-0.parquet" in export_sql([table("delta", delta, ["g/part-0.parquet"])])  # the unpartitioned Delta table is the supported one
    refused(table("delta", delta, ["g/id=1/part-0.parquet"], keys=["id"]), match="partitioned")
    refused(table("iceberg", iceberg, ["g/data/a.parquet"]), match="iceberg")
    refused(table("ducklake", ducklake, ["g/a.parquet"]), match="ducklake")
    pydala = doc(kind="pydala", partition_keys=["year"], files=["g/year=1/a.parquet"])
    for key in ("selection", "sample", "conflicts"):
        del pydala[key]
    pydala["fields"] = [{"name": "id", "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer"}]
    refused(pydala, match="pydala")


@pytest.mark.parametrize(
    "root, path, names",
    [
        *((root, "g/", ("a1.parquet", "a2.parquet")) for root in ("/la*ke", "/la?ke", "/la[ke")),
        *(("/lake", path, ("a1.parquet", "a2.parquet")) for path in ("g*/", "g?/", "g[1/")),
        *(("/lake", "g/", names) for names in (("a*.parquet", "a2.parquet"), ("a2.parquet", "a?.parquet"), ("a2.parquet", "a[1.parquet"))),  # path-ordered, as a finding lists them
    ],
)
def test_a_glob_character_in_the_root_the_path_or_a_file_name_refuses(root, path, names):
    refused(group(path=path, names=names, root=root), match="glob")


def test_a_hash_refuses_in_s3_only_and_a_question_mark_everywhere():
    s3 = {"root": "s3://bucket/lake/", "connection": S3}
    refused(group(names=("a#1.parquet", "a2.parquet"), **s3), match="glob")
    assert "a#1.parquet" in export_sql([group(names=("a#1.parquet", "a2.parquet"))])  # a local file name with a hash is a file name
    refused(group(path="g?/", **s3), match="glob")


def test_a_partition_segment_with_a_glob_character_refuses():
    d = hive()
    d["files"] = ["sales/year=20*5/a.parquet"]
    refused(d, match="glob")


def test_a_root_that_is_neither_local_nor_s3_refuses():
    refused(doc(root="gs://bucket/", connection={"store": "gs", "ref": None, "endpoint": None}), match="local path or s3")


def test_a_hive_folder_above_the_dataset_named_like_a_column_or_a_partition_key_refuses_and_only_a_hive_layout_cares():
    refused(hive(root="/data/area=42/lake", column="area"), match="above the dataset")
    refused(hive(root="/data/AREA=42/lake", column="area"), match="above the dataset")  # DuckDB names are not case sensitive
    refused(hive(path="area=42/sales/", column="area"), match="above the dataset")
    refused(hive(root="/data/year=1/lake"), match="above the dataset")  # the partition key itself
    assert "hive_partitioning=true" in export_sql([hive(root="/data/area=42/lake")])  # no column of that name: nothing to override
    assert "area=42" in export_sql([group(root="/data/area=42/lake")])  # a flat group is read without the hive automatics


def test_two_partition_keys_that_differ_only_in_letter_case_refuse():
    d = hive(keys=("Year", "year"))
    refused(d, match="letter case")


def test_a_hive_view_reads_the_keys_as_text_and_a_group_without_the_hive_automatics():
    script = export_sql([hive()])
    assert "hive_partitioning=true" in script and "hive_types={'year': 'VARCHAR'}" in script and "union_by_name=true" in script
    assert "hive_partitioning=false" in export_sql([doc()]) and "union_by_name=true" in export_sql([doc()])


def test_a_big_integer_beside_an_empty_double_refuses_and_so_does_an_older_finding_without_the_empty_types(work):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1], E=pa.array([2**60 + 1], pa.int64()))
    put(root / "g/b.parquet", id=[2], E=pa.array([None], pa.float64()))
    found = check(root, "g/", "g", as_format="parquet-group")
    assert found["status"] == "verified"
    refused(found, match="empty")
    refused(with_e(doc(), "INT64", None, "Integer", 1, ["DOUBLE"]), match="empty")
    refused(with_e(doc(), "INT64", None, "Integer", 1), match="empty")  # an older finding: nothing says what the empty file is


def test_an_empty_file_of_the_same_type_keeps_a_big_integer_exact(work):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1], E=pa.array([2**60 + 1], pa.int64()))
    put(root / "g/b.parquet", id=[2], E=pa.array([None], pa.int64()))
    con = run_script(export_sql([check(root, "g/", "g", as_format="parquet-group")]))
    assert rows(con, "g") == [{"id": 1, "E": 2**60 + 1}, {"id": 2, "E": None}]
    d = with_e(doc(), "BYTE_ARRAY", "STRING", "String", 1, ["DOUBLE"])  # a string column reads any empty neighbour as it is
    assert "CREATE VIEW" in export_sql([d])


def test_a_column_empty_in_every_file_refuses_or_is_left_out_and_named_and_a_dataset_without_a_typed_column_refuses(work):
    d = doc()
    d["fields"] = [*d["fields"], {"name": "E", "physical": None, "logical": None, "nullable": True, "datatype": None, "missing_in": 2, "empty_in": 2, "unknown": True, "empty_types": ["DOUBLE"]}]
    refused(d, match="undetermined")
    script = export_sql([d], unknown="skip")
    assert '"E"' not in script.replace("-- ", "") and "E" in [line for line in script.splitlines() if "undetermined" in line][0]
    only = doc()
    only["fields"] = [{**d["fields"][1], "missing_in": 0, "empty_in": 4}]
    refused(only, match="no column with a type", unknown="skip")
    with pytest.raises(ValueError, match="unknown"):
        export_sql([doc()], unknown="drop")


def test_no_dataset_name_or_column_name_can_break_out_of_its_quotes():
    d = doc()
    d["fields"] = [{"name": 'a"b', "physical": "INT64", "logical": None, "nullable": False, "datatype": "Integer", "missing_in": 0, "empty_in": 0, "unknown": False}]
    d["root"] = "/la'ke"
    script = export_sql([d])
    assert '"a""b"' in script and "/la''ke/g/a1.parquet" in script


def test_the_command_line_refuses_without_output_and_names_no_input(work, capsys):
    good = work / "good.yaml"
    good.write_text(dump_yaml(doc()))
    bad = work / "bad.yaml"
    bad.write_text(dump_yaml(group(root="/la*ke", name="h")))
    existing = work / "out/there.duckdb"
    existing.write_bytes(b"mine")
    for out, files in (
        (work / "out/x.sql", [good, bad]), (work / "out/x.duckdb", [good, bad]), (work / "out/x.txt", [good]), (existing, [good]), (work / "out/there.sql", [good, good]),
    ):
        code, stdout, err = cli(capsys, "export", "duckdb", *files, "--out", out, *(("--root", "/lake") if out.suffix == ".duckdb" else ()))
        assert (code, stdout) == (2, "") and err.startswith("error:") and "la*ke" not in err
        assert not out.exists() or out == existing
    assert existing.read_bytes() == b"mine" and sorted(os.listdir(work / "out")) == ["there.duckdb"]  # never overwritten, nothing left behind


def test_a_target_inside_a_local_root_is_refused(work, capsys):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1])
    put(root / "g/b.parquet", id=[2])
    path = work / "g.yaml"
    path.write_text(dump_yaml(check(root, "g/", "g", as_format="parquet-group")))
    for name in ("x.sql", "x.duckdb"):
        code, _, err = cli(capsys, "export", "duckdb", path, "--out", root / name, *(("--root", root) if name.endswith("duckdb") else ()))
        assert code == 2 and "outside" in err and not (root / name).exists()


# --- K1: whole or nothing, temporary file and write-ahead log gone, budgets --------------------------------------------------


def test_a_view_that_fails_to_build_leaves_neither_a_target_nor_a_temporary_file(work, capsys):
    root = work / "lake"
    put(root / "ok/a.parquet", id=[1])
    put(root / "gone/a.parquet", id=[2])
    found = [check(root, "ok/a.parquet", "ok"), check(root, "gone/a.parquet", "gone")]
    (root / "gone/a.parquet").unlink()  # the second view cannot be built: the first one had been
    before = sorted(os.listdir(work / "out"))
    code, out, err = cli(capsys, "export", "duckdb", *files_of(found, work), "--out", work / "out/x.duckdb", "--root", root)
    assert (code, out) == (1, "") and err.startswith("error:")
    assert sorted(os.listdir(work / "out")) == before == []


def test_a_deadline_that_is_over_aborts_before_anything_is_written(work, capsys):
    root = work / "lake"
    put(root / "one.parquet", id=[1])
    path = files_of([check(root, "one.parquet", "one")], work)[0]
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.duckdb", "--root", root, "--deadline", "0.000001")
    assert (code, out) == (1, "") and "deadline" in err
    assert os.listdir(work / "out") == []
    assert cli(capsys, "export", "duckdb", path, "--out", work / "out/x.sql", "--deadline", "5")[0] == 2  # budgets belong to a database file


# --- K1/K4 acceptance 5: the script needs neither DuckDB nor a request -----------------------------------------------------


def s3_group(connection=None, **change):
    return group(root="s3://bucket/lake/", connection=connection or {"store": "s3", "ref": None, "endpoint": ENDPOINT}, **change)


def test_a_script_for_s3_files_is_written_without_a_request_or_an_import_of_duckdb(work, capsys, monkeypatch):
    def no_connection(self, *args, **kwargs):
        raise AssertionError("no request: the script is written from the findings alone")

    monkeypatch.setattr(socket.socket, "connect", no_connection)
    monkeypatch.setitem(sys.modules, "duckdb", None)  # an import attempt now fails
    path = work / "s3.yaml"
    path.write_text(dump_yaml(s3_group()))
    out = work / "out/s3.sql"
    code, stdout, err = cli(capsys, "export", "duckdb", path, "--out", out)
    assert (code, stdout, err) == (0, "", "")
    script = out.read_text()
    assert "'s3://bucket/lake/g/a1.parquet'" in script and "SECRET" in script.upper()  # the files, and who has to create the secret
    for text in ("127.0.0.1", "9123", KEY, "http"):
        assert text not in script  # no endpoint, no key
    assert "export_sql" in lake_discover.__all__
    code, stdout, err = cli(capsys, "export", "duckdb", path, "--out", "-")
    assert (code, err) == (0, "") and stdout == script  # the same script on stdout, like every other command


# --- K5: the database file, an S3 root and a connection the caller names ------------------------------------------------------


class FakeDuckdb:
    """What the export sends to DuckDB and what DuckDB may say back, without httpfs."""

    class Error(Exception):
        pass

    class InterruptException(Error):
        pass

    def __init__(self, fail=None, block=False, delay=0.0):
        self.delay = delay
        self.fail, self.block, self.statements, self.path, self.config, self.interrupted = fail or {}, block, [], None, None, threading.Event()

    def connect(self, path, config=None):
        self.path, self.config = path, config
        Path(path).write_bytes(b"not a real database")
        return SimpleNamespace(execute=self.execute, interrupt=self.interrupted.set, close=lambda: None)

    def execute(self, sql, params=None):
        self.statements.append((sql, params))
        time.sleep(self.delay)
        for needle, error in self.fail.items():
            if needle in sql.upper():
                raise error
        if self.block and sql.startswith("CREATE VIEW"):
            assert self.interrupted.wait(10), "the call timeout did not interrupt the statement"
            raise self.InterruptException("INTERRUPT Error: Interrupted!")
        return SimpleNamespace(fetchall=list)


S3_ARGS = ("--root", "s3://bucket/lake/", "--endpoint-url", ENDPOINT, "--allow-http", "--access-key-id", KEY, "--secret-access-key", SECRET, "--session-token", TOKEN)


@pytest.fixture
def s3_finding(work):
    path = work / "s3.yaml"
    path.write_text(dump_yaml(s3_group()))
    return path


def fake(monkeypatch, **options):
    module = FakeDuckdb(**options)
    monkeypatch.setattr(duckdb_export, "load_duckdb", lambda: module)
    return module


def test_the_secret_is_created_in_memory_with_bound_parameters_and_nothing_is_downloaded(work, capsys, monkeypatch, s3_finding):
    module = fake(monkeypatch)
    out = work / "out/s3.duckdb"
    code, stdout, err = cli(capsys, "export", "duckdb", s3_finding, "--out", out, *S3_ARGS)
    assert (code, stdout, err) == (0, "", "")
    assert module.config["allow_persistent_secrets"] is False and module.config["autoinstall_known_extensions"] is False and module.config["autoload_known_extensions"] is False
    texts = [sql for sql, _ in module.statements]
    assert "LOAD httpfs" in texts and not any(t.upper().startswith(("INSTALL", "FORCE")) for t in texts)
    (secret,) = [(sql, params) for sql, params in module.statements if "SECRET" in sql.upper()]
    for value in (KEY, SECRET, TOKEN, "127.0.0.1", "9123"):
        assert value not in secret[0] and not any(value in sql for sql in texts)  # never as SQL text
    assert {KEY, SECRET, TOKEN, "127.0.0.1:9123"} <= set(secret[1])  # bound
    first_view = min(i for i, t in enumerate(texts) if t.startswith("CREATE VIEW"))
    assert texts.index("LOAD httpfs") < texts.index(secret[0]) < first_view
    views = [sql for sql in texts if sql.startswith("CREATE VIEW")]
    assert len(views) == 1 and "'s3://bucket/lake/g/a1.parquet'" in views[0]
    assert Path(module.path).parent == out.parent and Path(module.path) != out  # built beside the target
    assert os.listdir(work / "out") == ["s3.duckdb"]


@pytest.mark.parametrize("stage", ["LOAD HTTPFS", "SECRET", "CREATE VIEW"])
def test_every_message_is_cleaned_of_the_key_the_secret_the_token_and_the_endpoint(work, capsys, monkeypatch, s3_finding, stage):
    leak = f"HTTP 403 at {ENDPOINT}/bucket/lake/g/a1.parquet with {KEY} {SECRET} {TOKEN} host 127.0.0.1 port 9123"
    module = fake(monkeypatch, fail={stage: FakeDuckdb.Error(leak)})
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS)
    assert code == 1 and out == "" and err.startswith("error:")
    for value in (KEY, SECRET, TOKEN, "127.0.0.1", "9123"):
        assert value not in err
    assert os.listdir(work / "out") == [] and module.path is not None  # the temporary file is gone


def test_a_missing_httpfs_is_named_and_a_call_timeout_interrupts_the_statement(work, capsys, monkeypatch, s3_finding):
    fake(monkeypatch, fail={"LOAD HTTPFS": FakeDuckdb.Error(f"IO Error: Extension httpfs not found {KEY}")})
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS)
    assert (code, out) == (1, "") and "httpfs" in err and KEY not in err and "INSTALL" in err  # the owner installs it; the export never does
    module = fake(monkeypatch, block=True)
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS, "--call-timeout", "0.2")
    assert (code, out) == (1, "") and "timeout" in err and module.interrupted.is_set()
    assert os.listdir(work / "out") == []


@pytest.mark.parametrize(
    "extra",
    [
        (),  # no root and no connection for an S3 finding: an endpoint never comes from the finding alone
        ("--root", "s3://other/lake/", "--endpoint-url", ENDPOINT, "--allow-http", "--access-key-id", KEY, "--secret-access-key", SECRET),
        ("--root", "s3://bucket/lake/", "--endpoint-url", "http://127.0.0.1:9124", "--allow-http", "--access-key-id", KEY, "--secret-access-key", SECRET),
        ("--root", "s3://bucket/lake/", "--access-key-id", KEY, "--secret-access-key", SECRET),
    ],
)
def test_a_root_or_connection_that_does_not_match_the_finding_is_refused_before_duckdb_is_opened(work, capsys, monkeypatch, s3_finding, extra):
    module = fake(monkeypatch)
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *extra)
    assert (code, out) == (2, "") and err.startswith("error:") and module.path is None
    for value in (KEY, SECRET, "127.0.0.1", "other"):
        assert value not in err
    assert os.listdir(work / "out") == []


def test_connection_options_belong_to_a_database_file(work, capsys, s3_finding):
    for out in ("x.sql", "x.duckdb"):
        args = [s3_finding, "--out", work / "out" / out]
        if out == "x.sql":
            args += list(S3_ARGS)
        else:
            args += ["--secret-access-key", SECRET]  # without the rest: no root
        code, stdout, err = cli(capsys, "export", "duckdb", *args)
        assert (code, stdout) == (2, "") and SECRET not in err
    assert os.listdir(work / "out") == []


def test_a_missing_httpfs_in_the_real_duckdb_is_reported_and_nothing_is_downloaded_or_written(work, capsys, s3_finding):
    try:
        probe = duckdb.connect(":memory:", config={"autoinstall_known_extensions": False, "autoload_known_extensions": False})
        probe.execute("LOAD httpfs")
        pytest.skip("this DuckDB has httpfs here")
    except duckdb.Error:
        pass
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS)
    assert (code, out) == (1, "") and "httpfs" in err and KEY not in err
    assert os.listdir(work / "out") == []


# --- acceptance 4 against the loopback service: only where httpfs is installed (never downloaded) -----------------------------


def prepared_home(monkeypatch):
    home = os.environ.get("LAKE_DISCOVER_DUCKDB_HOME")
    if not home:
        pytest.skip("httpfs is not available offline in this test environment; set LAKE_DISCOVER_DUCKDB_HOME to a HOME that has DuckDB's httpfs")
    monkeypatch.setenv("HOME", home)


def served(tmp_path):
    objects = {}
    for i, values in enumerate(([1, 2], [3, 4]), 1):
        path = tmp_path / f"a{i}.parquet"
        pq.write_table(pa.table({"id": values}), path)
        objects[f"lake/g/a{i}.parquet"] = path.read_bytes()
    server = LoopS3(objects, {KEY: SECRET})
    server.start()
    return server


@pytest.mark.network
def test_the_database_file_of_an_s3_dataset_holds_neither_the_key_nor_the_endpoint(work, capsys, monkeypatch):
    prepared_home(monkeypatch)
    server = served(work)
    path = work / "s3.yaml"
    path.write_text(dump_yaml(s3_group(connection={"store": "s3", "ref": None, "endpoint": server.url})))
    out = work / "out/s3.duckdb"
    args = ("--root", "s3://bucket/lake/", "--endpoint-url", server.url, "--allow-http", "--access-key-id", KEY, "--secret-access-key", SECRET)
    code, stdout, err = cli(capsys, "export", "duckdb", path, "--out", out, *args)
    assert (code, stdout, err) == (0, "", "")
    content = out.read_bytes()
    assert KEY.encode() not in content and SECRET.encode() not in content and b"127.0.0.1" not in content and str(server.port).encode() not in content
    assert server.signed_with(KEY) and os.listdir(work / "out") == ["s3.duckdb"]


@pytest.mark.network
@pytest.mark.parametrize("failure", ["403", "500", "connection", "secret"])
def test_a_403_a_500_a_lost_connection_and_a_wrong_secret_show_neither_the_key_nor_the_secret_nor_the_endpoint(work, capsys, monkeypatch, failure):
    prepared_home(monkeypatch)
    server = served(work)
    path = work / "s3.yaml"
    path.write_text(dump_yaml(s3_group(connection={"store": "s3", "ref": None, "endpoint": server.url})))
    secret = SECRET
    if failure == "403":
        server.rules = {"GET /bucket/lake/g/a1.parquet": ("deny", 0)}
    elif failure == "500":
        server.rules = {"GET /bucket/lake/g/a1.parquet": ("error", 0)}
    elif failure == "connection":
        server.stop()
        time.sleep(0.2)
    else:
        server.enforce, secret = True, "wrongsecretvalue"  # signed with another secret than the service knows
    args = ("--root", "s3://bucket/lake/", "--endpoint-url", server.url, "--allow-http", "--access-key-id", KEY, "--secret-access-key", secret)
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/s3.duckdb", *args, "--deadline", "20")
    assert (code, out) == (1, "") and err.startswith("error:")
    for value in (KEY, SECRET, secret, "127.0.0.1", str(server.port)):
        assert value not in err
    assert os.listdir(work / "out") == []


def test_a_column_left_out_by_unknown_skip_is_named_on_stderr_for_a_database_file(work, capsys):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1], E=pa.array([None], pa.float64()))
    put(root / "g/b.parquet", id=[2], E=pa.array([None], pa.float64()))
    found = check(root, "g/", "g", as_format="parquet-group")
    path = files_of([found], work)[0]
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.duckdb", "--root", root)
    assert code == 2 and "undetermined" in err and os.listdir(work / "out") == []
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.duckdb", "--root", root, "--unknown", "skip")
    assert (code, out) == (0, "") and "g: E" in err
    con = duckdb.connect(str(work / "out/x.duckdb"), read_only=True)
    assert [d[0] for d in con.execute('SELECT * FROM "g"').description] == ["id"] and rows(con, "g") == [{"id": 1}, {"id": 2}]


def test_each_export_kind_refuses_the_options_of_the_other(work, capsys):
    path = work / "f.yaml"
    path.write_text(dump_yaml(doc()))
    for argv in (
        ("ossie", path, "--model", "m", "--root", "/lake"), ("ossie", path, "--model", "m", "--deadline", "5"), ("ossie", path), ("duckdb", path, "--model", "m"), ("duckdb", path, "--bind"),
    ):
        code, out, err = cli(capsys, "export", *argv)
        assert (code, out) == (2, "") and err.startswith("error:"), argv


# --- review of c44c048 ---------------------------------------------------------------------------------------------------


def test_a_hive_path_with_a_backslash_refuses_because_duckdb_would_read_another_key_value(work):
    root = work / "lake"
    put(root / "s/year=a\\b/x.parquet", v=[1])
    put(root / "s/year=c/x.parquet", v=[2])
    found = check(root, "s/", "s")
    assert found["status"] == "verified" and found["partition_keys"] == ["year"]
    refused(found, match="backslash")  # DuckDB would give the first file the key 'a', not 'a\\b'
    d = hive()
    d["files"] = ["sales/year=01/id=999\\foo.parquet"]
    refused(d, match="backslash")
    refused(hive(root="/da\\ta"), match="backslash")
    assert "a\\b.parquet" in export_sql([group(names=("a1.parquet", "a\\b.parquet"))])  # a flat group reads the exact path as written


def forged_column(finding, name):
    """The finding as it would read if its files had a column ``name`` that none of them has."""
    d = copy.deepcopy(finding)
    d["fields"] = [*d["fields"], {**d["fields"][0], "name": name}]
    return d


@pytest.mark.parametrize("name", ["filename", "file_row_number"])
def test_a_column_that_no_file_has_makes_the_view_fail_and_is_never_read_from_a_duckdb_virtual_column(work, name):
    root = lake(work)
    for finding in (findings(root)[1], findings(root)[2], findings(root)[3]):  # a file, a Hive layout, a Delta table
        script = export_sql([forged_column(finding, name)])
        with pytest.raises(duckdb.Error):
            run_script(script)


def test_a_column_that_only_some_files_have_is_null_in_the_others_even_when_it_is_named_like_a_virtual_column(work):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1], file_row_number=[77])
    put(root / "g/b.parquet", id=[2])
    con = run_script(export_sql([check(root, "g/", "g", as_format="parquet-group")]))
    assert rows(con, "g") == [{"id": 1, "file_row_number": 77}, {"id": 2, "file_row_number": None}]


def test_a_local_database_file_needs_root_and_the_whole_connection_must_match(work, capsys):
    root = work / "lake"
    put(root / "one.parquet", id=[1])
    inv = asyncio.run(scan(str(root), connection_ref="alpha"))
    found = asyncio.run(inspect(str(root), inv, path="one.parquet", name="one", connection_ref="alpha"))
    path = files_of([found], work)[0]
    out = work / "out/x.duckdb"
    for extra in ((), ("--root", root), ("--root", root, "--connection-ref", "beta")):
        code, stdout, err = cli(capsys, "export", "duckdb", path, "--out", out, *extra)
        assert (code, stdout) == (2, "") and err.startswith("error:") and "alpha" not in err and "beta" not in err
        assert os.listdir(work / "out") == []
    assert cli(capsys, "export", "duckdb", path, "--out", out, "--root", root, "--connection-ref", "alpha")[0] == 0


def test_a_reference_that_differs_refuses_for_s3_too(work, capsys, monkeypatch, s3_finding):
    module = fake(monkeypatch)
    ref = work / "ref.yaml"
    ref.write_text(dump_yaml(s3_group(connection={"store": "s3", "ref": "alpha", "endpoint": ENDPOINT})))
    for path, extra, code in ((s3_finding, ("--connection-ref", "alpha"), 2), (ref, (), 2), (ref, ("--connection-ref", "beta"), 2), (ref, ("--connection-ref", "alpha"), 0)):
        assert cli(capsys, "export", "duckdb", path, "--out", work / "out/s3.duckdb", *S3_ARGS, *extra)[0] == code
        (work / "out/s3.duckdb").unlink(missing_ok=True)
    assert module.path is not None


@pytest.mark.parametrize("what", ["directory", "file"])
def test_a_path_component_that_became_a_symbolic_link_after_the_check_refuses_before_anything_is_read(work, capsys, what):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1])
    put(root / "g/b.parquet", id=[2])
    path = files_of([check(root, "g/", "g", as_format="parquet-group")], work)[0]
    if what == "directory":
        (root / "g").rename(root / "real")
        (root / "g").symlink_to(root / "real")
    else:
        (root / "g/b.parquet").rename(root / "b.real")
        (root / "g/b.parquet").symlink_to(root / "b.real")
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.duckdb", "--root", root)
    assert (code, out) == (2, "") and "symbolic link" in err and os.listdir(work / "out") == []


def test_a_target_in_the_root_under_another_letter_case_is_refused_where_the_file_system_ignores_case(work, capsys):
    root = work / "lake"
    put(root / "g/a.parquet", id=[1])
    put(root / "g/b.parquet", id=[2])
    if not (work / "LAKE").exists():
        pytest.skip("a case-sensitive file system: no second spelling of the root")
    path = files_of([check(root, "g/", "g", as_format="parquet-group")], work)[0]
    for name in ("x.sql", "x.duckdb"):
        code, _, err = cli(capsys, "export", "duckdb", path, "--out", work / "LAKE" / name, *(("--root", root) if name.endswith("duckdb") else ()))
        assert code == 2 and "outside" in err and not (root / name).exists()


def test_a_write_ahead_log_beside_the_target_refuses_and_nothing_is_replayed(work, capsys):
    root = work / "lake"
    put(root / "one.parquet", id=[1])
    path = files_of([check(root, "one.parquet", "one")], work)[0]
    (work / "out/x.duckdb.wal").write_bytes(b"not mine")
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.duckdb", "--root", root)
    assert (code, out) == (2, "") and "write-ahead" in err
    assert sorted(os.listdir(work / "out")) == ["x.duckdb.wal"] and (work / "out/x.duckdb.wal").read_bytes() == b"not mine"


@pytest.mark.parametrize("suffix", [".sql", ".duckdb"])
def test_a_target_that_appears_at_the_last_moment_is_never_overwritten_and_nothing_is_left(work, capsys, monkeypatch, suffix):
    root = work / "lake"
    put(root / "one.parquet", id=[1])
    path = files_of([check(root, "one.parquet", "one")], work)[0]
    out = work / "out" / f"x{suffix}"
    real_link = os.link

    def raced(src, dst, **kwargs):
        Path(dst).write_bytes(b"mine")  # somebody else made it in the meantime
        return real_link(src, dst, **kwargs)

    monkeypatch.setattr(os, "link", raced)
    code, _, err = cli(capsys, "export", "duckdb", path, "--out", out, *(("--root", root) if suffix == ".duckdb" else ()))
    assert code == 2 and out.read_bytes() == b"mine" and os.listdir(work / "out") == [out.name]


def test_a_script_is_written_complete_or_not_at_all(work, capsys, monkeypatch):
    root = work / "lake"
    put(root / "one.parquet", id=[1])
    path = files_of([check(root, "one.parquet", "one")], work)[0]
    real_fsync = os.fsync
    seen = []

    def failing(fd):
        seen.append(fd)
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", failing)  # the data was written to the temporary file, but the end of the job failed
    code, _, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.sql")
    monkeypatch.setattr(os, "fsync", real_fsync)
    assert code == 1 and seen and os.listdir(work / "out") == []
    assert cli(capsys, "export", "duckdb", path, "--out", work / "out/x.sql")[0] == 0 and os.listdir(work / "out") == ["x.sql"]


def test_a_fast_statement_that_took_longer_than_the_call_timeout_is_a_failure_and_so_is_a_spent_deadline(work, capsys, monkeypatch, s3_finding):
    module = fake(monkeypatch, delay=0.3)  # a statement that cannot be interrupted
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS, "--call-timeout", "0.1")
    assert (code, out) == (1, "") and "call timeout" in err and os.listdir(work / "out") == []
    module = fake(monkeypatch, delay=0.2)  # every statement is within its call timeout, the whole is not within the deadline
    code, out, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS, "--deadline", "0.5")
    assert (code, out) == (1, "") and "deadline" in err and os.listdir(work / "out") == [] and module.path is not None


def test_the_resolution_of_the_credentials_runs_under_the_deadline_and_the_call_timeout(work, capsys, monkeypatch):
    module = fake(monkeypatch)
    spec = plan_root("s3://bucket/lake/", endpoint_url=ENDPOINT, allow_http=True, connection_ref=None, access_key_id=KEY, secret_access_key=SECRET)
    spec.credentials = lambda: (time.sleep(1.0), {"access_key_id": KEY, "secret_access_key": SECRET, "token": None})[1]
    started = time.monotonic()
    with pytest.raises(duckdb_export.CatalogError, match="credentials") as stop:
        duckdb_export.write_duckdb([s3_group()], str(work / "out/s3.duckdb"), spec=spec, call_timeout_s=0.2)
    assert time.monotonic() - started < 0.9 and KEY not in str(stop.value) and SECRET not in str(stop.value)
    assert module.path is None and os.listdir(work / "out") == []  # DuckDB was never opened


@pytest.mark.parametrize("option", ["--deadline", "--call-timeout", "--root", "--region", "--connection-ref"])
def test_an_option_that_is_zero_or_empty_is_still_given_and_belongs_to_a_database_file(work, capsys, option):
    path = work / "f.yaml"
    path.write_text(dump_yaml(doc()))
    value = "0" if option in ("--deadline", "--call-timeout") else "x"
    code, out, err = cli(capsys, "export", "duckdb", path, "--out", work / "out/x.sql", option, value)
    assert (code, out) == (2, "") and err.startswith("error:") and os.listdir(work / "out") == []
    code, out, err = cli(capsys, "export", "ossie", path, "--model", "m", option, value)
    assert (code, out) == (2, "") and err.startswith("error:")


# --- last pass ---------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("suffix", [".sql", ".duckdb"])
def test_a_target_reached_through_a_link_into_the_root_by_another_spelling_is_refused(work, capsys, suffix):
    root = work / "lake"
    put(root / "inner/g/a.parquet", id=[1])
    put(root / "inner/g/b.parquet", id=[2])
    if not (work / "LAKE").exists():
        pytest.skip("a case-sensitive file system: no second spelling of the root")
    (work / "alias").symlink_to(work / "LAKE/inner", target_is_directory=True)  # an alias whose way into the root is spelled differently
    path = files_of([check(root, "inner/g/", "g", as_format="parquet-group")], work)[0]
    code, _, err = cli(capsys, "export", "duckdb", path, "--out", work / "alias" / f"x{suffix}", *(("--root", root) if suffix == ".duckdb" else ()))
    assert code == 2 and "outside" in err and not (root / "inner" / f"x{suffix}").exists()


@pytest.mark.parametrize("suffix", [".sql", ".duckdb"])
def test_a_root_written_in_another_unicode_normal_form_is_the_same_root(work, capsys, suffix):
    nfc, nfd = "Caf\u00e9", "Cafe\u0301"
    root = work / nfc
    put(root / "g/a.parquet", id=[1])
    put(root / "g/b.parquet", id=[2])
    if not (work / nfd).exists():
        pytest.skip("this file system keeps NFC and NFD names apart: they are two directories")
    path = files_of([check(root, "g/", "g", as_format="parquet-group")], work)[0]
    code, _, err = cli(capsys, "export", "duckdb", path, "--out", work / nfd / f"x{suffix}", *(("--root", root) if suffix == ".duckdb" else ()))
    assert code == 2 and "outside" in err and not (root / f"x{suffix}").exists()


def test_credentials_are_not_even_asked_for_when_no_time_is_left(work, monkeypatch):
    module = fake(monkeypatch)
    spec = plan_root("s3://bucket/lake/", endpoint_url=ENDPOINT, allow_http=True, connection_ref=None, access_key_id=KEY, secret_access_key=SECRET)
    asked = []
    spec.credentials = lambda: asked.append(1) or {"access_key_id": KEY, "secret_access_key": SECRET, "token": None}
    with pytest.raises(duckdb_export.CatalogError, match="deadline"):
        duckdb_export.write_duckdb([s3_group()], str(work / "out/s3.duckdb"), spec=spec, deadline_s=1e-9)
    time.sleep(0.1)  # a thread that had been started would have run by now
    assert asked == [] and module.path is None and os.listdir(work / "out") == []


@pytest.mark.parametrize(
    "env, option, expected",
    [({}, (), "us-east-1"), ({"AWS_DEFAULT_REGION": "eu-north-1"}, (), "eu-north-1"), ({"AWS_REGION": "eu-west-3", "AWS_DEFAULT_REGION": "eu-north-1"}, (), "eu-west-3"), ({"AWS_REGION": "eu-west-3"}, ("--region", "ap-south-1"), "ap-south-1")],
)
def test_the_secret_always_names_a_region_as_the_inspection_would_resolve_it(work, capsys, monkeypatch, s3_finding, env, option, expected):
    """Measured with DuckDB 2.0.1 httpfs: a secret without REGION signs with an empty region, which AWS refuses."""
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    module = fake(monkeypatch)
    code, _, err = cli(capsys, "export", "duckdb", s3_finding, "--out", work / "out/s3.duckdb", *S3_ARGS, *option)
    assert code == 0, err
    (secret,) = [params for sql, params in module.statements if "SECRET" in sql.upper()]
    assert expected in secret
