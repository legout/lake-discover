"""M13: DuckLake tables (T1, T4–T6): the newest snapshot's tables, schema and live files from a local read-only catalog.

Fixtures come from tests/ducklake.py, which writes a DuckLake catalog with the specification's own SQL through
plain DuckDB, never through an extension. The product never imports that module: it opens the catalog with the
optional ducklake extra only, in one transaction, with extensions, external access and writes disabled. The
independent oracles are the specification's own file query (run by plain SQL) and the Parquet files read by
PyArrow. Synthetic local data only; the one network-marked test runs under the proven sandbox to show that
nothing is downloaded.
"""

import asyncio
import json
import os
import stat
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any
from unittest import mock

import duckdb
import ducklake
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

import lake_discover
from lake_discover import _ducklake, find, inspect
from lake_discover.inspection import validate_finding

pytest.importorskip("duckdb", reason="the independent DuckLake catalog writer and reader (dev group) is not installed")

CATALOG = "lake.ducklake"
DATA = "lake.ducklake.files/"
DUCK: dict[str, Any] = {"as_format": "ducklake"}
LAB = {"access_key_id": "labkey", "secret_access_key": "labsecret"}  # dummy keys: the S3 root is refused before any request
ESCAPE = "\x1b]0;pwned\x07\x1b[31m"  # an OSC terminal title and an ANSI colour: never a terminal's or a document's business


@pytest.fixture(autouse=True)
def empty_home(monkeypatch, tmp_path):
    """DuckDB finds no ~/.duckdb of the user (no extension directory, no stored secrets) and no DUCKDB_* variable steers it."""
    for name in list(os.environ):
        if name.startswith("DUCKDB_"):
            monkeypatch.delenv(name, raising=False)
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    return home
AMOUNT = [{"name": "amount", "physical": "int64", "logical": None, "nullable": True, "datatype": "Integer"}]


def two_schemas(root: Path, **options: Any) -> tuple[ducklake.Lake, dict[str, Any]]:
    """The T4 example: table ``orders`` in schemas ``main`` and ``archive``. In ``main``, file A (10) is expired
    at snapshot 3 while B (20) is added; an unregistered orphan (7) lies beside them. ``archive`` holds C (5)."""
    lake = ducklake.Lake(root, **options)
    lake.commit('created_schema:"archive"')
    archive = lake.schema("archive", "archive/")
    main, other = lake.table(0, "orders"), lake.table(archive, "orders", schema_path="archive/")
    lake.commit("inserted_into_table:2,inserted_into_table:3")
    a, c = main.insert([10]), other.insert([5])
    lake.commit("deleted_from_table:2,inserted_into_table:2")
    main.end(a)
    b = main.insert([20])
    pq.write_table(pa.table({"amount": pa.array([7], pa.int64())}), lake.data_dir / "main/orders/ducklake-orphan.parquet")
    lake.close()
    return lake, {"a": a, "b": b, "c": c, "main": main.id, "other": other.id}


def edit(lake: ducklake.Lake, sql: str, params: list[Any] | None = None) -> None:
    """A hand-made change to the catalog, by plain SQL: a control for what the reader must refuse."""
    con = duckdb.connect(str(lake.path))
    con.execute(sql, params or [])
    con.close()


def search(root: Path, catalog: str = CATALOG, **options: Any) -> dict[str, Any]:
    return asyncio.run(find(str(root), format="ducklake", catalog=str(root / catalog), **options))


def table(root: Path, schema: str = "main", table: str = "orders", name: str = "orders", catalog: str = CATALOG, **options: Any) -> dict[str, Any]:
    return asyncio.run(inspect(str(root), None, name=name, schema=schema, table=table, catalog=str(root / catalog), **DUCK, **options))


def binding(schema: str, table_id: int, path: str, snapshot: int = 3) -> dict[str, Any]:
    return {"format": "ducklake", "path": path, "schema": schema, "table": "orders", "table_id": table_id, "snapshot_id": snapshot}


def verified(finding: dict[str, Any], files: list[str], expected: dict[str, Any] | None = None) -> None:
    assert finding["version"] == 2 and finding["kind"] == "ducklake" and finding["status"] == "verified" and finding["reason"] is None, finding
    assert finding["binding"] == expected and finding["files"] == files and finding["partition_keys"] == [] and finding["fields"] == AMOUNT, finding
    validate_finding(finding)


def halted(finding: dict[str, Any], status: str, reason: str) -> None:
    assert finding["status"] == status and reason in finding["reason"], finding
    assert finding["binding"] is None and finding["files"] == finding["fields"] == finding["partition_keys"] == []
    validate_finding(finding)


def blocked(finding: dict[str, Any], reason: str) -> None:
    halted(finding, "blocked", reason)


def incomplete(finding: dict[str, Any], reason: str) -> None:
    halted(finding, "incomplete", reason)


def test_two_schemas_and_an_expired_file_bind_only_the_current_set(tmp_path):
    lake, ids = two_schemas(tmp_path)
    root, state, sidecars = lake.root, lake.state(), lake.sidecars()
    found = search(root, name="orders")
    assert found | {"used": {}} == {
        "version": 1, "type": "search", "root": str(root), "catalog": str(lake.path), "snapshot_id": 3, "status": "complete", "reason": None,
        "unvisited": [], "used": {},
        "matches": [
            {"path": f"{DATA}main/orders/", "kind": "ducklake", "status": "candidate", "schema": "main", "table": "orders", "evidence": ["catalog format version 1.0, snapshot 3"]},
            {"path": f"{DATA}archive/orders/", "kind": "ducklake", "status": "candidate", "schema": "archive", "table": "orders", "evidence": ["catalog format version 1.0, snapshot 3"]},
        ],
    }
    assert found["used"]["calls"] == 4 and found["used"]["elapsed_s"] >= 0  # observed, copied, read, observed again: the root itself is never listed
    assert search(root, name="arc*")["matches"] == [] and len(search(root, name="or?ers")["matches"]) == 2 and len(search(root)["matches"]) == 2  # the glob is for the table name
    live = ducklake.live_files(lake.path, ids["main"], 3)  # the specification's own SELECT, run by plain SQL
    assert live == [lake.file_name(ids["b"])]  # A (ended at 3) is not part of snapshot 3, B is
    finding = table(root, "main")
    verified(finding, [f"{DATA}main/orders/{live[0]}"], binding("main", ids["main"], f"{DATA}main/orders/"))
    assert ducklake.amounts(finding["files"], root) == 20  # the current value, as the independent reader reads it
    loose = [f"{DATA}main/orders/{p.name}" for p in (lake.data_dir / "main/orders").glob("*.parquet")]
    assert ducklake.amounts(loose, root) == 37  # A (10), B (20) and the orphan (7) lie side by side: a loose sum would be wrong
    other = table(root, "archive", name="archive_orders")
    verified(other, [f"{DATA}archive/orders/{lake.file_name(ids['c'])}"], binding("archive", ids["other"], f"{DATA}archive/orders/"))
    assert ducklake.amounts(other["files"], root) == 5
    assert finding["used"]["calls"] == 4 and finding["used"]["range_bytes"] == finding["used"]["metadata_bytes"] == lake.path.stat().st_size  # the copy charged the admitted bytes once
    assert finding["budget"]["max_metadata_bytes"] == 64 * 1024 * 1024  # the metadata budget is part of a v2 finding
    assert lake_discover.export_ossie([finding, other], model="m")["datasets"] == [
        {"name": "orders", "source": "orders", "fields": [{"name": "amount", "expression": {"sql": '"amount"'}, "datatype": "Integer"}]},
        {"name": "archive_orders", "source": "archive_orders", "fields": [{"name": "amount", "expression": {"sql": '"amount"'}, "datatype": "Integer"}]},
    ]
    # the catalog, its sidecars and every file below the root are unchanged, byte for byte and by mtime
    assert lake.state() == state and lake.sidecars() == sidecars
    assert {p.name for p in root.iterdir()} == {CATALOG, DATA.rstrip("/")}  # no write-ahead log, no temporary directory


def test_the_catalog_is_opened_read_only_without_extensions_or_sql_of_its_own(tmp_path, monkeypatch):
    lake, _ids = two_schemas(tmp_path)
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))  # no ~/.duckdb of the user is read or written
    real_connect, statements, connections = duckdb.connect, [], []

    class Spy:
        def __init__(self, con):
            self.con = con

        def __getattr__(self, name):
            return getattr(self.con, name)

        def execute(self, sql, *args):
            statements.append(sql)
            return self.con.execute(sql, *args)

    def connect(path, **kwargs):
        con = real_connect(path, **kwargs)
        assert con.execute("SELECT current_setting('enable_external_access'), current_setting('autoinstall_known_extensions'), current_setting('autoload_known_extensions')").fetchall() == [(False, False, False)]
        for refused in ("INSTALL ducklake", "LOAD ducklake", "ATTACH 'other.duckdb' AS other", "CREATE TABLE x(a INT)", "SELECT * FROM read_parquet('x.parquet')"):
            with pytest.raises(duckdb.Error):
                con.execute(refused)  # the connection the product opened reaches nothing but the catalog's own tables: no other file, no extension, no write
        spy = Spy(con)
        connections.append(spy)
        return spy

    monkeypatch.setattr(duckdb, "connect", connect)
    assert table(lake.root)["status"] == "verified"
    assert len(connections) == 1 and statements[0] == "BEGIN TRANSACTION" and statements[-1] == "ROLLBACK"  # one connection, one consistent view, closed
    assert all(sql.lstrip().upper().startswith("SELECT") for sql in statements[1:-1])  # only fixed SELECT statements: no SQL from the catalog, no view
    assert sum("table_id = ?" in sql for sql in statements) == 4 and all("orders" not in sql for sql in statements)  # the caller's names are bound, never interpolated
    assert not (home / ".duckdb").exists()


def test_paths_inlined_data_deletes_and_unknown_features_block(tmp_path):
    lake, ids = two_schemas(tmp_path)
    root, saved = lake.root, lake.path.read_bytes()
    b, c = lake.file_name(ids["b"]), lake.file_name(ids["c"])
    outside = str(tmp_path.parent / "elsewhere") + "/"  # a directory above the root: nothing of this lake lives there
    cases: list[tuple[str, list[Any], str]] = [
        ("UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'", [outside], "table data path outside the data root (resolved from an absolute path)"),
        ("UPDATE ducklake_metadata SET value = '../lake2/' WHERE key = 'data_path'", [], "table data path rejected (empty, current or parent directory segment)"),
        ("UPDATE ducklake_metadata SET value = 's3://bucket/lake/' WHERE key = 'data_path'", [], "table data path rejected (scheme or drive)"),
        ("UPDATE ducklake_metadata SET value = 'lake.ducklake.files/%2F/' WHERE key = 'data_path'", [], "table data path rejected (percent-encoded)"),
        ("DELETE FROM ducklake_metadata WHERE key = 'data_path'", [], "the catalog stores no data path"),
        ("UPDATE ducklake_data_file SET path = ?, path_is_relative = false WHERE data_file_id = ?", [outside.rstrip("/") + "/" + b, ids["b"]], "data file outside the data root (resolved from an absolute path)"),
        ("UPDATE ducklake_data_file SET path = '../../x.parquet' WHERE data_file_id = ?", [ids["b"]], "data file rejected (empty, current or parent directory segment)"),
        ("UPDATE ducklake_data_file SET path = ?, path_is_relative = false WHERE data_file_id = ?", [str(root / DATA / "archive/orders" / c), ids["b"]], "a data file lies outside the table's data path"),
        ("INSERT INTO ducklake_inlined_data_tables VALUES (?, 'ducklake_inlined_data_2_0', 0)", [ids["main"]], "unsupported feature: inlined data is not supported"),
        ("CREATE TABLE ducklake_inlined_data_2_0(row_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, amount BIGINT)", [], "unsupported feature: inlined data is not supported"),
        ("CREATE TABLE ducklake_inlined_delete_2(file_id BIGINT, row_id BIGINT, begin_snapshot BIGINT)", [], "unsupported feature: inlined data is not supported"),
        ("CREATE TABLE ducklake_inlined_branch_data(row_id BIGINT, amount BIGINT)", [], "an inlined data table of an unknown name ('ducklake_inlined_branch_data')"),
        ("INSERT INTO ducklake_delete_file VALUES (100, ?, 3, NULL, ?, 'ducklake-x-delete.parquet', true, 'parquet', 1, 100, 0, NULL, NULL)", [ids["main"], ids["b"]], "unsupported feature: delete files are not supported"),
        ("INSERT INTO ducklake_delete_file VALUES (101, ?, 2, NULL, ?, 'ducklake-x-delete.parquet', true, 'puffin', 1, 100, 0, NULL, 3)", [ids["main"], ids["b"]], "unsupported feature: delete files are not supported"),
        ("INSERT INTO ducklake_column (column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type, nulls_allowed, parent_column) VALUES (3, 3, NULL, ?, 1, 'element', 'int32', true, 2)", [ids["main"]], "the table has nested columns"),
        ("INSERT INTO ducklake_column (column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type, nulls_allowed, parent_column) VALUES (2, 3, NULL, ?, 2, 'payload', 'variant', true, NULL)", [ids["main"]], "column 'payload' has type 'variant', which has no Ossie datatype"),
        ("INSERT INTO ducklake_column (column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type, nulls_allowed, parent_column) VALUES (2, 3, NULL, ?, 2, 'when', 'timestamp_ns', true, NULL)", [ids["main"]], "column 'when' has type 'timestamp_ns', which has no Ossie datatype"),
        ("UPDATE ducklake_data_file SET partition_id = 1 WHERE data_file_id = ?", [ids["b"]], "partitioned data files"),
        ("UPDATE ducklake_data_file SET encryption_key = 'k' WHERE data_file_id = ?", [ids["b"]], "encrypted data files"),
        ("UPDATE ducklake_data_file SET mapping_id = 1 WHERE data_file_id = ?", [ids["b"]], "column name mappings"),
        ("UPDATE ducklake_data_file SET partial_max = 3 WHERE data_file_id = ?", [ids["b"]], "partial data files"),
        ("UPDATE ducklake_data_file SET file_format = 'avro' WHERE data_file_id = ?", [ids["b"]], "unsupported data format 'avro'"),
        ("UPDATE ducklake_data_file SET end_snapshot = 3", [], "the table has no active file"),
        ("INSERT INTO ducklake_data_file (data_file_id, table_id, begin_snapshot, end_snapshot, path, path_is_relative, file_format) VALUES (500, ?, 3, NULL, ?, true, 'parquet')", [ids["main"], b], f"table conflict: {DATA}main/orders/{b} is live twice"),
        ("UPDATE ducklake_table SET end_snapshot = 3 WHERE table_id = ?", [ids["main"]], "no table 'orders' in schema 'main' at snapshot 3"),
        ("UPDATE ducklake_metadata SET value = '0.4' WHERE key = 'version'", [], "unsupported DuckLake format version '0.4'"),
        ("UPDATE ducklake_metadata SET value = '2.0-dev1' WHERE key = 'version'", [], "unsupported DuckLake format version '2.0-dev1'"),
        ("UPDATE ducklake_metadata SET value = 'true' WHERE key = 'encrypted'", [], "the catalog encrypts its data files"),
        ("DROP TABLE ducklake_delete_file", [], "not a DuckLake catalog: ducklake_delete_file is missing in schema main"),
        ("DROP TABLE ducklake_inlined_data_tables", [], "not a DuckLake catalog: ducklake_inlined_data_tables is missing in schema main"),
        ("DROP TABLE ducklake_delete_file; CREATE VIEW ducklake_delete_file AS SELECT 1 AS delete_file_id, 1 AS begin_snapshot, NULL AS end_snapshot", [], "not a DuckLake catalog: ducklake_delete_file is a view, not a table"),  # SQL stored in the catalog is never run
        ("ALTER TABLE ducklake_delete_file DROP COLUMN end_snapshot", [], "ducklake_delete_file has no column end_snapshot"),
        ("ALTER TABLE ducklake_data_file DROP COLUMN partial_max", [], "ducklake_data_file has no column partial_max"),
    ]
    for sql, params, reason in cases:
        edit(lake, sql, params)
        blocked(table(root), reason)
        lake.path.write_bytes(saved)  # restored before the next control
    # a delete file or inlined table that the snapshot has ended, or that belongs to another table, binds nothing wrong
    edit(lake, "INSERT INTO ducklake_delete_file VALUES (100, ?, 2, 3, ?, 'ducklake-x-delete.parquet', true, 'parquet', 1, 100, 0, NULL, NULL)", [ids["main"], ids["b"]])
    edit(lake, "CREATE TABLE ducklake_inlined_data_3_0(row_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, amount BIGINT)")
    edit(lake, "CREATE TABLE ducklake_inlined_delete_3(file_id BIGINT, row_id BIGINT, begin_snapshot BIGINT)")
    verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
    # the same control as a search: a table outside the root is a blocked match; the search itself is complete
    edit(lake, "UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'", [outside])
    found = search(root)
    assert found["status"] == "complete" and found["snapshot_id"] == 3
    assert [(m["path"], m["status"], m["schema"], m["table"]) for m in found["matches"]] == [(".", "blocked", "main", "orders"), (".", "blocked", "archive", "orders")]
    assert all(m["evidence"] == ["table data path outside the data root (resolved from an absolute path)"] for m in found["matches"])


def test_relative_and_absolute_data_paths_resolve_below_the_root(tmp_path):
    for i, data_path in enumerate((DATA, str(tmp_path / "lake1") + "/" + DATA, "./" + DATA)):  # the forms the extension stores
        lake, ids = two_schemas(tmp_path / f"lake{i}", data_path=data_path)
        b = lake.file_name(ids["b"])
        verified(table(lake.root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
        assert [m["path"] for m in search(lake.root)["matches"]] == [f"{DATA}main/orders/", f"{DATA}archive/orders/"]
    # a catalog migrated from 0.1 stores empty relative paths: the table's data path is the root itself
    lake = ducklake.Lake(tmp_path / "flat", data_path="./")
    flat = lake.table(lake.schema("flat", ""), "orders", path="", schema_path="")
    lake.commit("inserted_into_table:2")
    file_id = flat.insert([1, 2])
    lake.close()
    verified(table(lake.root, schema="flat"), [lake.file_name(file_id)], binding("flat", 2, ".", 1))


def test_the_catalog_size_is_admitted_before_it_is_opened_and_calls_are_counted(tmp_path, monkeypatch):
    lake, _ids = two_schemas(tmp_path)
    real_connect, connects = duckdb.connect, []
    monkeypatch.setattr(duckdb, "connect", lambda *args, **kwargs: (connects.append(1), real_connect(*args, **kwargs))[1])
    size = lake.path.stat().st_size
    assert table(lake.root, max_metadata_bytes=size)["status"] == "verified" and len(connects) == 1
    finding = table(lake.root, max_metadata_bytes=size - 1)
    incomplete(finding, f"metadata budget {size - 1} exhausted before the catalog was read: {size} bytes")
    assert len(connects) == 1 and finding["used"]["calls"] == 1 and finding["used"]["range_bytes"] == finding["used"]["metadata_bytes"] == 0
    for calls, reason in ((1, "budget exhausted before the catalog could be copied: call budget 1 exhausted"), (2, "budget exhausted before the catalog could be read: call budget 2 exhausted"), (3, "budget exhausted before the catalog could be observed again: call budget 3 exhausted")):
        finding = table(lake.root, max_calls=calls)
        incomplete(finding, reason)
        assert finding["used"]["calls"] == calls
    assert len(connects) == 2  # only the admitted read opened the catalog
    found = search(lake.root, max_metadata_bytes=size - 1)
    assert found["status"] == "incomplete" and found["matches"] == [] and "exhausted before the catalog was read" in found["reason"]
    assert len(connects) == 2


def test_a_catalog_that_changes_while_it_is_read_is_incomplete(tmp_path, monkeypatch):
    lake, ids = two_schemas(tmp_path)
    root, b = lake.root, lake.file_name(ids["b"])
    real_read, saved, snapshots = _ducklake.read, lake.path.read_bytes(), iter(range(4, 100))

    def writer_while_the_copy_is_read(path, want, live):  # a writer commits to the live catalog while the private copy is read
        con = duckdb.connect(str(lake.path))
        con.execute("INSERT INTO ducklake_snapshot VALUES (?, now(), 1, 4, 3)", [next(snapshots)])
        con.close()
        return real_read(path, want, live)

    monkeypatch.setattr(_ducklake, "read", writer_while_the_copy_is_read)
    incomplete(table(root), "the catalog changed during the inspection: its size, modification time or sidecars differ from before the read")
    changed = search(root)
    assert changed["status"] == "incomplete" and "changed during the inspection" in changed["reason"] and changed["snapshot_id"] is None
    monkeypatch.undo()
    lake.path.write_bytes(saved)
    # a later commit between two inspections is a new state: the next read binds snapshot 4, and nothing of the earlier one moved
    earlier = table(root)
    verified(earlier, [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
    con = duckdb.connect(str(lake.path))
    con.execute("INSERT INTO ducklake_snapshot VALUES (4, now(), 1, 4, 3)")
    con.close()
    later = table(root)
    assert later["status"] == "verified" and later["binding"] == binding("main", ids["main"], f"{DATA}main/orders/", 4)
    assert search(root)["snapshot_id"] == 4 and later["files"] == earlier["files"]
    validate_finding(earlier)  # the earlier finding stays the valid record of the state it bound: export is offline


def test_a_write_ahead_log_is_read_in_memory_and_left_alone(tmp_path):
    lake, ids = two_schemas(tmp_path)
    root, b = lake.root, lake.file_name(ids["b"])
    script = """
import duckdb, sys, time
con = duckdb.connect(sys.argv[1])
con.execute("INSERT INTO ducklake_snapshot VALUES (4, now(), 1, 4, 3)")
print("ready", flush=True)
time.sleep(60)
"""
    writer = subprocess.Popen([sys.executable, "-c", script, str(lake.path)], stdout=subprocess.PIPE, text=True)
    try:
        assert writer.stdout is not None and writer.stdout.readline().strip() == "ready"
        incomplete(table(root), "the catalog is in use by another process: close its writer first")  # the writer's lock: nothing is read
    finally:
        writer.kill()
        writer.wait()
    wal = root / f"{CATALOG}.wal"
    assert wal.exists()  # the crashed writer left its log: the committed snapshot 4 lives only there
    before = lake.sidecars()
    verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/", 4))
    assert lake.sidecars() == before  # replayed in memory only: neither written into the catalog nor removed
    size = lake.path.stat().st_size + wal.stat().st_size
    incomplete(table(root, max_metadata_bytes=size - 1), f"metadata budget {size - 1} exhausted before the catalog was read: {size} bytes")


def test_foreign_missing_and_misplaced_catalogs(tmp_path, monkeypatch):
    lake, _ids = two_schemas(tmp_path)
    (tmp_path / "text.ducklake").write_bytes(b"not a database")
    blocked(table(lake.root, catalog="text.ducklake"), "format conflict: the catalog is not a DuckDB database file")
    incomplete(table(lake.root, catalog="missing.ducklake"), "the catalog cannot be observed (not-found): not found")
    blocked(table(lake.root, catalog=DATA.rstrip("/")), "format conflict: the catalog is not a regular file")
    plain = tmp_path / "plain.duckdb"
    con = duckdb.connect(str(plain))
    con.execute("CREATE TABLE t(a INT)")
    con.close()
    blocked(table(lake.root, catalog="plain.duckdb"), "not a DuckLake catalog: ducklake_metadata is missing in schema main")
    (tmp_path / "link.ducklake").symlink_to(lake.path)
    with pytest.raises(ValueError, match="symbolic link"):
        table(lake.root, catalog="link.ducklake")
    for options in ({"catalog": ""}, {"schema": "main", "table": "orders-x"}, {"schema": "ma in", "table": "orders"}, {"schema": None, "table": "orders"}):
        with pytest.raises(ValueError):
            asyncio.run(inspect(str(lake.root), None, name="x", **({"catalog": str(lake.path)} | options), **DUCK))  # type: ignore[arg-type]
    blocked(table(lake.root, "nowhere"), "no table 'orders' in schema 'nowhere' at snapshot 3")
    blocked(table(lake.root, table="nope"), "no table 'nope' in schema 'main' at snapshot 3")
    monkeypatch.delenv("AWS_ENDPOINT_URL")
    with pytest.raises(ValueError, match="local root"):  # an S3 root is refused before the catalog is touched
        asyncio.run(inspect("s3://bucket", None, name="x", catalog=str(lake.path), schema="main", table="orders", **LAB, **DUCK))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="local root"):
        asyncio.run(find("s3://bucket", format="ducklake", catalog=str(lake.path), **LAB))  # type: ignore[arg-type]


def test_a_timed_out_read_is_interrupted_and_incomplete(tmp_path, monkeypatch):
    lake, _ids = two_schemas(tmp_path)
    real_connect, spies = duckdb.connect, []

    class Slow:  # every statement waits first, as a catalog on a slow disk would
        def __init__(self, con):
            self.con, self.interrupts = con, 0

        def __getattr__(self, name):
            return getattr(self.con, name)

        def execute(self, sql, *args):
            time.sleep(0.2)
            return self.con.execute(sql, *args)

        def interrupt(self):
            self.interrupts += 1
            self.con.interrupt()

    def connect(path, **kwargs):
        spy = Slow(real_connect(path, **kwargs))
        spies.append(spy)
        return spy

    monkeypatch.setattr(duckdb, "connect", connect)
    incomplete(table(lake.root, call_timeout_s=0.05), "reading the catalog failed (error): timed out after 0.05s")
    incomplete(table(lake.root, deadline_s=0.05), "timed out after")
    assert len(spies) == 2 and spies[0].interrupts == 1 and spies[1].interrupts in (0, 1)  # the abandoned thread's query was interrupted, not left running
    assert search(lake.root, call_timeout_s=0.05)["status"] == "incomplete" and spies[2].interrupts == 1


def test_cli_matches_python_and_export_is_strict(tmp_path, capsys):
    lake, _ids = two_schemas(tmp_path)
    root, out = lake.root, tmp_path.parent / (tmp_path.name + "-out")  # outputs stay outside the root
    out.mkdir()
    argv = ["find", str(root), "--format", "ducklake", "--catalog", str(lake.path), "--name", "orders"]
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(argv)
    shown = capsys.readouterr().out
    assert exc.value.code == 0 and "lake.ducklake.files/main/orders/ " in shown and " main.orders\n" in shown and "2 match(es); catalog complete; 4 calls" in shown
    with pytest.raises(SystemExit) as exc:
        lake_discover.main([*argv, "--output", "json"])
    doc = json.loads(capsys.readouterr().out)
    python = search(root, name="orders")
    assert exc.value.code == 0 and doc | {"used": {}} == python | {"used": {}}
    with pytest.raises(SystemExit) as exc:
        lake_discover.main([*argv, "--progress"])
    assert exc.value.code == 0 and "DuckLake catalog: snapshot 3, 2 table(s)" in capsys.readouterr().err
    inspect_argv = ["inspect", str(root), "--as", "ducklake", "--catalog", str(lake.path), "--schema", "main", "--table", "orders", "--name", "orders"]
    with pytest.raises(SystemExit) as exc:
        lake_discover.main([*inspect_argv, "--format", "json"])
    doc = json.loads(capsys.readouterr().out)
    python = table(root)
    assert exc.value.code == 0 and doc | {"generated": "", "used": {}} == python | {"generated": "", "used": {}} and doc["files"] == python["files"]
    validate_finding(doc)
    with pytest.raises(SystemExit) as exc:
        lake_discover.main([*inspect_argv, "--progress", "--out", str(out / "finding.yaml")])
    assert exc.value.code == 0 and "DuckLake catalog: snapshot 3, 1 table(s)" in capsys.readouterr().err
    finding_file = out / "f.json"
    finding_file.write_text(json.dumps(doc))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m"])
    assert exc.value.code == 0 and "source: orders" in capsys.readouterr().out
    for patch in (
        {"binding": {"format": "delta", "path": doc["path"]}}, {"binding": doc["binding"] | {"path": "other/"}}, {"binding": doc["binding"] | {"schema": "ma in"}},
        {"binding": doc["binding"] | {"table_id": "2"}}, {"binding": doc["binding"] | {"snapshot_id": -1}}, {"binding": doc["binding"] | {"table_id": 2, "extra": 1}},
        {"files": ["outside.parquet"]}, {"files": [f"{DATA}archive/orders/x.parquet"]}, {"files": python["files"] + [f"{DATA}main/orders/../x.parquet"]},
        {"partition_keys": ["amount"]},
        {"fields": [{"name": "amount", "physical": "variant", "logical": None, "nullable": True, "datatype": "String"}]},
        {"fields": [{"name": "amount", "physical": "int64", "logical": None, "nullable": True, "datatype": "String"}]},
        {"fields": [{"name": "amount", "physical": "INT64", "logical": None, "nullable": True, "datatype": "Integer"}]},
        {"used": python["used"] | {"metadata_bytes": python["budget"]["max_metadata_bytes"] + 1}},
    ):
        with pytest.raises(ValueError):
            validate_finding(python | patch)  # type: ignore[typeddict-item]
    finding_file.write_text(json.dumps(python | {"binding": python["binding"] | {"snapshot_id": "3"}}))
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["export", "ossie", str(finding_file), "--model", "m"])
    assert exc.value.code == 2 and "usage" not in capsys.readouterr().err
    # every misused option is exit code 2 before the catalog is opened
    opens = []
    real_connect = duckdb.connect
    with mock.patch.object(duckdb, "connect", side_effect=lambda *a, **k: (opens.append(1), real_connect(*a, **k))[1]):
        for bad in (
            ["find", str(root), "--format", "ducklake"], ["find", str(root), "--catalog", str(lake.path)], ["find", str(root), "--format", "parquet", "--catalog", str(lake.path)],
            ["find", str(root), "--format", "ducklake", "--catalog", str(lake.path), "--inventory-out", str(out / "i.json")],
            ["find", str(root), "--format", "ducklake", "--catalog", str(lake.path), "--max-metadata-bytes", "0"], ["find", str(root), "--max-metadata-bytes", "5"],
            ["inspect", str(root), "--as", "ducklake", "--name", "x", "--catalog", str(lake.path), "--schema", "main"],
            ["inspect", str(root), "--as", "ducklake", "--name", "x", "--catalog", str(lake.path), "--table", "orders"],
            ["inspect", str(root), "--as", "ducklake", "--name", "x", "--catalog", str(lake.path), "--path", "."], ["inspect", str(root), str(lake.path), "--as", "ducklake", "--name", "x", "--catalog", str(lake.path)],
            ["inspect", str(root), "--name", "x", "--catalog", str(lake.path)], ["inspect", str(root), "--name", "x", "--schema", "main"], ["inspect", str(root), "--name", "x"],
            ["inspect", str(root), "--as", "delta", "--name", "x", "--path", "orders/", "--catalog", str(lake.path), "--schema", "main", "--table", "orders"],
        ):
            with pytest.raises(SystemExit) as exc:
                lake_discover.main(bad)
            assert exc.value.code == 2 and "error:" in capsys.readouterr().err, bad
        for kwargs in ({"catalog": str(lake.path)}, {"format": "ducklake"}, {"format": "ducklake", "catalog": str(lake.path), "max_metadata_bytes": 0}, {"max_metadata_bytes": 5}):
            with pytest.raises(ValueError):
                asyncio.run(find(str(root), **kwargs))  # type: ignore[arg-type]
        for options in (
                {"catalog": str(lake.path)}, {"schema": "main"}, {"path": "orders/"}, {"path": ".", "schema": "main", "table": "orders"},
            {"as_format": "delta", "catalog": str(lake.path)}, {"as_format": "iceberg", "catalog": str(lake.path), "metadata_path": "metadata/x.json"},
        ):
            with pytest.raises(ValueError):
                asyncio.run(inspect(str(root), None, name="x", **options))  # type: ignore[arg-type]
        assert opens == []  # nothing was opened by a refused invocation
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["inspect", str(root), "--as", "ducklake", "--catalog", str(tmp_path / "missing.ducklake"), "--schema", "main", "--table", "orders", "--name", "x", "--format", "json"])
    assert exc.value.code == 3 and json.loads(capsys.readouterr().out)["status"] == "incomplete"
    with pytest.raises(SystemExit) as exc:
        lake_discover.main(["find", str(root), "--format", "ducklake", "--catalog", str(tmp_path / "text.ducklake"), "--output", "json"])
    assert exc.value.code == 3 and json.loads(capsys.readouterr().out)["status"] == "incomplete"


@pytest.mark.network
def test_nothing_is_downloaded_under_the_sandbox(sandbox, monkeypatch):
    _servers, work = sandbox
    home = work / "home"
    monkeypatch.setenv("HOME", str(home))
    lake, ids = two_schemas(work / "lake")
    b = lake.file_name(ids["b"])
    # every outbound connection and every name lookup is denied here: a reader that needed an extension download would fail
    verified(table(lake.root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
    assert search(lake.root)["status"] == "complete" and not (home / ".duckdb").exists()


def test_the_independent_writer_stays_out_of_the_product():
    src = Path(lake_discover.__file__).parent
    users = [p for p in src.rglob("*.py") if "import duckdb" in p.read_text()]
    assert sorted(p.name for p in users) == ["_ducklake.py", "duckdb_export.py"]  # DuckDB is imported on demand, by the reader of the catalog and by the .duckdb export (0011)
    for user in users:
        text = user.read_text()
        assert [line for line in text.splitlines() if line.startswith("import duckdb")] == [] and text.count("        import duckdb") == 1
    runtime, groups = (src.parents[1] / "pyproject.toml").read_text().split("[dependency-groups]")
    assert "duckdb" not in runtime.split("[project.optional-dependencies]")[0]  # never a mandatory dependency
    assert '"duckdb' in runtime and '"duckdb' in groups  # the ducklake extra and the development group only

def test_unsafe_identifiers_are_withheld_and_make_the_search_incomplete(tmp_path, capsys):
    lake, _ids = two_schemas(tmp_path)
    root = lake.root
    lake.reopen()
    lake.table(0, "orders" + ESCAPE)  # a live table whose name carries terminal controls: schema fine, table withheld
    lake.table(lake.schema("arch" + ESCAPE + "ive", "elsewhere/"), "ok", schema_path="elsewhere/")  # schema withheld, table fine
    lake.close()
    found = search(root)
    assert found["status"] == "incomplete" and "2 table name(s) outside the identifier alphabet are withheld" in found["reason"] and found["snapshot_id"] == 3
    assert found["matches"] == [
        {"path": f"{DATA}main/orders/", "kind": "ducklake", "status": "candidate", "schema": "main", "table": "orders", "evidence": ["catalog format version 1.0, snapshot 3"]},
        {"path": f"{DATA}archive/orders/", "kind": "ducklake", "status": "candidate", "schema": "archive", "table": "orders", "evidence": ["catalog format version 1.0, snapshot 3"]},
        {"path": ".", "kind": "ducklake", "status": "blocked", "schema": "main", "table": None, "evidence": ["table data path rejected (control characters): only plain relative paths are supported", "the table name is outside the identifier alphabet and is withheld"]},
        {"path": f"{DATA}elsewhere/ok/", "kind": "ducklake", "status": "blocked", "schema": None, "table": "ok", "evidence": ["the schema name is outside the identifier alphabet and is withheld"]},
    ]
    assert ESCAPE not in json.dumps(found)  # nothing a terminal would act on reaches the document
    argv = ["find", str(root), "--format", "ducklake", "--catalog", str(lake.path)]
    for extra in ([], ["--output", "json"], ["--output", "yaml"]):
        with pytest.raises(SystemExit) as exc:
            lake_discover.main([*argv, *extra])
        shown = capsys.readouterr().out
        assert exc.value.code == 3 and "\x1b" not in shown and "pwned" not in shown, extra
        if extra:
            document = json.loads(shown) if extra[1] == "json" else yaml.safe_load(shown)
            assert document | {"used": {}} == found | {"used": {}}
        else:
            assert "lake.ducklake.files/main/orders/ " in shown and shown.count("<withheld>") == 2 and "4 match(es); catalog incomplete" in shown


def test_symlinked_or_non_regular_catalog_and_wal_paths_are_rejected_before_the_budget(tmp_path, monkeypatch):
    lake, ids = two_schemas(tmp_path)
    b = lake.file_name(ids["b"])
    root, connects, real_connect = lake.root, [], duckdb.connect
    monkeypatch.setattr(duckdb, "connect", lambda *args, **kwargs: (connects.append(1), real_connect(*args, **kwargs))[1])  # every connection the product would open
    nothing = {"calls": 1, "range_bytes": 0, "metadata_bytes": 0}

    def refused(finding: dict[str, Any], reason: str) -> None:
        blocked(finding, reason)
        assert {k: v for k, v in finding["used"].items() if k != "elapsed_s"} == nothing and connects == []  # observed once, nothing charged, nothing connected

    # a write-ahead log that is a symbolic link to a large file elsewhere: not charged, not replayed
    target = tmp_path.parent / (tmp_path.name + "-elsewhere.wal")
    target.write_bytes(b"x" * (5 << 20))
    (root / f"{CATALOG}.wal").symlink_to(target)
    refused(table(root, max_metadata_bytes=10_000_000), "format conflict: the write-ahead log is not a regular file (a symbolic link, a directory or a special file): nothing is read")
    assert search(root)["status"] == "incomplete" and connects == []
    (root / f"{CATALOG}.wal").unlink()
    # a symbolic link for the temporary directory, a directory for the write-ahead log: a non-regular sidecar is refused alike
    (root / f"{CATALOG}.tmp").symlink_to(tmp_path)
    refused(table(root), "format conflict: a sidecar of the catalog is not a regular file (a symbolic link, a directory or a special file): nothing is read")
    (root / f"{CATALOG}.tmp").unlink()
    (root / f"{CATALOG}.wal").mkdir()
    refused(table(root), "format conflict: the write-ahead log is not a regular file (a symbolic link, a directory or a special file): nothing is read")
    (root / f"{CATALOG}.wal").rmdir()
    # the catalog itself as a named pipe, or as a symbolic link swapped in after the argument check: the observation refuses it before any connection
    real, validated = root / "real.ducklake", _ducklake.catalog_path(str(lake.path))
    lake.path.rename(real)
    os.mkfifo(lake.path)
    refused(table(root), "format conflict: the catalog is not a regular file (a symbolic link, a directory or a special file): nothing is read")
    lake.path.unlink()
    lake.path.symlink_to(real)
    with monkeypatch.context() as swapped:  # only a race can bring a link here: the argument check already refused it
        swapped.setattr(_ducklake, "catalog_path", lambda catalog: validated)
        refused(table(root), "format conflict: the catalog is not a regular file (a symbolic link, a directory or a special file): nothing is read")
    lake.path.unlink()
    real.rename(lake.path)
    # a symbolic link to the catalog is refused as an argument already, before anything is observed
    (tmp_path / "link.ducklake").symlink_to(lake.path)
    with pytest.raises(ValueError, match="symbolic link"):
        table(root, catalog="link.ducklake")
    # a plain temporary directory beside the catalog is a sidecar like any other: it does not hinder the read
    (root / f"{CATALOG}.tmp").mkdir()
    verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
    assert connects == [1] and target.stat().st_size == 5 << 20


def test_the_connection_reads_a_verified_private_copy_never_the_live_catalog(tmp_path, monkeypatch):
    lake, ids = two_schemas(tmp_path)
    root, b = lake.root, lake.file_name(ids["b"])
    original, stat_before = lake.path.read_bytes(), lake.path.stat()
    seen = []
    real_connect = duckdb.connect

    def connect(path, **kwargs):  # what the connection is pointed at, and what lies there at that moment
        files = {p.name: p.read_bytes() for p in Path(path).parent.iterdir()}
        seen.append((path, kwargs, files, Path(path).stat().st_mode & 0o777))
        return real_connect(path, **kwargs)

    monkeypatch.setattr(duckdb, "connect", connect)
    verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
    ((path, kwargs, copied, mode),) = seen
    assert path != str(lake.path) and Path(path).parent != root and Path(path).name == lake.path.name and Path(path).parent.name.startswith("lake-discover-ducklake-")
    assert copied == {lake.path.name: original} and kwargs["read_only"] is True and kwargs["config"] == _ducklake.CONFIG and mode == 0o400
    assert not Path(path).parent.exists()  # the private directory is gone afterwards
    assert lake.path.read_bytes() == original and (lake.path.stat().st_size, lake.path.stat().st_mtime_ns) == (stat_before.st_size, stat_before.st_mtime_ns)  # the original untouched
    # a write-ahead log a crashed writer left behind is admitted and copied with the catalog; its bytes travel, the log itself stays
    wal = root / f"{CATALOG}.wal"
    wal.write_bytes(b"not a log this DuckDB can replay, but bytes that must travel with the catalog")
    wal_before = (wal.read_bytes(), wal.stat().st_mtime_ns)
    seen.clear()
    verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))  # DuckDB ignores an invalid log; it never touched the original
    ((path, _, copied, _),) = seen
    assert copied == {lake.path.name: original, f"{CATALOG}.wal": wal_before[0]} and not Path(path).parent.exists()
    assert (wal.read_bytes(), wal.stat().st_mtime_ns) == wal_before and lake.path.read_bytes() == original
    wal.unlink()


def test_a_catalog_rewritten_or_swapped_after_the_observation_is_never_connected(tmp_path, monkeypatch):
    lake, ids = two_schemas(tmp_path)
    root, real_connect, connects = lake.root, duckdb.connect, []
    monkeypatch.setattr(duckdb, "connect", lambda path, **kwargs: (connects.append(path) if kwargs.get("read_only") else None, real_connect(path, **kwargs))[1])  # the product's read-only connections only; the test's writers open read-write
    real_copy, snapshots = _ducklake.copy, iter(range(4, 100))

    def rewritten_then_copied(catalog, admitted, live):  # a writer commits after the observation, before the copy
        con = duckdb.connect(str(lake.path))
        con.execute("INSERT INTO ducklake_snapshot VALUES (?, now(), 1, 4, 3)", [next(snapshots)])
        con.close()
        return real_copy(catalog, admitted, live)

    monkeypatch.setattr(_ducklake, "copy", rewritten_then_copied)
    incomplete(table(root), "the catalog changed before it could be read: the catalog is not the file that was observed")
    assert connects == [] and search(root)["status"] == "incomplete" and connects == []
    saved, real, validated = lake.path.read_bytes(), root / "real.ducklake", _ducklake.catalog_path(str(lake.path))

    def link_then_copied(catalog, admitted, live):  # the catalog swapped for a link to elsewhere after the observation, before the copy
        catalog.rename(real)
        catalog.symlink_to(real)
        return real_copy(catalog, admitted, live)

    with monkeypatch.context() as swapped:  # only a race can bring a link here: the argument check already refused it
        swapped.setattr(_ducklake, "catalog_path", lambda catalog: validated)
        monkeypatch.setattr(_ducklake, "copy", link_then_copied)
        blocked(table(root), "format conflict: the catalog is not a regular file (a symbolic link, a directory or a special file): nothing is read")
    assert connects == []
    lake.path.unlink()
    real.rename(lake.path)
    assert lake.path.read_bytes() == saved
    # a change after the copy: the copy is read, and the observation afterwards reports the change
    monkeypatch.setattr(_ducklake, "copy", real_copy)
    real_read = _ducklake.read

    def written_while_read(path, want, live):  # a writer commits while the private copy is read
        con = duckdb.connect(str(lake.path))
        con.execute("INSERT INTO ducklake_snapshot VALUES (?, now(), 1, 4, 3)", [next(snapshots)])
        con.close()
        return real_read(path, want, live)

    monkeypatch.setattr(_ducklake, "read", written_while_read)
    incomplete(table(root), "the catalog changed during the inspection: its size, modification time or sidecars differ from before the read")
    (opened,) = connects
    assert Path(opened) != lake.path and Path(opened).parent.name.startswith("lake-discover-ducklake-") and lake.path.read_bytes() != saved  # exactly one connection, to the copy; the original carries the new commit
    monkeypatch.undo()
    assert table(root)["binding"] == binding("main", ids["main"], f"{DATA}main/orders/", next(snapshots) - 1)  # the live catalog now carries every commit the hooks made


FIFO_SWAP = """  # after the observation, before the open: the admitted file becomes a named pipe nobody writes to
import asyncio, os, sys, time
from pathlib import Path
import duckdb
from lake_discover import _ducklake, inspect

catalog, victim, aside = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
real_copy, opens, real_connect = _ducklake.copy, [], duckdb.connect
duckdb.connect = lambda path, **kwargs: (opens.append(path), real_connect(path, **kwargs))[1]


def swapped(path, admitted, live):
    victim.rename(aside)
    os.mkfifo(victim)
    return real_copy(path, admitted, live)


_ducklake.copy = swapped
started = time.monotonic()
finding = asyncio.run(asyncio.wait_for(inspect(str(catalog.parent), None, name="x", as_format="ducklake", catalog=str(catalog), schema="main", table="orders"), 10))
print(finding["status"], finding["reason"], len(opens), round(time.monotonic() - started, 3))
"""


def test_a_fifo_swapped_in_after_the_observation_is_refused_without_waiting(tmp_path):
    """A named pipe in place of the catalog or its log blocks a plain open until a writer comes; the copy must
    open without waiting, see a non-regular file and refuse it before any read or connection. The swap runs in a
    child process with a timeout: a blocking open shows as that timeout, never as a hung test."""
    lake, _ids = two_schemas(tmp_path)
    root, saved = lake.root, lake.path.read_bytes()
    for victim, what in ((lake.path, "the catalog"), (root / f"{CATALOG}.wal", "the write-ahead log")):
        if what != "the catalog":
            victim.write_bytes(b"a log that is a regular file when observed")  # observed and admitted, then swapped
        aside = root / "aside"
        leftovers = set(Path(tempfile.gettempdir()).glob(_ducklake.PRIVATE + "*"))
        started = time.monotonic()
        result = subprocess.run([sys.executable, "-c", FIFO_SWAP, str(lake.path), str(victim), str(aside)], capture_output=True, text=True, timeout=15, check=False)
        elapsed = time.monotonic() - started
        assert result.returncode == 0 and result.stdout.split()[:1] == ["blocked"] and result.stdout.split()[-2] == "0", (result.stdout, result.stderr)  # blocked, zero connections, promptly
        assert "is not a regular file (a symbolic link, a directory or a special file): nothing is read" in result.stdout and ("the catalog" in result.stdout) == (what == "the catalog")
        assert elapsed < 10 and set(Path(tempfile.gettempdir()).glob(_ducklake.PRIVATE + "*")) == leftovers  # the private directory never outlived the refused copy
        assert aside.read_bytes() == (saved if what == "the catalog" else b"a log that is a regular file when observed") and stat.S_ISFIFO(victim.stat().st_mode)
        victim.unlink()
        aside.rename(victim)
    assert lake.path.read_bytes() == saved


# ---- M24 (spec 0010 D4): opening a catalog safely ---------------------------------------------------------


def test_persistent_secrets_are_off_from_the_moment_the_catalog_is_opened(tmp_path, monkeypatch, empty_home):
    lake, _ids = two_schemas(tmp_path)
    real_connect, seen = duckdb.connect, []

    def connect(path, **kwargs):
        con = real_connect(path, **kwargs)
        setting = con.execute("SELECT current_setting('allow_persistent_secrets')").fetchall()
        with pytest.raises(duckdb.Error):
            con.execute("CREATE PERSISTENT SECRET s (TYPE s3, KEY_ID 'k', SECRET 's')")  # nothing is stored under ~/.duckdb
        seen.append((kwargs.get("config", {}).get("allow_persistent_secrets"), setting))
        return con

    monkeypatch.setattr(duckdb, "connect", connect)
    assert table(lake.root)["status"] == "verified"
    assert seen == [(False, [(False,)])]  # asked for in the configuration of the connection, not changed afterwards
    assert not (empty_home / ".duckdb" / "stored_secrets").exists()


def rebuild(lake: ducklake.Lake, name: str, definition: str, keep: str) -> None:
    """The catalog table ``name`` as a table with another definition (here: with a generated column), its rows kept."""
    edit(lake, f"CREATE TABLE copy AS SELECT * FROM {name}; DROP TABLE {name}; CREATE TABLE {name} ({definition}); INSERT INTO {name} ({keep}) SELECT {keep} FROM copy; DROP TABLE copy")


GENERATED = {
    "a read column": ("ducklake_snapshot", "snapshot_id BIGINT GENERATED ALWAYS AS (99), snapshot_time TIMESTAMPTZ, schema_version BIGINT, next_catalog_id BIGINT, next_file_id BIGINT", "snapshot_time, schema_version, next_catalog_id, next_file_id"),
    "a column that is not read": (
        "ducklake_data_file",
        "data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR, mapping_id BIGINT, partial_max BIGINT, shadow VARCHAR GENERATED ALWAYS AS (path)",
        "data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id, encryption_key, mapping_id, partial_max",
    ),
    "a column of the metadata table": ("ducklake_metadata", 'key VARCHAR NOT NULL, "value" VARCHAR NOT NULL, scope VARCHAR GENERATED ALWAYS AS (NULL::VARCHAR), scope_id BIGINT', 'key, "value", scope_id'),
}


@pytest.mark.parametrize("label", GENERATED)
def test_a_generated_column_in_a_catalog_table_blocks_before_any_row_is_read(tmp_path, label):
    lake, _ids = two_schemas(tmp_path)
    name, definition, keep = GENERATED[label]
    rebuild(lake, name, definition, keep)
    reason = f"{name} has a generated column: its stored SQL would run when the table is read"
    blocked(table(lake.root), reason)
    found = search(lake.root)
    assert found["status"] == "incomplete" and reason in found["reason"] and found["matches"] == []  # the search reads the same tables


def test_the_proof_cannot_be_hidden_by_sql_that_the_catalog_stores(tmp_path):
    """A macro in the catalog shadows an unqualified system function: the check for generated columns, the list of
    tables and the newest snapshot must not depend on a name the catalog can define."""
    lake, ids = two_schemas(tmp_path)
    edit(lake, "CREATE MACRO max(x) AS 42; CREATE MACRO current_database() AS 'elsewhere'")
    verified(table(lake.root), [f"{DATA}main/orders/{lake.file_name(ids['b'])}"], binding("main", ids["main"], f"{DATA}main/orders/"))  # the real snapshot 3, not 42
    name, definition, keep = GENERATED["a read column"]
    rebuild(lake, name, definition, keep)
    edit(lake, "CREATE MACRO duckdb_columns() AS TABLE SELECT 'main' AS schema_name, 'ducklake_snapshot' AS table_name, 'snapshot_id' AS column_name, false AS is_generated, 'main' AS database_name")
    blocked(table(lake.root), "ducklake_snapshot has a generated column")


def test_only_the_catalog_and_its_write_ahead_log_are_copied(tmp_path, monkeypatch):
    lake, ids = two_schemas(tmp_path)
    root, b = lake.root, lake.file_name(ids["b"])
    (root / f"{CATALOG}.bak").write_bytes(b"x" * 4096)  # a regular file named like the catalog is not part of it
    (root / f"{CATALOG}.old").write_bytes(b"y" * 4096)
    (root / f"{CATALOG}.tmp").mkdir()
    (root / f"{CATALOG}.tmp" / "part").write_bytes(b"z")
    wal = root / f"{CATALOG}.wal"
    wal.write_bytes(b"bytes of a write-ahead log that travel with the catalog")
    original, log = lake.path.read_bytes(), wal.read_bytes()
    sidecars, seen, real_connect = lake.sidecars(), [], duckdb.connect

    def connect(path, **kwargs):
        seen.append({p.name: p.read_bytes() for p in Path(path).parent.iterdir()})
        return real_connect(path, **kwargs)

    with mock.patch.object(duckdb, "connect", connect):
        verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/"))
        assert seen == [{CATALOG: original, f"{CATALOG}.wal": log}]  # no other sidecar was copied
        size = len(original) + len(log)
        found = table(root, max_metadata_bytes=size)  # and none is charged to the metadata budget
        assert found["status"] == "verified" and found["used"]["metadata_bytes"] == size, found
        incomplete(table(root, max_metadata_bytes=size - 1), f"metadata budget {size - 1} exhausted before the catalog was read: {size} bytes")
    assert lake.sidecars() == sidecars


def test_the_private_copy_is_removed_when_the_caller_is_cancelled(tmp_path, monkeypatch):
    lake, _ids = two_schemas(tmp_path)
    started, release = threading.Event(), threading.Event()
    real_read = _ducklake.read

    def slow(path, want, live):  # the worker thread is inside the read of the copy when the caller goes away
        started.set()
        release.wait(20)
        return real_read(path, want, live)

    monkeypatch.setattr(_ducklake, "read", slow)
    before = set(Path(tempfile.gettempdir()).glob(_ducklake.PRIVATE + "*"))

    async def run() -> set[Path]:
        task = asyncio.ensure_future(inspect(str(lake.root), None, name="orders", schema="main", table="orders", catalog=str(lake.path), **DUCK))
        while not started.is_set():
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        left = set(Path(tempfile.gettempdir()).glob(_ducklake.PRIVATE + "*"))  # the worker has not returned yet
        release.set()
        return left

    assert asyncio.run(run()) == before


def test_the_catalog_and_its_sidecars_are_no_output_target(tmp_path, capsys):
    cat, data = tmp_path / "cat", tmp_path / "data"
    data.mkdir()
    lake = ducklake.Lake(cat, data_path=str(data.resolve()) + "/")  # the catalog lies outside the root: the root rule alone does not protect it
    orders = lake.table(0, "orders")
    lake.commit("inserted_into_table:1")
    orders.insert([10])
    lake.close()
    before, state = lake.sidecars(), lake.state()
    inspect_argv = ["inspect", str(data), "--as", "ducklake", "--catalog", str(lake.path), "--schema", "main", "--table", "orders", "--name", "orders"]
    find_argv = ["find", str(data), "--format", "ducklake", "--catalog", str(lake.path), "--output", "json"]
    for target in (f"{CATALOG}.wal", f"{CATALOG}.tmp", f"{CATALOG}.WAL", f"{CATALOG}.bak", CATALOG.upper(), f"./{CATALOG}.wal"):
        for argv in (inspect_argv, find_argv):
            with pytest.raises(SystemExit) as exc:
                lake_discover.main([*argv, "--out", str(cat / target)])
            captured = capsys.readouterr()
            assert exc.value.code == 2 and ("catalog" in captured.err or "output file exists" in captured.err) and captured.out == "", (target, argv[0], captured)  # the catalog's own name may already be refused as an existing file
    assert lake.sidecars() == before and lake.state() == state and not (cat / f"{CATALOG}.wal").exists()  # nothing was created next to the catalog
    for argv in (inspect_argv, find_argv):  # an ordinary file beside the catalog, outside the root, is a target like any other
        with pytest.raises(SystemExit) as exc:
            lake_discover.main([*argv, "--out", str(cat / f"{argv[0]}.out")])
        assert exc.value.code == 0 and (cat / f"{argv[0]}.out").exists()


def case_insensitive(directory: Path) -> bool:
    probe = directory / "case-probe"
    probe.write_bytes(b"")
    try:
        return (directory / "CASE-PROBE").exists()
    finally:
        probe.unlink()


def crashed_writer(lake: ducklake.Lake) -> None:
    """A writer killed after it committed snapshot 4: that snapshot lives only in the write-ahead log ``NAME.wal``."""
    script = 'import duckdb, sys\ncon = duckdb.connect(sys.argv[1])\ncon.execute("INSERT INTO ducklake_snapshot VALUES (4, now(), 1, 4, 3)")\nprint("ready", flush=True)\nimport time; time.sleep(60)\n'
    writer = subprocess.Popen([sys.executable, "-c", script, str(lake.path)], stdout=subprocess.PIPE, text=True)
    try:
        assert writer.stdout is not None and writer.stdout.readline().strip() == "ready"
    finally:
        writer.kill()
        writer.wait()


def test_a_write_ahead_log_is_taken_by_its_actual_path_not_its_spelling(tmp_path):
    lake, ids = two_schemas(tmp_path)
    root, b = lake.root, lake.file_name(ids["b"])
    crashed_writer(lake)
    wal = root / f"{CATALOG}.wal"
    assert wal.exists()
    if case_insensitive(root):
        wal.rename(root / f"{CATALOG}.WAL")  # the directory now lists NAME.WAL; DuckDB, asked for NAME.wal, replays this very file
        assert (root / f"{CATALOG}.wal").exists()
        size = lake.path.stat().st_size + (root / f"{CATALOG}.wal").stat().st_size
        verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/", 4))  # snapshot 4 comes from the log, not the older one
        incomplete(table(root, max_metadata_bytes=size - 1), f"metadata budget {size - 1} exhausted before the catalog was read: {size} bytes")  # and the log is charged
    else:
        wal.rename(root / f"{CATALOG}.WAL")  # a different file here: not the log of this catalog, neither copied nor charged
        assert not (root / f"{CATALOG}.wal").exists()
        verified(table(root), [f"{DATA}main/orders/{b}"], binding("main", ids["main"], f"{DATA}main/orders/", 3))
        found = table(root, max_metadata_bytes=lake.path.stat().st_size)
        assert found["status"] == "verified"


def test_a_linked_parent_does_not_hide_the_catalog_directory_from_the_output_check(tmp_path, capsys):
    cat, data = tmp_path / "cat", tmp_path / "data"
    data.mkdir()
    lake = ducklake.Lake(cat, data_path=str(data.resolve()) + "/")
    orders = lake.table(0, "orders")
    lake.commit("inserted_into_table:1")
    orders.insert([10])
    lake.close()
    (cat / "sub").mkdir()
    (tmp_path / "link").symlink_to(cat / "sub")  # link/.. is cat for the operating system, tmp_path for a lexical reading
    before = lake.sidecars()
    argvs = (
        ["inspect", str(data), "--as", "ducklake", "--catalog", str(lake.path), "--schema", "main", "--table", "orders", "--name", "orders"],
        ["find", str(data), "--format", "ducklake", "--catalog", str(lake.path), "--output", "json"],
    )
    for name in (f"{CATALOG}.wal", f"{CATALOG}.tmp"):
        for argv in argvs:
            with pytest.raises(SystemExit) as exc:
                lake_discover.main([*argv, "--out", f"{tmp_path}/link/../{name}"])
            assert exc.value.code == 2 and "catalog" in capsys.readouterr().err, (name, argv[0])
        assert not (cat / name).exists()
    assert lake.sidecars() == before
    for argv in argvs:  # the same spelling for an ordinary name still works, in the directory it really names
        with pytest.raises(SystemExit) as exc:
            lake_discover.main([*argv, "--out", f"{tmp_path}/link/../{argv[0]}.out"])
        assert exc.value.code == 0 and (cat / f"{argv[0]}.out").exists()
