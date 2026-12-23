"""Synthetic DuckLake catalogs written with the specification's own SQL by plain DuckDB: no extension, no network.

:class:`Lake` runs the full schema creation script of the DuckLake specification (format 1.0, 28 tables) and follows its "Writing Data" page statement by statement: the initial snapshot 0 with the
``main`` schema, one ``ducklake_snapshot`` row per change, schemas, tables, columns and data files with
``begin_snapshot``/``end_snapshot``. Data files are Parquet with one ``int64`` column ``amount``,
written by PyArrow below the catalog's data path. The product never imports this module.
"""

from __future__ import annotations

import uuid
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

AMOUNT = [{"name": "amount", "physical": "int64", "logical": None, "nullable": True, "datatype": "Integer"}]


class Table:
    """One DuckLake table of the fixture: its data files go below ``directory`` (relative to the data path)."""

    def __init__(self, lake: Lake, table_id: int, directory: str):
        self.lake, self.id, self.directory = lake, table_id, directory

    def insert(self, amounts: list[int], *, name: str | None = None, path: str | None = None, path_is_relative: bool = True, snapshot: int | None = None) -> int:
        """A Parquet file of the ``amount`` rows, registered as live from ``snapshot`` (default: the current one)."""
        lake = self.lake
        name = name or f"ducklake-{uuid.uuid4()}.parquet"  # the documented name of the specification
        file = lake.data_dir / self.directory / name
        file.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"amount": pa.array(amounts, pa.int64())}), file)
        file_id, lake.next_file_id = lake.next_file_id, lake.next_file_id + 1
        lake.con.execute(
            "INSERT INTO ducklake_data_file (data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, row_id_start) VALUES (?, ?, ?, NULL, NULL, ?, ?, 'parquet', ?, ?, 0, 0)",
            [file_id, self.id, lake.snapshot if snapshot is None else snapshot, path if path is not None else name, path_is_relative, len(amounts), file.stat().st_size],
        )
        return file_id

    def end(self, file_id: int, snapshot: int | None = None) -> None:
        """The file leaves the table at ``snapshot`` (default: the current one): it expires, but stays on disk."""
        self.lake.con.execute("UPDATE ducklake_data_file SET end_snapshot = ? WHERE data_file_id = ?", [self.lake.snapshot if snapshot is None else snapshot, file_id])


class Lake:
    """A DuckLake catalog at ``root/name`` whose data path is ``name.files/`` below the root by default."""

    def __init__(self, root: Path, *, name: str = "lake.ducklake", data_path: str | None = None, version: str = "1.0"):
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.path = self.root / name
        self.data_path = f"{name}.files/" if data_path is None else data_path
        self.data_dir = self.root / self.data_path if not self.data_path.startswith("/") else Path(self.data_path)
        self.con = duckdb.connect(str(self.path))
        self.con.execute("""CREATE TABLE ducklake_column (column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, table_id BIGINT, column_order BIGINT, column_name VARCHAR, column_type VARCHAR, initial_default VARCHAR, default_value VARCHAR, nulls_allowed BOOLEAN, parent_column BIGINT, default_value_type VARCHAR, default_value_dialect VARCHAR);
CREATE TABLE ducklake_column_mapping (mapping_id BIGINT, table_id BIGINT, "type" VARCHAR);
CREATE TABLE ducklake_column_tag (table_id BIGINT, column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, "key" VARCHAR, "value" VARCHAR);
CREATE TABLE ducklake_data_file (data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR, mapping_id BIGINT, partial_max BIGINT);
CREATE TABLE ducklake_delete_file (delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT);
CREATE TABLE ducklake_file_column_stats (data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);
CREATE TABLE ducklake_file_partition_value (data_file_id BIGINT, table_id BIGINT, partition_key_index BIGINT, partition_value VARCHAR);
CREATE TABLE ducklake_file_variant_stats (data_file_id BIGINT, table_id BIGINT, column_id BIGINT, variant_path VARCHAR, shredded_type VARCHAR, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);
CREATE TABLE ducklake_files_scheduled_for_deletion (data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, schedule_start TIMESTAMP WITH TIME ZONE);
CREATE TABLE ducklake_inlined_data_tables (table_id BIGINT, table_name VARCHAR, schema_version BIGINT);
CREATE TABLE ducklake_macro (schema_id BIGINT, macro_id BIGINT, macro_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT);
CREATE TABLE ducklake_macro_impl (macro_id BIGINT, impl_id BIGINT, dialect VARCHAR, "sql" VARCHAR, "type" VARCHAR);
CREATE TABLE ducklake_macro_parameters (macro_id BIGINT, impl_id BIGINT, column_id BIGINT, parameter_name VARCHAR, parameter_type VARCHAR, default_value VARCHAR, default_value_type VARCHAR);
CREATE TABLE ducklake_metadata ("key" VARCHAR NOT NULL, "value" VARCHAR NOT NULL, "scope" VARCHAR, scope_id BIGINT);
CREATE TABLE ducklake_name_mapping (mapping_id BIGINT, column_id BIGINT, source_name VARCHAR, target_field_id BIGINT, parent_column BIGINT, is_partition BOOLEAN);
CREATE TABLE ducklake_partition_column (partition_id BIGINT, table_id BIGINT, partition_key_index BIGINT, column_id BIGINT, "transform" VARCHAR);
CREATE TABLE ducklake_partition_info (partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);
CREATE TABLE ducklake_schema (schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);
CREATE TABLE ducklake_schema_versions (begin_snapshot BIGINT, schema_version BIGINT, table_id BIGINT);
CREATE TABLE ducklake_snapshot (snapshot_id BIGINT PRIMARY KEY, snapshot_time TIMESTAMP WITH TIME ZONE, schema_version BIGINT, next_catalog_id BIGINT, next_file_id BIGINT);
CREATE TABLE ducklake_snapshot_changes (snapshot_id BIGINT PRIMARY KEY, changes_made VARCHAR, author VARCHAR, commit_message VARCHAR, commit_extra_info VARCHAR);
CREATE TABLE ducklake_sort_expression (sort_id BIGINT, table_id BIGINT, sort_key_index BIGINT, expression VARCHAR, dialect VARCHAR, sort_direction VARCHAR, null_order VARCHAR);
CREATE TABLE ducklake_sort_info (sort_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);
CREATE TABLE ducklake_table (table_id BIGINT, table_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, table_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);
CREATE TABLE ducklake_table_column_stats (table_id BIGINT, column_id BIGINT, contains_null BOOLEAN, contains_nan BOOLEAN, min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR);
CREATE TABLE ducklake_table_stats (table_id BIGINT, record_count BIGINT, next_row_id BIGINT, file_size_bytes BIGINT);
CREATE TABLE ducklake_tag (object_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, "key" VARCHAR, "value" VARCHAR);
CREATE TABLE ducklake_view (view_id BIGINT, view_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT, view_name VARCHAR, dialect VARCHAR, "sql" VARCHAR, column_aliases VARCHAR);
""")  # the specification's full schema creation script
        self.con.execute("INSERT INTO ducklake_metadata (key, value) VALUES ('version', ?), ('created_by', 'lake-discover test fixture'), ('data_path', ?), ('encrypted', 'false')", [version, self.data_path])
        self.con.execute("INSERT INTO ducklake_snapshot VALUES (0, now(), 0, 1, 0)")
        self.con.execute("INSERT INTO ducklake_snapshot_changes VALUES (0, 'created_schema:\"main\"', NULL, NULL, NULL)")
        self.con.execute("INSERT INTO ducklake_schema VALUES (0, uuid(), 0, NULL, 'main', 'main/', true)")
        self.snapshot, self.next_catalog_id, self.next_file_id, self.schema_version = 0, 1, 0, 0

    def commit(self, changes: str) -> int:
        """A new snapshot with the change list the specification's ``ducklake_snapshot_changes`` records."""
        self.snapshot += 1
        self.con.execute("INSERT INTO ducklake_snapshot VALUES (?, now(), ?, ?, ?)", [self.snapshot, self.schema_version, self.next_catalog_id, self.next_file_id])
        self.con.execute("INSERT INTO ducklake_snapshot_changes VALUES (?, ?, NULL, NULL, NULL)", [self.snapshot, changes])
        return self.snapshot

    def schema(self, name: str, path: str) -> int:
        schema_id, self.next_catalog_id, self.schema_version = self.next_catalog_id, self.next_catalog_id + 1, self.schema_version + 1
        self.con.execute("INSERT INTO ducklake_schema VALUES (?, uuid(), ?, NULL, ?, ?, true)", [schema_id, self.snapshot, name, path])
        return schema_id

    def table(self, schema_id: int, name: str, columns: list[tuple[str, str]] | None = None, *, path: str | None = None, schema_path: str = "main/") -> Table:
        table_id, self.next_catalog_id, self.schema_version = self.next_catalog_id, self.next_catalog_id + 1, self.schema_version + 1
        directory = schema_path + (path if path is not None else f"{name}/")
        self.con.execute("INSERT INTO ducklake_table VALUES (?, uuid(), ?, NULL, ?, ?, ?, true)", [table_id, self.snapshot, schema_id, name, path if path is not None else f"{name}/"])
        for order, (column, kind) in enumerate(columns or [("amount", "int64")], start=1):
            self.con.execute("INSERT INTO ducklake_column VALUES (?, ?, NULL, ?, ?, ?, ?, NULL, NULL, true, NULL, NULL, NULL)", [order, self.snapshot, table_id, order, column, kind])
        self.con.execute("INSERT INTO ducklake_table_stats VALUES (?, 0, 0, 0)", [table_id])
        return Table(self, table_id, directory)

    def file_name(self, file_id: int) -> str:
        """The stored path of a data file, read by plain SQL through a connection of its own: what the oracle works with."""
        con = duckdb.connect(str(self.path), read_only=True)
        name = con.execute("SELECT path FROM ducklake_data_file WHERE data_file_id = ?", [file_id]).fetchall()[0][0]
        con.close()
        return name

    def close(self) -> None:
        """The writer's clean end: DuckDB checkpoints and removes its write-ahead log."""
        self.con.close()

    def reopen(self) -> None:
        """The writer's next session on the closed catalog."""
        self.con = duckdb.connect(str(self.path))

    def sidecars(self) -> dict[str, tuple[int, int] | None]:
        """The catalog and everything named like it (``.wal``, ``.tmp/``) with size and mtime, as an independent check sees them."""
        out = {}
        for p in self.path.parent.iterdir():
            if p.name == self.path.name or p.name.startswith(self.path.name + "."):
                out[p.name] = None if p.is_dir() else (p.stat().st_size, p.stat().st_mtime_ns)
        return out

    def state(self) -> dict[str, bytes]:
        """Every file below the root: its bytes (the catalog included)."""
        return {str(p.relative_to(self.root)): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}


def live_files(catalog: Path, table_id: int, snapshot: int) -> list[str]:
    """The specification's own SELECT query for the files of a table at a snapshot, run by plain SQL: the
    independent oracle for the active file set (``file_order`` included as the spec orders by it)."""
    con = duckdb.connect(str(catalog), read_only=True)
    rows = con.execute(
        "SELECT data.path FROM ducklake_data_file AS data "
        "LEFT JOIN (SELECT * FROM ducklake_delete_file WHERE ? >= begin_snapshot AND (? < end_snapshot OR end_snapshot IS NULL)) AS del USING (data_file_id) "
        "WHERE data.table_id = ? AND ? >= data.begin_snapshot AND (? < data.end_snapshot OR data.end_snapshot IS NULL) ORDER BY file_order",
        [snapshot, snapshot, table_id, snapshot, snapshot],
    ).fetchall()
    deletes = con.execute("SELECT count(*) FROM ducklake_delete_file WHERE table_id = ?", [table_id]).fetchall()[0][0]
    con.close()
    return [path for (path,) in rows] if not deletes else []


def amounts(paths, base) -> int:
    """The sum of the amount column over every row of the files, read directly and never through inspect."""
    return sum(sum(pq.read_table(Path(base) / p)["amount"].to_pylist()) for p in paths)
