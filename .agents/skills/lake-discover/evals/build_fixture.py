"""Builds the synthetic lakes for the evals in evals.json.

    uv run --locked python .agents/skills/lake-discover/evals/build_fixture.py OUT_DIR

OUT_DIR/lake1: a Hive dataset orders/year=*/part-0.parquet, customers.parquet and distractors.
OUT_DIR/lake2: a Delta table events/ whose log lost commit 00000000000000000001 (a gap).
Needs the development group (PyArrow, deltalake) and network access to install nothing.
"""
import datetime as dt
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from deltalake import write_deltalake

if len(sys.argv) != 2:
    sys.exit(__doc__)
base = Path(sys.argv[1]).resolve()
if base.exists():
    sys.exit(f"{base} exists; choose a new directory")
base.mkdir(parents=True)

# lake 1: a Hive dataset "orders", a plain Parquet file and distractors
lake1 = base / "lake1"
orders = pa.table(
    {
        "order_id": [1, 2, 3, 4],
        "customer_id": [10, 11, 10, 12],
        "amount": [10.0, 20.5, 7.25, 100.0],
        "order_date": [dt.date(2025, 1, 5), dt.date(2025, 3, 1), dt.date(2026, 2, 2), dt.date(2026, 5, 5)],
        "year": ["2025", "2025", "2026", "2026"],
    }
)
ds.write_dataset(
    orders, lake1 / "orders", format="parquet",
    partitioning=ds.partitioning(pa.schema([("year", pa.string())]), flavor="hive"), max_open_files=1,
)
pq.write_table(pa.table({"customer_id": [10, 11, 12], "name": ["ann", "bob", "cat"]}), lake1 / "customers.parquet")
(lake1 / "archive").mkdir()
pq.write_table(pa.table({"order_id": [99], "amount": [1.0]}), lake1 / "archive" / "old_orders.parquet")
(lake1 / "notes.txt").write_text("not a dataset\n")

# lake 2: a Delta table whose log lost its middle commit (a gap)
lake2 = base / "lake2"
events = pa.table({"event_id": [1, 2], "kind": ["click", "view"]})
for _ in range(3):
    write_deltalake(lake2 / "events", events, mode="append")
shutil.copytree(lake2 / "events", base / "events_intact_reference")  # never part of an eval lake
(lake2 / "events" / "_delta_log" / "00000000000000000001.json").unlink()

for p in sorted(base.rglob("*")):
    if p.is_file():
        print(p.relative_to(base), p.stat().st_size)
