# Inspect an existing lake

Use this guide to select a Parquet file or a Hive-style partitioned dataset from an existing local lake and draft an Ossie model. For setup, complete the [tutorial](../tutorials/local-parquet.md). Replace `/data/lake` and the example paths with your own; write outputs outside the lake.

Choose **either** `scan` or `find` below. Both create `inventory.json` and refuse to overwrite an existing file.

## Scan and choose

```sh
lake-discover scan /data/lake --format json --out inventory.json
```

Open the inventory and choose the exact root-relative `path` of either a `file` candidate ending in `.parquet` or a `hive` hint. A file group is selectable only explicitly, with `--as parquet-group` (development state, see [a large folder](#a-large-folder-of-parquet-files)). A Hive hint can be inspected even if its status is `uncertain`.

An incomplete scan exits with code 3 but still writes an inventory. You can inspect a listed candidate from that inventory: inspection checks the selected path again, even if an unrelated prefix was inaccessible. See [statuses](../reference/documents.md).

## Or find candidates in one pass

`find` runs exactly one scan and filters its candidates by a case-sensitive name glob and a dataset format. It reads no object contents, and the filter never lists anything twice. The default output is a table with a coverage line; `--inventory-out` saves the same unfiltered scan as an inventory for `inspect`:

```sh
lake-discover find /data/lake --format parquet --name 'sales' --progress \
  --inventory-out inventory.json
```

For a Hive candidate at `sales/`, the glob matches `sales` without the trailing slash. Pass `sales/` **with** the slash to `inspect` below. Progress goes to stderr.

Exit code 0 means the scan was complete, even without a match; an incomplete scan is exit code 3 whatever the filter found. `--output json|yaml` writes the search object instead of the table; see [documents](../reference/documents.md#search).

## Inspect the selection

For a file:

```sh
lake-discover inspect /data/lake inventory.json \
  --path finance/actual.parquet --name actual --out actual.yaml
```

For a Hive hint, use the directory path as printed in the inventory, including its trailing slash (or `.` for the root):

```sh
lake-discover inspect /data/lake inventory.json \
  --path sales/ --name sales --out sales.yaml
```

Use a distinct logical name for each selection. A verified Hive finding includes every selected file and partition key; inspect checks all directories and file footers. If the result is `blocked` or `incomplete`, read its `reason` and run a fresh inspection after resolving the cause. The command exits with code 3 and writes the finding, but it contains no binding.

## A large folder of Parquet files

!!! warning "Unreleased development state"
    This section, with name families, `--files`, `--sample`, the `sampled` status and column names kept as written, describes the repository after 0.3.1. It is not in the 0.3.1 package on PyPI: there `--files` and `--sample` are refused with exit code 2 and a column name such as `487` blocks the finding. Run the commands from a checkout of the repository with `uv run --locked --extra parquet lake-discover …`.

A folder of direct Parquet files is a `file-group` candidate. It carries `format: parquet` when at least two direct files belong to it, all of them are Parquet and no foreign entry (a subfolder, `_SUCCESS`, a CSV file) lies beside them; `find --format parquet` shows it as one row. Files that share a base name (the name without extension, with every UUID and every run of digits replaced) form a name family. The family is a hint from the listing, not a selection: its members are not candidates of their own and cannot be inspected alone, and the evidence of the group lists the families with their sizes.

For a large group, read a sample first, then check everything, then export. The glob `--files` selects files by name (case-sensitive, at least two must match); `--sample 20` reads the footers of 20 of them, spread over the sorted selection:

```sh
lake-discover inspect /data/lake inventory.json --path raw/ --name results \
  --as parquet-group --files 'results_2*' --sample 20 --out sample.yaml
```

When more than 20 files match and the 20 footers are compatible, the finding is `sampled` with exit code 3: it shows the union schema of those 20 files (`missing_in` counts the files without a column), binds nothing and cannot be exported. With 20 or fewer matching files the sample reads all of them, and the finding can be `verified` with exit code 0. Conflicting schemas are `blocked` and a budget or time stop is `incomplete`, both with exit code 3. A sample says nothing about the files it did not read. When it looks right, repeat the selection without `--sample` and raise `--max-calls`: every file needs three ranges, plus the few calls that list the way to the folder. The default budget of 1000 calls and the default deadline of 120 seconds are not made for a large group, and nothing raises them for you (no cost or run time is promised):

```sh
lake-discover inspect /data/lake inventory.json --path raw/ --name results \
  --as parquet-group --files 'results_2*' --max-calls 30000 --deadline 3600 --out results.yaml
```

Only after `results.yaml` has `status: verified` (exit code 0), export it. Export is offline, needs only that file, and refuses a `sampled`, `blocked` or `incomplete` finding:

```sh
lake-discover export ossie results.yaml --model results --out results.ossie.yaml
```

For a Delta table, select the `delta` candidate by its directory path and bind the current state from its log. Data files are never read; the verified finding names the table id and the version it resolved:

```sh
lake-discover inspect /data/lake inventory.json \
  --path orders/ --name orders --as delta --out orders.yaml
```

Everything outside the [supported subset](../reference/cli.md#delta-tables) is `blocked`, never approximated.

For an Iceberg table, confirm the current metadata file yourself and pass it relative to the table root; nothing picks the newest or largest name for you:

```sh
lake-discover inspect /data/lake inventory.json \
  --path orders/ --name orders --as iceberg \
  --metadata-path metadata/00002-1f0c….metadata.json --out orders.yaml
```

The finding names the table uuid, the confirmed metadata file and the snapshot it holds. A missing or unreadable metadata file, manifest list or manifest is `incomplete`; a delete file, a moved table or an unsupported transform is `blocked`. See the [supported subset](../reference/cli.md#iceberg-tables).

For a DuckLake table, there is no inventory: the catalog is the source. Search it for the table, then bind it by schema and table name. The `ducklake` extra reads the catalog into a private copy and opens that copy read-only, without the DuckLake extension. It does not modify the source catalog or read data files:

```sh
lake-discover find /lake --format ducklake --catalog /lake/lake.ducklake --name orders
lake-discover inspect /lake --as ducklake --catalog /lake/lake.ducklake \
  --schema main --table orders --name orders --out orders.yaml
```

The finding names the schema, the table, the table id and the snapshot the catalog was read at; only the files that are part of that snapshot are bound. A catalog that is not a DuckLake 1.x catalog, a table with deletes or inlined data, or a data path outside the lake is `blocked`; a catalog another process holds, or that changed during the read, is `incomplete`. See the [supported subset](../reference/cli.md#ducklake-tables).

## Export verified findings

```sh
lake-discover export ossie actual.yaml sales.yaml \
  --model finance --out finance.ossie.yaml
```

Export is offline and all-or-nothing. It rejects unverified or conflicting findings. The model contains logical names, not source paths; retain the findings separately if you need the physical bindings. Outputs are never overwritten and cannot be placed inside a local source root.

See the [CLI reference](../reference/cli.md) for budgets, roots, exit codes, and output options.
