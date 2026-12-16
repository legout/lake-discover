# Inspect an existing lake

Use this guide to select a Parquet file or a Hive-style partitioned dataset from an existing local lake and draft an Ossie model. For setup, complete the [tutorial](../tutorials/local-parquet.md). Replace `/data/lake` and the example paths with your own; write outputs outside the lake.

## Scan and choose

```sh
uv run --locked --extra parquet lake-discover scan /data/lake --format json --out inventory.json
```

Open the inventory and choose the exact root-relative `path` of either a `file` candidate ending in `.parquet` or a `hive` hint. A file group is not itself selectable. A Hive hint can be inspected even if its status is `uncertain`.

An incomplete scan exits with code 3 but still writes an inventory. You can inspect a listed candidate from that inventory: inspection checks the selected path again, even if an unrelated prefix was inaccessible. See [statuses](../reference/documents.md).

## Or find candidates in one pass

`find` runs exactly one scan and filters its candidates by a case-sensitive name glob and a dataset format. It reads no object contents, and the filter never lists anything twice. The default output is a table with a coverage line; `--inventory-out` saves the same unfiltered scan as an inventory for `inspect`:

```sh
uv run --locked lake-discover find /data/lake --format parquet --name '*orders*' \
  --inventory-out inventory.json

uv run --locked --extra parquet lake-discover inspect /data/lake inventory.json \
  --path sales/ --name orders --out orders.yaml
```

Exit code 0 means the scan was complete, even without a match; an incomplete scan is exit code 3 whatever the filter found. `--output json|yaml` writes the search object instead of the table; see [documents](../reference/documents.md#search).

## Inspect the selection

For a file:

```sh
uv run --locked --extra parquet lake-discover inspect /data/lake inventory.json \
  --path finance/actual.parquet --name actual --out actual.yaml
```

For a Hive hint, use the directory path as printed in the inventory, including its trailing slash (or `.` for the root):

```sh
uv run --locked --extra parquet lake-discover inspect /data/lake inventory.json \
  --path sales/ --name sales --out sales.yaml
```

Use a distinct logical name for each selection. A verified Hive finding includes every selected file and partition key; inspect checks all directories and file footers. If the result is `blocked` or `incomplete`, read its `reason` and run a fresh inspection after resolving the cause. The command exits with code 3 and writes the finding, but it contains no binding.

## Export verified findings

```sh
uv run --locked lake-discover export ossie actual.yaml sales.yaml \
  --model finance --out finance.ossie.yaml
```

Export is offline and all-or-nothing. It rejects unverified or conflicting findings. The model contains logical names, not source paths; retain the findings separately if you need the physical bindings. Outputs are never overwritten and cannot be placed inside a local source root.

See the [CLI reference](../reference/cli.md) for budgets, roots, exit codes, and output options.
