---
name: lake-discover
description: Discover datasets in a data lake and draft Apache Ossie models from their metadata with the read-only `lake-discover` CLI (scan, find, inspect, export ossie) for local directories and S3, Azure, OneLake and GCS roots. Use whenever someone wants to know what datasets, Parquet files, Hive layouts or Delta, Iceberg or DuckLake tables live under a path or bucket, to inspect a dataset's files and schema without reading rows, or to turn verified datasets into an Ossie model draft (Ossie-Modell, semantisches Modell) — also for "was liegt in diesem Bucket", "finde die Bestellungen im See" or "which tables are in s3://…". Not for querying or sampling row data.
---

# lake-discover

`lake-discover` reports what it observes under a root and never invents meaning: a candidate is not a table, a marker is not a valid table state, and a model draft is a logical name, not a path. Keep that honesty in what you tell the user.

## 1. Check the tool

```sh
lake-discover --version    # 0.3.1 or newer
```

Missing: `uv tool install "lake-discover[parquet,aws,azure,rich]==0.3.1"` (Python 3.12+; add `gcs` for `gs://` roots and `ducklake` for DuckLake catalogs). The extras matter per command: `parquet` for Parquet and Delta inspection, `aws` for `--profile` and `--auth aws-chain`, `azure` for `az://` and `onelake://`, `gcs` for `gs://`, `ducklake` for DuckLake. Iceberg inspection and `export` need none. Without the needed extra a command exits with code 1 and an installation hint. When you hand commands to someone who runs them themselves, name the extras those commands need.

## 2. List once: `scan` or `find`

```sh
lake-discover scan ROOT --format json --out inventory.json
lake-discover find ROOT --format parquet --name '*orders*' --progress --inventory-out inventory.json
```

- Use `scan` for the whole picture and `find` when the user names a dataset or a format. Both list the root exactly once; `find` only filters that one pass, so a name glob narrows the output, never the work.
- `--name` is a case-sensitive glob on the last path part without its slash: `sales` matches the Hive hint `sales/`. `--format` takes `parquet` (files, Hive hints, pure file groups), `delta` or `iceberg`; without it everything but pure containers matches.
- Roots: a local directory (a physical path without symbolic links; on macOS `/private/tmp/…`, not `/tmp/…`), `s3://bucket/prefix/`, `az://container/prefix/` with `--account NAME`, `onelake://workspace-guid/item-guid/Files/prefix/`, `gs://bucket/prefix/`.
- Output files must be new (nothing is overwritten) and outside a local root. `--progress` writes to stderr only.
- Large lakes: the default budget stops after 120 s (`--deadline`) or 1000 listing calls (`--max-calls`). Raise both deliberately and say so.

DuckLake is the exception: nothing is listed. `lake-discover find ROOT --format ducklake --catalog /lake/lake.ducklake --name orders` reads the catalog instead. A folder with `ducklake-<uuid>.parquet` or `-delete.parquet` file names is a `ducklake-marker` (unreleased): never select it or the files in it as loose Parquet. `inspect` blocks that with exit code 3 (or 2 for the marker itself) and the reason names `--as ducklake --catalog`; use the catalog, or ask the user where it is. Limits: partitioned tables show as `hive` in a scan and are only caught by `inspect`; files registered by hand under other names are not recognized; a strict older reader (0.3.1) refuses an inventory that holds the new kind.

## 3. Read the status before the candidates

Every document carries `status`, `reason`, `used` (calls and seconds) and `unvisited`. Exit code 3 means `incomplete` (a budget stop, a denied prefix, a skipped name) or a `blocked`/`incomplete` finding. An incomplete inventory is still written and its listed candidates can be inspected. Tell the user exactly what was not covered, and never call a partial scan complete.

| Exit code | Meaning |
| --- | --- |
| 0 | Complete scan or search (also with zero matches), verified finding, exported model |
| 3 | Incomplete scan or search, or a blocked, incomplete or sampled finding; the document was written |
| 2 | Invalid invocation, selection or export input; nothing was requested, no document |
| 1 | Missing extra, I/O failure or internal error; no document |

## 4. Inspect one exact selection

Take `path` from the inventory exactly as printed (Hive directories keep the trailing slash; the root is `.`) and give the selection a distinct logical `--name` (`[A-Za-z_][A-Za-z0-9_]{0,127}`):

```sh
lake-discover inspect ROOT inventory.json --path orders/ --name orders --out orders.yaml
lake-discover inspect ROOT inventory.json --path events/ --name events --as delta --out events.yaml
lake-discover inspect ROOT inventory.json --path t/ --name t --as iceberg --metadata-path metadata/v1.metadata.json --out t.yaml
lake-discover inspect ROOT inventory.json --path finance/ --name finance --as parquet-group --out finance.yaml
lake-discover inspect ROOT --as ducklake --catalog /lake/lake.ducklake --schema main --table orders --name orders --out orders.yaml
```

**Unreleased development state** (specs 0005 and 0006, not in the PyPI package 0.3.1): the group features below, `--files`, `--sample`, name families, `sampled` and column names kept as written need a checkout and `uv run --locked --extra parquet lake-discover …`. The published 0.3.1 refuses `--files` and `--sample` with exit code 2 and blocks names such as `487`: check `lake-discover inspect --help` for `--files`, and tell the user rather than working around it.

A folder with at least two direct Parquet files and no foreign entry (subfolder, `_SUCCESS`, CSV) is a `file-group` candidate with `format: parquet`; its `evidence` lists the name families. A family is a hint from the listing, not a selection, and a member cannot be inspected alone (exit code 2 with a new inventory). Select the group, all of it or by file name, and sample a large one first:

```sh
lake-discover inspect ROOT inventory.json --path raw/ --name raw --as parquet-group --files 'results_2*' --sample 20 --out sample.yaml
lake-discover inspect ROOT inventory.json --path raw/ --name raw --as parquet-group --files 'results_2*' --max-calls 30000 --deadline 3600 --out raw.yaml
```

`--files` is a case-sensitive glob on file names (at least two match), `--sample N` reads `N` files (2 to 1000) and only `--as parquet-group` takes either. A file of another type, a subfolder or a column type that differs between files blocks the group.

Repeat the root, endpoint and credential options of the scan: `inspect` re-lists the path and rechecks the selection instead of trusting its old status. A table needs its `--as` mode. Delta and Iceberg candidates are never loose Parquet files, so without the mode such a selection is refused.

| Finding `status` | What it means | What you do |
| --- | --- | --- |
| `verified` | `files`, `partition_keys` and `fields` are bound as observed; a table also carries its table id and version or snapshot | Export it |
| `blocked` | A marker, layout, name, format or schema conflict, or a feature outside the supported subset; the reason names the category | Report the reason; nothing can be exported, and a workaround is not allowed |
| `sampled` | Group only, `N` below the number `M` of selected files: `N` of `M` read and compatible, `sample: {read, of}`, no binding, exit 3 (`N` of `M` or more reads all and can be `verified`) | Show the schema as a preview of those files only; repeat without `--sample` and with `--max-calls` above three ranges per file (say so), and export only the `verified` result |
| `incomplete` | Access, a changed source, time or budget stopped the check | Fix the cause (permissions, `--deadline`, `--max-calls`, `--max-metadata-bytes`) and run a fresh inspection |

A group finding is the union schema of its files: `missing_in` counts the files without a column, `empty_in` the files where it is empty (all values null by the footer statistics, so its type is not counted: empty against typed is compatible and the column is `nullable`), and `unknown: true` marks a column empty in every file read, which has no type and makes the finding not exportable (the export names the column; `export ossie --unknown skip` leaves such a column out and names it in the dataset description, only when the user accepts a model without it, never by default). A `blocked` finding lists its type conflict in `conflicts: [{column, a: {type, file}, b: {type, file}}]`, and a footer without statistics that collides in type is `incomplete` (`statistics missing`); a group candidate lists `name_families: [{pattern, count, first}]`. Read these fields rather than parsing `reason` and `evidence`. An empty column is no reason to guess its type: report it. `INT32`/`INT64` without annotation and with `INTEGER(32|64,true)` are one type, not a conflict. A type conflict between a column with values and a string stays `blocked`; only when the user asks for it, add `--widen string` (a column that is one string and otherwise numbers or booleans becomes `String`, listed in `widened: [{column, from, to}]`, exported as `CAST("<name>" AS VARCHAR)`; numbers become text, every other type combination stays blocked, and strict older readers refuse the new keys). Never add it on your own. Column names stay as written (the export derives the Ossie identifier). Only metadata is read: three ranges per Parquet file, the Delta log, the Iceberg metadata and manifests, a private copy of the DuckLake catalog. Rows are never read, and the data files of a table are never opened.

## 5. Export verified findings, offline

```sh
lake-discover export ossie orders.yaml customers.yaml --model sales --out sales.ossie.yaml
```

Export validates every finding and is all-or-nothing: one unverified or conflicting finding and nothing is written. The model holds the logical dataset and source names and the fields with their Ossie datatypes, and no paths, partitions or descriptions. Keep the findings next to it: they are the physical record, and a consumer must still bind each logical source.

Only when the user asks for a model a consumer can read directly, add `--bind` (unreleased, spec 0009): each `source` becomes `read_parquet('<root>/<path>/<glob>')` for a Parquet file or group of a local path or an S3 prefix. Say before you run it that **the model then discloses the root** (a local path or `s3://bucket/prefix`, never an endpoint, profile or key) and that it is no snapshot (files added later that match the glob are read too). It refuses the whole export for every other kind or store, for a group finding from before this option (inspect it again), for glob characters, and for a column that is empty in a file of another type than the column; report that refusal, do not work around it, and never add `--bind` on your own.

Only when the user asks for DuckDB views (unreleased, spec 0011): `lake-discover export duckdb orders.yaml customers.yaml --out catalog.sql` writes one view per verified dataset over the exact file list of its finding, offline and without an extra. `--out catalog.duckdb` writes the same views into a database file and is **the one export that is not offline**: it reads the files' footers, and for S3 it contacts the store, so the user always names `--root` (also for a local root) and the connection options as for `inspect` (they must match the findings, `--connection-ref` included) and DuckDB's `httpfs` must already be installed (it is never downloaded). Say that before you run it. It supports Parquet files and groups, Hive layouts and unpartitioned Delta tables; for anything else, or any case DuckDB would read differently, it refuses the whole export: report that refusal. A view shows the checked state only (new files do not appear).

## Credentials

One mode per call, and the same mode for `scan`/`find` and `inspect`:

- Environment keys: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and an optional `AWS_SESSION_TOKEN`. `AWS_PROFILE` alone does nothing.
- `--profile NAME` (extra `aws`): exactly that profile's configured chain, never a fallback to the default profile or the machine identity, never an interactive login.
- `--auth aws-chain` (extra `aws`): the AWS SDK's default chain; it can start processes and contact services outside the store.
- Direct keys: `--access-key-id ID` with `--secret-access-key-stdin` or the secret argument. Arguments show up in process lists and shell history, so prefer the environment or stdin.
- `az://` and `onelake://` need `--auth azure-default` (`az://` also `--account NAME`); `gs://` needs `--auth gcp-adc`.

Never put keys or tokens on a command line you show the user, never print the environment, and never write credentials into an inventory, a note or a chat. `export ossie` and `export duckdb` to a `.sql` file need no credentials at all; a `.duckdb` file of S3 data needs the connection of the inspection.

## What you must not do

- Do not read the data with pandas, PyArrow, DuckDB or `aws s3 cp` to answer a schema question. The finding is the evidence, with the ranges and identity checks that make it trustworthy, and a quick read of a Delta or Iceberg directory can pick up obsolete files.
- Do not invent partition names for numeric directories, joins, keys or business meaning. A `hive` hint is a layout, not proof that the files belong together.
- Do not treat a name family as a selection, and do not present a `sampled` finding as the schema of the whole group: a sample describes only the files it read.
- Do not export a blocked, incomplete or sampled finding, and do not replace a blocked table by its loose Parquet files. Raise a budget when the cause is a budget; stop and report when the cause is a conflict. The finding with its reason is the deliverable: do not write a stub, placeholder or fallback model file to satisfy a request for a model, because a file that looks like a model will be taken for one.
- Inventories and findings carry real paths and names. Keep them local, summarize counts and statuses, and do not paste whole inventories into chats or issues.

## Report

1. Root and coverage: status, reason, unvisited prefixes, calls and time.
2. What was found: path, kind and status per candidate or match.
3. Per inspected dataset: status, bound files, partition keys, fields with their datatypes.
4. For an export: the model file, and the reminder that a consumer must bind the logical sources.
5. Everything blocked or incomplete, with the tool's reason and the next step that would resolve it.

Verify before you claim: the finding file exists with `status: verified`, the model file exists, and the exit codes match the table above.

## References

- [Support matrix and supported subsets](https://legout.github.io/lake-discover/reference/support/): which backend and format combination is verified, and where.
- [CLI reference](https://legout.github.io/lake-discover/reference/cli/): every option, the budgets, and the Delta, Iceberg and DuckLake subsets.
- [Documents and statuses](https://legout.github.io/lake-discover/reference/documents/): every field of an inventory, a search and a finding.
- Connection guides: [S3](https://legout.github.io/lake-discover/how-to/s3/), [Azure](https://legout.github.io/lake-discover/how-to/azure/), [OneLake](https://legout.github.io/lake-discover/how-to/onelake/), [GCS](https://legout.github.io/lake-discover/how-to/gcs/).
- [Python API](https://legout.github.io/lake-discover/reference/python/) when the work is embedded in Python: `scan`, `find`, `inspect` and export return the same documents.
