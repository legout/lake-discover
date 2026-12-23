# lake-discover

lake-discover finds dataset boundaries, inspects selected metadata and drafts Apache Ossie models. It is a read-only Python library and CLI: it reports what it observes without inventing business meanings or relationships.

## What it supports

Version 0.4.0 works with local directories, S3-compatible storage, Azure Blob and ADLS Gen2 through Blob, Microsoft Fabric OneLake's Files area, and Google Cloud Storage. It inspects Parquet files, Hive layouts, explicit Parquet groups and PyDala2 layouts. It can also bind supported subsets of Delta Lake, Apache Iceberg and DuckLake tables. Verified findings export to an Apache Ossie model (`export ossie`, optionally with an executable `read_parquet(…)` source through `--bind`) or to DuckDB views (`export duckdb`).

**Upgrading from 0.3.x.** Documents written by 0.4.0 carry new keys (`selection`, `empty_types`, `empty_in`, `unknown`, `conflicts`, `widened`, `sample`, `missing_in`, `name_families`) and a new inventory kind (`ducklake-marker`): a strict reader of 0.3.x refuses them. Findings and inventories of 0.3.x stay valid for 0.4.0, but a group finding of 0.3.x records neither `selection` nor `empty_types`: inspect it again before `export ossie --bind` (a bound export needs `selection`) and before a bound or DuckDB export of a column that is empty in some files (that needs `empty_types`). A column name outside `[A-Za-z_][A-Za-z0-9_]{0,127}` no longer blocks the finding; the Ossie identifier is derived at export. See the [changelog](https://github.com/legout/lake-discover/blob/main/CHANGELOG.md).

Support varies by format and backend. Cloud access has been tested with synthetic endpoints, not live services; DuckLake has been tested with synthetic catalogs, not catalogs created by the DuckLake extension. See the [storage and format support matrix](https://legout.github.io/lake-discover/reference/support/) for details and limitations.

## Install

With Python 3.12+ and [uv](https://docs.astral.sh/uv/), install the CLI with all extras:

```sh
uv tool install "lake-discover[parquet,aws,azure,gcs,ducklake,rich]==0.4.0"
lake-discover --version
```

To replace an earlier tool installation, add `--force`. To use the library in a Python project, use `uv add` instead. The [core package](https://pypi.org/project/lake-discover/) handles discovery and offline export; install only the extras you need. See [installation and extras](https://legout.github.io/lake-discover/#install-from-pypi).

## Find and inspect

```sh
lake-discover find s3://example-bucket/ --profile lab --format parquet \
  --name '*orders*' --progress --inventory-out scan.json
```

Replace the bucket and profile with your own. `find` lists the root once; the name filter narrows the results, not the listing. The saved inventory can be passed to `inspect`, and verified findings can be passed to `export ossie`. DuckLake uses an explicitly supplied catalog instead of an inventory. Follow the [local tutorial](https://legout.github.io/lake-discover/tutorials/local-parquet/) or the [inspection guide](https://legout.github.io/lake-discover/how-to/inspect-lake/) for complete examples.

A folder of Parquet files can be one group candidate; files with the same base name form a name family, which is a hint and not a selection. Inspect a large group in two steps: a sample first (`--as parquet-group --files 'results_2*' --sample 20`). With more than 20 matching files and compatible footers the finding is `sampled` (exit code 3, not exportable); a type conflict makes it `blocked` and a budget or time stop `incomplete`, both exit code 3. With 20 or fewer matching files all are read, and the finding can be `verified` (exit code 0) but is `blocked` or `incomplete` (exit code 3) on a conflict or a stop. Fewer than two matches fail the selection (`blocked`, exit code 3) without any footer check. Next come the complete check with a raised `--max-calls` (three ranges per file) and the export from the `verified` finding. See [a large folder](https://legout.github.io/lake-discover/how-to/inspect-lake/#a-large-folder-of-parquet-files).

`--progress` writes progress to stderr, leaving stdout for the result. The optional `rich` extra provides a live display in a terminal; otherwise progress is plain text.

## Credentials

S3 uses `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with an optional `AWS_SESSION_TOKEN`, unless another mode is explicitly selected. `AWS_PROFILE` alone does not activate a profile. With the `aws` extra, `--profile NAME` selects that profile and `--auth aws-chain` uses the SDK's default credential chain. lake-discover also accepts direct credentials; command-line arguments can appear in process lists and shell history, so prefer environment variables or `--secret-access-key-stdin`.

See the connection guides for [S3](https://legout.github.io/lake-discover/how-to/s3/), [Azure](https://legout.github.io/lake-discover/how-to/azure/), [OneLake](https://legout.github.io/lake-discover/how-to/onelake/) and [GCS](https://legout.github.io/lake-discover/how-to/gcs/). AWS chains and cloud credential providers may start processes or contact services outside the object store.

## Documentation

- [Tutorial](https://legout.github.io/lake-discover/tutorials/local-parquet/) and [how-to guides](https://legout.github.io/lake-discover/how-to/inspect-lake/)
- Reference: [CLI](https://legout.github.io/lake-discover/reference/cli/), [Python API](https://legout.github.io/lake-discover/reference/python/) and [documents](https://legout.github.io/lake-discover/reference/documents/)
- [Discovery and bindings](https://legout.github.io/lake-discover/explanation/discovery/)
- [Build and publish the docs](https://legout.github.io/lake-discover/how-to/documentation/)

Inventories and findings can contain sensitive paths and names. Keep them private, along with your credentials. Object names carrying a signed query are withheld and the affected prefix is reported as incomplete.
