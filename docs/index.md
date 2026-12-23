# lake-discover

Find dataset boundaries, inspect metadata and draft an Apache Ossie model with the read-only lake-discover CLI and Python library.

## What is supported?

Version 0.4.0 supports local, S3-compatible, Azure Blob, OneLake and Google Cloud Storage roots. It inspects Parquet and Hive layouts, explicit Parquet groups, PyDala2 layouts, and supported subsets of Delta Lake, Iceberg and DuckLake.

Cloud backends have been exercised with synthetic endpoints, not live services. DuckLake has been tested with synthetic catalogs, not catalogs created by the extension. See the support matrix for details.

[Compare storage backends, table formats and export support](reference/support.md)

## Install from PyPI

Use Python 3.12+ and [uv](https://docs.astral.sh/uv/). For the CLI with all extras:

```sh
uv tool install "lake-discover[parquet,aws,azure,gcs,ducklake,rich]==0.4.0"
lake-discover --version
```

To replace an earlier Git-based tool installation, add `--force`. For use from Python, run `uv add "lake-discover[parquet,aws,azure,gcs,ducklake,rich]"` in your project instead. The [core package](https://pypi.org/project/lake-discover/) supports listing and offline export. Add `parquet` for Parquet and Delta inspection, `aws` for AWS profiles and the SDK credential chain, `azure` for Azure and OneLake, `gcs` for Google Cloud Storage, `ducklake` for DuckLake catalogs, and `rich` for interactive progress.

```sh
lake-discover find s3://example-bucket/ --profile lab --format parquet \
  --name '*orders*' --progress --inventory-out scan.json
```

Replace the example bucket and profile with your own. The name filter limits results, not the scope of the listing.

## Choose a path

- **Learn:** [Discover a local Parquet file](tutorials/local-parquet.md), from a sample file to a model.
- **Get a task done:** [Inspect an existing lake](how-to/inspect-lake.md) or [connect to S3-compatible storage](how-to/s3.md).
- **Look up details:** [CLI](reference/cli.md), [Python API](reference/python.md), and [documents and statuses](reference/documents.md).
- **Understand the design:** [Discovery and bindings](explanation/discovery.md).

## Scope

In lake-discover 0.4.0, use `scan` or `find --inventory-out` to save a version 1 inventory. Pass the inventory to `inspect`, then pass verified findings to `export ossie` or `export duckdb`. Local files and synthetic loopback storage have been exercised; live cloud services have not. See [the limits](explanation/discovery.md#scope-and-limits).

Inventories and findings can contain real paths and names. Do not publish them or credentials.
