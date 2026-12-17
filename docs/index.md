# lake-discover

Find dataset boundaries in a local directory or S3-compatible object store, inspect selected Parquet metadata, and draft an Apache Ossie model. lake-discover is a read-only Python CLI and library: it observes names, markers, and schemas without interpreting their business meaning.

## What is supported?

Version 0.2.0 scans **local directories and S3-compatible storage**. It inspects **Parquet files and Hive-partitioned Parquet**. Delta Lake is detected by name and layout only in the release, while this repository can bind the current Delta state with `--as delta` (**unreleased**, `parquet` extra, a documented subset), an Iceberg snapshot that a confirmed metadata file names with `--as iceberg --metadata-path` (**unreleased**, no extra needed, a documented subset), and the tables of an explicitly given local DuckLake catalog with `--format ducklake --catalog FILE` and `--as ducklake` (**unreleased**, `ducklake` extra, a documented subset); the release detects Apache Iceberg by name and layout only. Azure Blob and ADLS Gen2 through Blob are **unreleased** (repository only, synthetic tests); Microsoft Fabric OneLake is **unreleased** as well; Google Cloud Storage is **unreleased** as well (synthetic tests only).

[Compare storage backends, table formats and export support](reference/support.md)

## Install from PyPI

Use Python 3.12+ and [uv](https://docs.astral.sh/uv/). For the CLI with all extras:

```sh
uv tool install "lake-discover[parquet,aws,rich]==0.2.0"
lake-discover --version
```

To replace an earlier Git-based tool installation, add `--force`. For use from Python, run `uv add "lake-discover[parquet,aws,rich]"` in your project instead. The [core package](https://pypi.org/project/lake-discover/) supports listing and offline export. Add `parquet` for inspection, `aws` for profiles and the SDK credential chain, and `rich` for interactive progress.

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

In lake-discover 0.2.0, use `scan` or `find --inventory-out` to save a version 1 inventory. Pass the inventory to `inspect`, then pass verified findings to `export ossie`. It has been accepted locally and against a synthetic loopback MinIO; AWS, Azure, and GCS have not been assessed. See [the limits](explanation/discovery.md#scope-and-limits).

Inventories and findings can contain real paths and names. Do not publish them or credentials.
