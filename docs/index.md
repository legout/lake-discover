# lake-discover

Find dataset boundaries in a local directory or S3-compatible object store, inspect selected Parquet metadata, and draft an Apache Ossie model. lake-discover is a read-only Python CLI and library: it observes names, markers, and schemas without interpreting their business meaning.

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

The inventory workflow supports `scan` or `find → inspect → export ossie`. It has been accepted locally and against a synthetic loopback MinIO; AWS, Azure, and GCS have not been assessed. See [the limits](explanation/discovery.md#scope-and-limits).

Inventories and findings can contain real paths and names. Do not publish them or credentials.
