# lake-discover

Find dataset boundaries in a local directory or S3-compatible object store, inspect selected Parquet metadata, and draft an Apache Ossie model. lake-discover is a read-only Python CLI and library: it observes names, markers, and schemas without interpreting their business meaning.

## Choose a path

- **Learn:** [Discover a local Parquet file](tutorials/local-parquet.md), from a sample file to a model.
- **Get a task done:** [Inspect an existing lake](how-to/inspect-lake.md) or [connect to S3-compatible storage](how-to/s3.md).
- **Look up details:** [CLI](reference/cli.md), [Python API](reference/python.md), and [documents and statuses](reference/documents.md).
- **Understand the design:** [Discovery and bindings](explanation/discovery.md).

## Scope

Version 1 implements `scan → inspect → export ossie`. It has been accepted locally and against a synthetic loopback MinIO; AWS, Azure, and GCS have not been assessed. The package is not published to a package index. See [the limits](explanation/discovery.md#scope-and-limits).

Inventories and findings can contain real paths and names. Do not publish them or credentials.
