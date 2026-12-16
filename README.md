# lake-discover

A read-only Python CLI and library for finding dataset boundaries in local directories and S3-compatible object storage, checking selected Parquet sources by footer metadata, and drafting an Apache Ossie model. Names, markers, and schemas are observed, not interpreted.

Version 1 implements `scan → inspect → export ossie`. It has been exercised locally and against synthetic loopback MinIO; AWS, Azure, and GCS have not been assessed. The package is not published to a package index.

## Get started

Python 3.12+ and [uv](https://docs.astral.sh/uv/) are required:

```sh
git clone https://github.com/legout/lake-discover.git
cd lake-discover
uv sync --locked --extra parquet
uv run --locked --extra parquet lake-discover --help
```

The optional `parquet` extra is required for `inspect`; scan and offline export work without it. Start with the [local Parquet tutorial](docs/tutorials/local-parquet.md).

## Documentation

The [documentation website](https://legout.github.io/lake-discover/) will be available once published with GitHub Pages. The source pages are also available here:

- [How-to guides](docs/how-to/inspect-lake.md): inspect existing data and [connect to S3](docs/how-to/s3.md).
- Reference: [CLI](docs/reference/cli.md), [Python API](docs/reference/python.md), and [documents](docs/reference/documents.md).
- Explanation: [discovery and bindings](docs/explanation/discovery.md).
- [Build and publish the docs](docs/how-to/documentation.md) with Zensical and GitHub Pages.

The [specification](project/specs/2026-12-16-0001-parquet-to-ossie.md), [plan](project/plans/2026-12-16-0001-parquet-to-ossie.md), [terms](CONTEXT.md), and [storage decision](project/adr/0001-standalone-obstore.md) remain in the repository.

Inventories and findings can contain real paths and names. Do not publish them or credentials.
