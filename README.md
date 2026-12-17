# lake-discover

A read-only Python CLI and library for finding dataset boundaries in local directories and S3-compatible object storage, checking selected Parquet sources by footer metadata, and drafting an Apache Ossie model. Names, markers, and schemas are observed, not interpreted.

Use `scan` or `find --inventory-out` to save a version 1 inventory. Pass it to `inspect`, then use `export ossie` on verified findings. `find` filters by name and dataset format without a second scan. It has been exercised locally and against synthetic loopback MinIO; AWS, Azure, and GCS have not been assessed.

## What is supported?

Version 0.2.0 scans **local directories and S3-compatible storage**. It inspects **Parquet files and Hive-partitioned Parquet**. Delta Lake is detected by name and layout only in the release, while this repository can bind the current Delta state with `--as delta` (**unreleased**, `parquet` extra, a documented subset, verified against an independent reader on synthetic tables only), and an Iceberg snapshot that a confirmed metadata file names with `--as iceberg --metadata-path` (**unreleased**, no extra needed, a documented subset, likewise verified against an independent reader on synthetic tables only); DuckLake tables of an explicitly given local catalog with `find --format ducklake --catalog FILE` and `inspect --as ducklake --catalog FILE --schema S --table T` (**unreleased**, `ducklake` extra: the catalog is read read-only without the DuckLake extension, a documented subset, verified against synthetic catalogs written with the specification's own SQL only); the release detects Apache Iceberg by name and layout only. Azure Blob and ADLS Gen2 through Blob (`az://`, `azure` extra) exist in this repository but are **unreleased** and tested only against a synthetic endpoint; Microsoft Fabric OneLake (`onelake://`, Files area) is likewise unreleased; Google Cloud Storage (`gs://`, `gcs` extra) is unreleased too, with synthetic tests only.

[Compare storage backends, table formats and export support](docs/reference/support.md)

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

## Progress

With `--progress`, `scan`, `find` and `inspect` report progress separately from results: phases, warnings and a final summary with counters go to stderr, never to stdout. In a terminal the optional `rich` extra draws one live line; in a pipe, or without the extra, you get plain lines without control characters. Progress shows counts only: no paths, URLs, keys or exceptions, no additional storage calls, and unchanged documents and exit codes.

## S3 credentials

An S3 root reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, optionally `AWS_SESSION_TOKEN`, from the process environment. `AWS_PROFILE` alone activates nothing. Direct credentials are accepted per call: `--access-key-id ID` with exactly one of `--secret-access-key SECRET` or `--secret-access-key-stdin`, plus an optional `--session-token`. Arguments can be seen in process lists and shell history; prefer the environment or stdin. Mixed or incomplete options exit with code 2 before any request. lake-discover never stores credentials, and inventories, findings, logs and diagnostics never contain keys, tokens or raw backend errors. See [connect to S3](docs/how-to/s3.md).

For AWS configuration files install the optional `aws` extra. `--profile NAME` uses exactly that profile and its configured chain (source profiles, roles, SSO with an existing login, `credential_process`); a missing or broken profile never falls back to the default profile, environment keys or the machine identity. `--auth aws-chain` runs the AWS SDK's default chain instead, which includes `AWS_PROFILE`, web identity, container and instance-metadata credentials and may start processes or contact networks. Renewable credentials are refreshed before later accesses; a failed renewal ends the access, never anonymously. Storage itself always goes through obstore. See [connect to S3](docs/how-to/s3.md).

## Documentation

The [documentation website](https://legout.github.io/lake-discover/) is hosted on GitHub Pages. The source pages are also available here:

- [How-to guides](docs/how-to/inspect-lake.md): inspect existing data and [connect to S3](docs/how-to/s3.md).
- Reference: [CLI](docs/reference/cli.md), [Python API](docs/reference/python.md), and [documents](docs/reference/documents.md).
- Explanation: [discovery and bindings](docs/explanation/discovery.md).
- [Build and publish the docs](docs/how-to/documentation.md) with Zensical and GitHub Pages.

The [specification](project/specs/2026-12-16-0001-parquet-to-ossie.md), [plan](project/plans/2026-12-16-0001-parquet-to-ossie.md), [terms](CONTEXT.md), and [storage decision](project/adr/0001-standalone-obstore.md) remain in the repository.

Inventories and findings can contain real paths and names. Do not publish them or credentials. Object names that carry a signed query are never written to a document; the affected prefix is reported incomplete.
