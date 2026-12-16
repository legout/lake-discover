# lake-discover

A read-only Python CLI and library for finding dataset boundaries in local directories and S3-compatible object storage, checking selected Parquet sources by footer metadata, and drafting an Apache Ossie model. Names, markers, and schemas are observed, not interpreted.

Version 1 implements `scan` or `find` → `inspect` → `export ossie`. `find` lists a root once and filters the candidates by name and dataset format in a pure projection; the same pass can save the unfiltered inventory for inspection. It has been exercised locally and against synthetic loopback MinIO; AWS, Azure, and GCS have not been assessed. The package is not published to a package index.

## Get started

Python 3.12+ and [uv](https://docs.astral.sh/uv/) are required:

```sh
git clone https://github.com/legout/lake-discover.git
cd lake-discover
uv sync --locked --extra parquet
uv run --locked --extra parquet lake-discover --help
```

The optional `parquet` extra is required for `inspect`; scan, find and offline export work without it. Start with the [local Parquet tutorial](docs/tutorials/local-parquet.md).

## Progress

`scan`, `find` and `inspect` are silent unless you pass `--progress`: then phases, warnings and a final summary with counters go to stderr, never to stdout. In a terminal the optional `rich` extra (`uv sync --locked --extra rich`) draws one live line; in a pipe, or without the extra, you get plain lines without control characters. Progress shows counts only: no paths, URLs, keys or exceptions, no additional storage calls, and unchanged documents and exit codes.
## S3 credentials

An S3 root reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, optionally `AWS_SESSION_TOKEN`, from the process environment. `AWS_PROFILE` alone activates nothing. Direct credentials are accepted per call: `--access-key-id ID` with exactly one of `--secret-access-key SECRET` or `--secret-access-key-stdin`, plus an optional `--session-token`. Arguments can be seen in process lists and shell history; prefer the environment or stdin. Mixed or incomplete options exit with code 2 before any request. lake-discover never stores credentials, and inventories, findings, logs and diagnostics never contain keys, tokens or raw backend errors. See [connect to S3](docs/how-to/s3.md).

For AWS configuration files install the optional `aws` extra (`uv sync --locked --extra aws`). `--profile NAME` uses exactly that profile and its configured chain (source profiles, roles, SSO with an existing login, `credential_process`); a missing or broken profile never falls back to the default profile, environment keys or the machine identity. `--auth aws-chain` runs the AWS SDK's default chain instead, which includes `AWS_PROFILE`, web identity, container and instance-metadata credentials and may start processes or contact networks. Renewable credentials are refreshed before later accesses; a failed renewal ends the access, never anonymously. Storage itself always goes through obstore. See [connect to S3](docs/how-to/s3.md).

## Documentation

The [documentation website](https://legout.github.io/lake-discover/) will be available once published with GitHub Pages. The source pages are also available here:

- [How-to guides](docs/how-to/inspect-lake.md): inspect existing data and [connect to S3](docs/how-to/s3.md).
- Reference: [CLI](docs/reference/cli.md), [Python API](docs/reference/python.md), and [documents](docs/reference/documents.md).
- Explanation: [discovery and bindings](docs/explanation/discovery.md).
- [Build and publish the docs](docs/how-to/documentation.md) with Zensical and GitHub Pages.

The [specification](project/specs/2026-12-16-0001-parquet-to-ossie.md), [plan](project/plans/2026-12-16-0001-parquet-to-ossie.md), [terms](CONTEXT.md), and [storage decision](project/adr/0001-standalone-obstore.md) remain in the repository.

Inventories and findings can contain real paths and names. Do not publish them or credentials. Object names that carry a signed query are never written to a document; the affected prefix is reported incomplete.
