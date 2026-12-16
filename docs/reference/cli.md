# Command-line reference

The executable is `lake-discover`. In a checkout, prefix the examples with `uv run --locked`; add `--extra parquet` to the **uv** command for inspection. Run `lake-discover --help` or `lake-discover COMMAND --help` for the installed version.

```text
lake-discover [--version] scan ROOT [OPTIONS]
lake-discover inspect ROOT INVENTORY --path PATH --name NAME [OPTIONS]
lake-discover export ossie FINDING [FINDING ...] --model NAME [--out FILE]
```

- **scan** lists one root and produces an inventory without reading object contents.
- **inspect** rechecks one selected Parquet file or Hive hint, then reads footer metadata. It requires the `parquet` extra.
- **export ossie** validates one or more verified findings and produces a model offline. It needs no extra.

The inventory and findings are local YAML or JSON files. See [documents and statuses](documents.md).

## Output

| Option | Commands | Meaning |
| --- | --- | --- |
| `--out FILE` | all | New local file; default `-` writes to stdout. Existing files are never overwritten. |
| `--format yaml\|json` | scan, inspect | Output format; default `yaml`. Export writes YAML. |

For local roots, output paths must be outside the source root, including paths resolving through an alias. Export applies this restriction to every local root named in its findings, without accessing the source. A failed operation does not leave a partial output document.

## Selection and names

`INVENTORY` must be a version 1 inventory for the same root and connection options. `--path` is an exact root-relative file or Hive candidate from it; Hive directory paths end in `/`, except root `.`. A single Parquet file or Hive dataset is selected per inspection. File groups, Delta and Iceberg candidates are not selectable.

`--name` and `--model` match `[A-Za-z_][A-Za-z0-9_]{0,127}`. Dataset names must be unique ignoring case across findings; field names must be unique ignoring case within a dataset and must not collide with partition keys.

## Roots and connections

`ROOT` accepts a local directory (relative, absolute, or `file:///…`) or `s3://bucket[/prefix]`; `s3a://` is also accepted. Runtime local roots must not contain symbolic links, even a link followed by `..`. On macOS, use a physical path such as `/private/tmp/…` instead of `/tmp/…`. Saved roots are canonical; offline document validation is lexical and does not require the source to exist.

Other schemes, user information, queries, fragments, and encoded separators (`%2F`, `%5C`) are rejected.

| Option | Meaning |
| --- | --- |
| `--connection-ref NAME` | Public label matching `[A-Za-z_][A-Za-z0-9_-]*`; recorded, never resolved or treated as a secret. |
| `--endpoint-url ORIGIN` | S3 only; bare HTTPS origin without user info, path, query, or fragment. |
| `--allow-http` | Allow a plain HTTP loopback endpoint for local tests. |

S3 requires `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, optionally `AWS_SESSION_TOKEN`. There is no credential-provider fallback. `AWS_ENDPOINT_URL_S3` must be unset; `AWS_ENDPOINT`, `AWS_ENDPOINT_URL`, and `AWS_S3_EXPRESS` must be unset unless an explicit endpoint is supplied. See [S3 setup](../how-to/s3.md).

## Limits

These options apply to scan and inspect. They are validated before storage I/O.

| Option | Default | Meaning |
| --- | ---: | --- |
| `--max-calls` | 1000 | Maximum started storage operations, including failures and marker confirmations; integer ≥ 1. |
| `--max-depth` | 25 | Largest listed depth below the root, including marker directories; integer ≥ 0. |
| `--deadline` | 120 | Overall monotonic time budget in seconds; finite and > 0. |
| `--call-timeout` | 30 | Time in seconds per operation including its body, at most the remaining deadline; finite and > 0. |
| `--concurrency` | 8 | Maximum storage operations in flight; integer ≥ 1. |
| `--max-footer-bytes` | 16777216 | Inspect only: largest declared footer per file; integer ≥ 1. |

A logical call is not an HTTP request budget: one delimiter listing may paginate and retry internally. A wide listing holds its children in memory; these settings do not guarantee an HTTP-request count, cost, total time, or memory ceiling.

## Exit codes

| Code | Result |
| --- | --- |
| 0 | Complete inventory, verified finding, or successful export. |
| 3 | Incomplete inventory or blocked/incomplete finding was written. |
| 2 | Invalid invocation, document, selection, or export conflict. |
| 1 | Missing extra, I/O failure without a result, or internal error. |
| 130 | User abort. |

Codes 1, 2 and 130 produce no new result document. Diagnostics go to stderr; a document written to stdout is the only stdout payload.

## Migrating from the MVP

Version 0 inventories are rejected: scan again for version 1. Paths are now relative to the root, direct files are separate candidates, and a single `key=value` child is an inspectable `hive / uncertain` hint. The former store-based Python scan is replaced by `scan(root, …)`; supported backends are now local files and S3. Exit codes 3, 2, 1, and 130 are part of version 1.
