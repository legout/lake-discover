# Command-line reference

The executable is `lake-discover`. In a checkout, prefix the examples with `uv run --locked`; add `--extra parquet` to the **uv** command for inspection. Run `lake-discover --help` or `lake-discover COMMAND --help` for the installed version.

```text
lake-discover [--version] scan ROOT [OPTIONS]
lake-discover [--version] find ROOT [OPTIONS]
lake-discover inspect ROOT INVENTORY --path PATH --name NAME [OPTIONS]
lake-discover export ossie FINDING [FINDING ...] --model NAME [--out FILE]
```

- **scan** lists one root and produces an inventory without reading object contents.
- **find** lists one root once and filters its candidates by name and dataset format. It needs no extra.
- **inspect** rechecks one selected Parquet file or Hive hint, then reads footer metadata. It requires the `parquet` extra.
- **export ossie** validates one or more verified findings and produces a model offline. It needs no extra.

The inventory and findings are local YAML or JSON files. See [documents and statuses](documents.md). Options are not abbreviated: `--secret=VALUE` would otherwise be reported by the parser with its value in the message.

## Output

| Option | Commands | Meaning |
| --- | --- | --- |
| `--out FILE` | all | New local file; default `-` writes to stdout. Existing files are never overwritten. |
| `--format yaml\|json` | scan, inspect | Output format; default `yaml`. Export writes YAML. |

For local roots, output paths must be outside the source root, including paths resolving through an alias. Export applies this restriction to every local root named in its findings, without accessing the source. A failed operation does not leave a partial output document.

## Search

`find` takes the same root, connection and limit options as `scan`. Its filter is applied to the one listing pass; nothing is listed again and no object is read.

| Option | Meaning |
| --- | --- |
| `--name GLOB` | Case-sensitive glob for the last path part without slash; for `.` the root name. |
| `--format parquet\|delta\|iceberg` | Dataset format to keep: a search filter, not an output format. Parquet means individual Parquet files and Hive hints; Delta and Iceberg include their weak markers. |
| `--output json\|yaml` | The search object as a document. Default: a table of path, kind and status with one coverage line. |
| `--inventory-out FILE` | Also save the complete unfiltered scan as a JSON inventory, from the same pass. |
| `--out FILE` | Output target for the table or document; default `-`. |

Both filters are validated before anything is listed: an empty name or an unknown format is exit code 2 with zero requests. Filters combine with AND. Without a format, every candidate except the pure containers `unknown`, `mixed` and `empty` is a match. Exit code 0 means the scan was complete, also with zero matches; an incomplete scan is exit code 3 even when the filter found matches. `--out` and `--inventory-out` must be distinct new files outside a local source root; both are checked before any work, and each file is written completely on its own. The search output is not an inventory; use `--inventory-out` when you want to inspect what you found.

## Selection and names

`INVENTORY` must be a version 1 inventory for the same root and connection options. `--path` is an exact root-relative file or Hive candidate from it; Hive directory paths end in `/`, except root `.`. A single Parquet file or Hive dataset is selected per inspection. File groups, Delta and Iceberg candidates are not selectable.

`--name` and `--model` match `[A-Za-z_][A-Za-z0-9_]{0,127}`. Dataset names must be unique ignoring case across findings; field names must be unique ignoring case within a dataset and must not collide with partition keys.

## Roots and connections

`ROOT` accepts a local directory (relative, absolute, or `file:///…`) or `s3://bucket[/prefix]`; `s3a://` is also accepted. Runtime local roots must not contain symbolic links, even a link followed by `..`. On macOS, use a physical path such as `/private/tmp/…` instead of `/tmp/…`. Saved roots are canonical; offline document validation is lexical and does not require the source to exist.

Other schemes, user information, queries, fragments, and encoded separators (`%2F`, `%5C`) are rejected. A child name that carries a signed query (presigned-URL or SAS parameters, or a name that is such a parameter) is never written to a document: the affected prefix is reported `incomplete` and none of its hints is selectable.

| Option | Meaning |
| --- | --- |
| `--connection-ref NAME` | Public label matching `[A-Za-z_][A-Za-z0-9_-]*`; recorded, never resolved or treated as a secret. |
| `--endpoint-url ORIGIN` | S3 only; bare HTTPS origin without user info, path, query, or fragment. An empty value is an error, never a silent fallback. |
| `--allow-http` | Allow a plain HTTP loopback endpoint for local tests. |
| `--region NAME` | S3 only; before `AWS_REGION`/`AWS_DEFAULT_REGION` and the SDK default. Never recorded; an empty value is an error. |
| `--access-key-id ID` | S3 only; direct credentials together with exactly one secret option. |
| `--secret-access-key SECRET` | S3 only; the secret as an argument. |
| `--secret-access-key-stdin` | S3 only; read the secret from stdin: one non-empty line, only its line ending is dropped, nothing else is trimmed. |
| `--session-token TOKEN` | S3 only; optional session token of the direct mode. |
| `--profile NAME` | S3 only; exactly this AWS profile and its configured chain; needs the `aws` extra. |
| `--auth aws-chain` | S3 only; the AWS SDK's default chain; needs the `aws` extra. |

S3 needs exactly one credential mode per call. Without a selection, only `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` with an optional `AWS_SESSION_TOKEN` from the environment are used; `AWS_PROFILE` alone activates nothing and there is no credential-provider fallback. The direct mode is `--access-key-id` with exactly one of `--secret-access-key` or `--secret-access-key-stdin`, plus an optional `--session-token`; it ignores the static environment keys entirely, also as a supplement. `--profile` binds the named profile and its configured chain only: a missing profile is exit code 2 before any store, a broken one is an error status in the result, and neither falls back to the default profile, environment keys or instance metadata. `--auth aws-chain` is the SDK's default chain including `AWS_PROFILE`, web identity, container and instance metadata; it may start processes and contact networks. Neither mode prompts: MFA and logins are refused with an error status. Renewable credentials are refreshed before later accesses within the time limits of that call. An AWS setting the SDK cannot read is exit code 2 with a safe message. The SDK's own warnings about a failed credential refresh carry raw error text and tracebacks; lake-discover reduces them to the exception class on the `botocore.credentials` logger without changing any level or handler. Credential, profile and region options are rejected for local roots. Mixed or incomplete options are exit code 2 before any store exists. Direct arguments can be seen in process lists and shell history: prefer the environment or stdin. No document, log or diagnostic contains keys, tokens or raw backend errors.

Region: `--region` before the profile's region before `AWS_REGION`/`AWS_DEFAULT_REGION` before the SDK default; a region is never recorded. Endpoint: `--endpoint-url` before the profile's `s3.endpoint_url` before the `s3.endpoint_url` of the `services` section the profile names before the profile's global `endpoint_url` before the services section's global one before the regional AWS endpoint. Only the public endpoint and the optional connection reference are recorded, never a profile name; `inspect` resolves again and refuses a deviation before any access.

`AWS_ENDPOINT_URL_S3` must be unset; `AWS_ENDPOINT`, `AWS_ENDPOINT_URL`, and `AWS_S3_EXPRESS` must be unset unless an explicit endpoint is supplied. See [S3 setup](../how-to/s3.md).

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

## Progress

| Option | Commands | Meaning |
| --- | --- | --- |
| `--progress` | scan, find, inspect | Progress and sanitized events on stderr only; stdout keeps carrying the document. |

Without the flag the commands are silent. With it, start, phase changes (listing levels, marker confirmations, the way to a selection, Hive enumeration, footers checked of a known file count), warnings about flagged candidates by status name, and a final summary with counters are written to stderr. A terminal with the optional `rich` extra shows one live line that ends when the command ends; a pipe, or a missing extra, gets plain lines without control characters. Only counts and status names appear, never paths, URLs, keys or exceptions; the final line names the status and counters only, the reason stays in the document. An abort closes the display and exits with 130 without a result; a partial result is reported as such, never as a success. No additional storage call is made and documents and exit codes are unchanged.

## Exit codes

| Code | Result |
| --- | --- |
| 0 | Complete inventory, complete search (also with zero matches), verified finding, or successful export. |
| 3 | Incomplete inventory or search, or blocked/incomplete finding was written. |
| 2 | Invalid invocation, document, selection, or export conflict. |
| 1 | Missing extra, I/O failure without a result, or internal error. |
| 130 | User abort. |

Codes 1, 2 and 130 produce no new result document. Diagnostics go to stderr; a document written to stdout is the only stdout payload.

## Migrating from the MVP

Version 0 inventories are rejected: scan again for version 1. Paths are now relative to the root, direct files are separate candidates, and a single `key=value` child is an inspectable `hive / uncertain` hint. The former store-based Python scan is replaced by `scan(root, …)`; supported backends are now local files and S3. Exit codes 3, 2, 1, and 130 are part of version 1.
