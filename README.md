# lake-discover

A standalone, read-only Python CLI and library for finding dataset boundaries in local directories and S3-compatible object storage, checking selected Parquet sources by footer metadata only, and drafting an Apache Ossie model from that. It separates what a lake *looks like* from what the data *means*: names, markers and schemas are observed, never interpreted.

**Status: version 1 of `scan` → `inspect` → `export ossie`**, implemented against [specification 0001, revision 1](project/specs/2026-12-16-0001-parquet-to-ossie.md) and its [plan](project/plans/2026-12-16-0001-parquet-to-ossie.md). Accepted locally and on a synthetic loopback MinIO; no claim for AWS, Azure or GCS. The distribution name is provisional and nothing is published.

## Install

Python 3.12+ and [uv](https://docs.astral.sh/uv/):

```sh
uv sync --locked                    # core: scan and offline export (obstore, PyYAML)
uv sync --locked --extra parquet    # + inspect (optional PyArrow, Apache-2.0)
uv run --locked lake-discover --help
uv run --locked pytest              # named scenarios, in-process, no network
```

Only `inspect` needs the extra. Without it, `scan` and `export ossie` work and `inspect` stops before any storage access with the install hint (`uv sync --extra parquet`, or `pip install "lake-discover[parquet]"`) and exit code 1.

## Three independent steps

Under `/lake` lie `finance/actual.parquet`, `finance/budget.parquet` and `sales/year=2025/month=01/a.parquet`, `sales/year=2026/month=02/b.parquet`. Outputs go outside the source.

```sh
lake-discover scan /lake --format json --out inventory.json
lake-discover inspect /lake inventory.json --path finance/actual.parquet --name actual --out actual.yaml
lake-discover inspect /lake inventory.json --path sales/ --name sales --out sales.yaml
lake-discover export ossie actual.yaml sales.yaml --model finance --out finance.ossie.yaml
```

1. `scan` lists names only. Every file is its own candidate with a path relative to the root; `sales/` is a **hint**, not a confirmed file set.
2. Each `inspect` re-lists the way to exactly one selection and reads, per selected file, only the Parquet magic, the trailer and the declared footer. `actual.yaml` binds one file, `sales.yaml` exactly two. The footer of `budget.parquet` is never read. The inventory is not changed.
3. `export ossie` works offline from the findings alone. The model names the logical sources `actual` and `sales`; the findings stay the physical bindings, so a consumer must provide the logical sources itself.

A Hive selection is one dataset: `partition_keys` (in path order) and `files` (exact relative paths) in the finding are the binding, e.g. `partition_keys: [year, month]`, `files: [sales/year=2025/month=01/a.parquet, sales/year=2026/month=02/b.parquet]`. Values stay part of the path (`01`, not `1`).

The same in Python (plain dictionaries in and out, nothing written):

```python
inventory = await scan("/lake")
report = await inspect("/lake", inventory, path="sales/", name="sales")
model = export_ossie([report], model="finance")
```

Invalid arguments, documents or selections raise `ValueError`; a missing extra `ImportError`; cancellation propagates as `CancelledError` without orphaned storage work.

## What a scan produces

The inventory (YAML or JSON, the same object) is `version: 1`, `type: inventory`. Besides `root` (canonical absolute path or `s3://bucket/prefix/`), `connection` (`store: file|s3`, an optional public `ref`, the S3 `endpoint` as a bare origin), budgets and usage, it holds `candidates` sorted by path with the root first:

| `kind` | `status` | meaning |
| --- | --- | --- |
| `file` (`format: parquet` or `unknown`) | `candidate` | one direct file; the extension is a hint, not a content check |
| `file-group` | `candidate` | a prefix holding only files; the group itself is not selectable |
| `hive` (`partition_keys: [key]`) | `candidate` (≥ 2 `key=value` children with one key), `uncertain` (one child) | a partitioned layout; deeper levels are only checked by `inspect` |
| `delta` | `candidate` | `_delta_log/` with a `^[0-9]{20}\.json$` commit; only the log is listed |
| `delta-marker` | `blocked` | `_delta_log/` without a commit file; never a raw-file fallback |
| `iceberg` / `iceberg-marker` | `candidate` / `uncertain` | `*.metadata.json` found / a bare `metadata/` directory |
| `conflict` | `blocked` | Delta and Iceberg markers at one level |
| `numeric` | `uncertain` | numeric directories; no keys are invented |
| `mixed`, `unknown` | `candidate` | traversed; direct files become `file` candidates |
| `empty` | `uncertain` | empty and non-existent cannot be told apart by listing |
| `unknown` | `denied`, `not-found`, `error`, `incomplete` | the listing failed (HTTP 403, a confirmed 404, timeout or other error, budget end); never reported as empty |

An inventory is `complete` only when every needed listing finished and nothing is `unvisited`; otherwise `status: incomplete` with a `reason`. A blocked marker or an empty result alone does not make the run incomplete.

`scan` sends no object GET or HEAD. Local symlinks are never followed: they are not listed and the affected prefix is reported `incomplete`.

## What an inspection produces

A finding (`version: 1`, `type: inspection`) repeats `root`, `connection`, the selected `path`, `kind` and `name`, the budgets, `used` (`calls`, `elapsed_s`, `range_bytes` = sum of requested range lengths) and:

- `verified`: `partition_keys` in path order, `files` in path order, `fields` in footer order as `{name, physical, logical, nullable, datatype}` (physical type incl. fixed width, logical type in Parquet notation or `null`, Ossie datatype).
- `blocked`: a proven marker, layout, name, format or schema conflict. `incomplete`: missing access or source, changed source, wrong response range, timeout or budget end. Both carry a safe `reason` and **no** binding (`files`, `partition_keys`, `fields` are empty) — the first hindering observation ends the check, and a re-check starts fresh.

Before anything is read, the way from the root is listed again under the scan rules: any table evidence that appeared since the scan blocks — a `_delta_log/` or `metadata/` directory, both at once, a direct `*.metadata.json`, or a Delta log beside an Iceberg hint (`conflict`) — whether or not a confirmation would be needed. A vanished or renamed source makes the check incomplete, and the saved status is never trusted. For a Hive selection every directory is listed and checked first; only then is each file's footer read, and all footers must agree in name, physical type, logical type incl. parameters and nullability. Nested, repeated or unmappable columns, names outside the Ossie identifier alphabet `[A-Za-z_][A-Za-z0-9_]{0,127}` (such as `amount-usd`) and names that collide with each other or with a partition key block the selection; such a file never verifies, and a blocked reason never quotes a column or file name outside that alphabet (a signed URL used as a name is withheld).

Per file exactly three ranged GETs are issued: `[0,4)` for `PAR1`, `[N-8,N)` for the trailer, then `[N-8-L,N-8)` for the declared footer length `L` (bounded by `--max-footer-bytes`). Every response must report the identity the listing gave (size, ETag, modification time, version), the requested range and its exact length, and the per-call timeout covers the body; a changed, vanished or wrongly answered source is `incomplete`, never `blocked`. No full object is ever requested, no rows, statistics or free metadata are stored, and there is no fallback when a server ignores `Range`. S3 listings report modification times to the millisecond where a GET response has whole seconds, so a same-size, same-ETag rewrite within one second is not observable on S3 (local ETags encode nanoseconds).

## Export

`export ossie FINDING… --model NAME` reads one or more verified findings and writes a model for Ossie `0.3.0.dev0`: one dataset per finding with `name = source` = the logical name and one field per physical column, `expression.sql` the double-quoted column name. No paths, partitions, credentials, keys, relationships or descriptions. Dataset names are unique ignoring case, as are field names per dataset; any invalid finding, an unverified one or a conflict fails the **whole** export without a partial model. Export needs neither storage access nor the `parquet` extra and never looks at the saved roots (no `stat` or path resolution of the lake); its target is refused when its lexical or resolved path lies inside a local root a finding names, which also covers an alias directory pointing into the lake. Findings are validated strictly and lexically before export (no filesystem access): suffix and format, budgets, connection values, canonical roots, `.parquet` bindings and Parquet type compatibility (e.g. `DATE` only on `INT32`, `INTEGER(8,true)`/`INTEGER(16,false)`/`INTEGER(32,…)` on `INT32`, `INTEGER(64,…)` on `INT64`, `TIME` units against the physical type, and decimal precision within what the physical width can carry — 9 for `INT32`, 18 for `INT64`, 14 for `FIXED_LEN_BYTE_ARRAY(6)`, 76 for 32 bytes, uncapped for `BYTE_ARRAY`, so a wider `DECIMAL(40,2)` on 17 bytes is valid while `DECIMAL(38,2)` on 6 bytes is not); both types must be written in exact Parquet notation, so a tampered `DECIMAL(12,2,3)` or `FIXED_LEN_BYTE_ARRAY(6` is rejected.

## Roots, connections and limits

| argument | meaning |
| --- | --- |
| `ROOT` | a local directory (absolute or relative, also `file:///…`) or `s3://bucket[/prefix]` (`s3a://` accepted); other schemes, user info, query, fragment and encoded separators (`%2F`, `%5C`, checked on the raw text, never decoded) are rejected. At run time a local root must not contain symbolic links, including one followed by `..` (`link/../sales` is rejected before any normalization hides the link) — on macOS pass the real path, `/private/tmp/…` instead of `/tmp/…`; a trailing slash on a directory root is accepted while the stored root stays canonical; saved inventories and findings are checked lexically and stay valid offline even when the lake has since moved |
| `--connection-ref NAME` | a public name to record (`[A-Za-z_][A-Za-z0-9_-]*`); it is never resolved and never a secret |
| `--endpoint-url ORIGIN` | S3 only: an HTTPS origin, or plain HTTP for loopback with `--allow-http`; no path, query, fragment or user info |
| `--max-calls` (1000), `--max-depth` (25), `--deadline` (120 s), `--call-timeout` (30 s), `--concurrency` (8) | started storage operations incl. failures, confirmations and range reads; largest listed depth; monotone overall and per-operation time incl. the body; operations in flight. `inspect` adds `--max-footer-bytes` (16777216). Checked before any I/O |
| `--format yaml\|json`, `--out FILE` | YAML by default; stdout or a **new** file outside the local source; existing files are never overwritten and a failed run leaves no partial document |

S3 credentials come only from the environment at run time; there are no credential arguments. An S3 root requires `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (optionally `AWS_SESSION_TOKEN`) in the environment and passes exactly those to the store as static credentials: there is no fallback to the instance-metadata service, web identity or container credentials. The endpoint in use is exactly the one given: the run refuses to start when `AWS_ENDPOINT_URL_S3` is set (object_store lets it override even an explicit endpoint) or when `AWS_ENDPOINT`, `AWS_ENDPOINT_URL` or `AWS_S3_EXPRESS` is set without `--endpoint-url`. Diagnostics never echo argument values or document keys.

Exit codes: **0** `complete`, `verified` or a successful export; **3** an `incomplete` inventory or a `blocked`/`incomplete` finding was written; **2** invalid invocation, input document, selection or export conflict; **1** missing extra, I/O error without a result, internal error; **130** user abort. With 1, 2 and 130 no new result is written.

`--max-calls` counts logical operations, not HTTP requests: one delimiter listing is 1..N requests (internal pagination, invisible retries of up to 10 and 180 s that only `--call-timeout` bounds). On MinIO a prefix with 1100 children cost 2 requests inside one call. No HTTP, cost, total time or memory guarantee; a wide listing holds all its children in memory. At most `--concurrency` storage jobs are scheduled at once, never one per listed child; within a level all listings are admitted in path order and the marker confirmations follow, so the last affordable call goes to the same prefix whatever the response timings. `range_bytes` counts only admitted ranges.

### Migrating from the MVP

- Inventories are `version: 1`; a version 0 document is rejected with the hint to scan again — v0 lost file names and reliable relative paths.
- Paths are relative to the **root** (`.` is the root), no longer to a store prefix; files appear as `file` candidates; a single `key=value` child is a `hive / uncertain` hint.
- The store-based Python function of the MVP is gone; `scan(root, …)` takes the same root as the CLI.
- Exit codes 3/2/1/130 are new. Backends are narrower: local files and S3 only (the MVP also opened other URLs unchecked).
- The earlier examples (`scan /data/lake/root`, `scan s3://my-bucket/root/ --out inventory.json --format json`, a MinIO `--endpoint-url … --allow-http`) keep working with new output paths.

### What is proven, and what is not

- **Local and synthetic MinIO** (Python 3.12 and 3.14, obstore 0.12.1, PyArrow 26.0.1): the Z2 lake above yields 10 and 50, never 910; the scan issues only `ListObjectsV2`; an inspection issues only 206 range requests for the selected files; the model exported after the store was switched off equals the local one; the lake is unchanged (keys, sizes, ETags compared before and after). `tests/s3_acceptance.py` reproduces this against a disposable container.
- **Ossie**: emitted YAML was accepted by the pinned validator and SDK at revision `225f0d1b666db3e32137b899aff8777097f5d960`; removing `expression` or naming an unknown datatype is rejected by the validator. The validator alone accepts `sales` beside `Sales`; that conflict is caught here before export. Logical validity is no proof of an executable binding.
- **Not assessed**: AWS, Azure, GCS, OneLake; versioned buckets, IAM-level denials (403 was injected by a relay), Unicode keys beyond YAML round-trips, proxy environments. Delta commit names are 20-digit only; Iceberg v1 layouts without `metadata/` are not recognised beyond direct `*.metadata.json`; a plain `metadata/` directory proves nothing.
- **Acceptance driver** (`tests/s3_acceptance.py`): the relay that logs every request is stopped before the export, which must still succeed; the logged `Range` headers must equal the three intervals derived from the fixture bytes; an S3 root `s3://lake/p/` is listed with its prefix exactly once beside a decoy `p/p/`; an independent reader that opens only the bound files sums 10 and 50.
- **Known limits**: a source change is caught through size, ETag, version and modification time at the precision a GET response carries (whole seconds on S3); a Hive dataset is a layout observation, not proof that the files belong together; a single `key=value` child stays an `uncertain` hint that is still inspectable.

Handoff (lokal) · [Terms](CONTEXT.md) · [Storage decision](project/adr/0001-standalone-obstore.md) · Listing measurements (lokal) · Ossie pre-study (lokal)

Inventories contain real names and are not for publication; keep them and credentials out of version control.
