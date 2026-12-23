# Command-line reference

The executable is `lake-discover`. In a checkout, prefix the examples with `uv run --locked`; add `--extra parquet` to the **uv** command for inspection. Run `lake-discover --help` or `lake-discover COMMAND --help` for the installed version.

```text
lake-discover --version
lake-discover scan ROOT [OPTIONS]
lake-discover find ROOT [OPTIONS]
lake-discover inspect ROOT [INVENTORY] --name NAME [--path PATH | --as ducklake --catalog FILE --schema NAME --table NAME] [OPTIONS]
lake-discover export ossie FINDING [FINDING ...] --model NAME [--unknown error|skip] [--bind] [--out FILE]
lake-discover export duckdb FINDING [FINDING ...] --out TARGET.sql|TARGET.duckdb|- [--unknown error|skip] [--root ROOT CONNECTION-OPTIONS] [--deadline S] [--call-timeout S]
```

- **scan** lists one root and produces an inventory without reading object contents.
- **find** lists one root once and filters its candidates by name and dataset format; with `--format ducklake --catalog FILE` it reads a local DuckLake catalog instead and lists the root never. It needs no extra, except the `ducklake` extra for a DuckLake search.
- **inspect** rechecks one selected Parquet file or Hive hint, then reads footer metadata. It requires the `parquet` extra, except for Iceberg (no extra) and DuckLake (`ducklake` extra).
- **export ossie** validates one or more verified findings and produces a model offline. It needs no extra. A column that is empty in every file read has no type (`unknown: true`): by default (`--unknown error`) the export refuses and names it with exit code 2; `--unknown skip` leaves the column out and names it in the dataset description (`Left out, empty in every file read (type undetermined): …`), the rest of the model is unchanged. A dataset without any typed column is refused either way. With `--bind` (unreleased, spec 0009 B1 to B4) each dataset's `source` is not the logical name but `read_parquet('<root>/<path>/<glob>')`, so that a consumer can read the files; the model then **discloses the root**, a local path or `s3://bucket/prefix` (never an endpoint, profile, region or key), to everyone who gets the model. Only a Parquet file (its path) and a Parquet group (`*.parquet` for the whole group, otherwise the `--files` glob it was selected with) bind; the whole export is refused, exit code 2 and no output, for a Hive, PyDala, Delta, Iceberg or DuckLake finding, for a root that is not a local path or an S3 prefix (`az://`, `onelake://`, `gs://`), for a group finding of an older release (it does not record its selection: inspect again), for a root or path with a `*`, `?`, `[` or `]` (a backslash too, for a group; in S3 also `#`), for a glob DuckDB would read differently than the check did, for a file of the finding the glob does not match, and for a column DuckDB reads otherwise than the finding names it (a DECIMAL above 38 digits) or that is empty in some file whose type differs from the column type or, beside a string, is a UUID, a JSON or an unannotated binary (see [documents](documents.md#recorded-types-of-empty-files-and-the-bound-source)). Without `--bind` the output is exactly what it was. The binding is not a snapshot: files added later that match the glob are read too and were never checked.
- **export duckdb** (unreleased, spec 0011) writes one view per verified dataset over the **exact file list** of its finding (never a glob), read with `union_by_name=true`, widened columns as `CAST(… AS VARCHAR)`, and a Hive layout with `hive_partitioning=true` and its partition keys as text (also columns of the view). Supported: a Parquet file, a Parquet group, a Hive layout (`hive`) and an unpartitioned Delta table, on a local root or an S3 prefix. The whole export is refused (exit 2, no output) for a finding that is not `verified`, a name given twice (ignoring case), a dataset without a typed column, a column empty in every file read (`--unknown skip` leaves it out and names it in a comment, or on stderr for a `.duckdb`), a partitioned Delta table, PyDala, Iceberg or DuckLake (they map columns by field id: a renamed column would silently be `NULL`), a root that is neither local nor S3, `*`, `?` or `[` in the root, a path, a partition folder or a file name (in S3 also `#`), a `name=value` folder above a Hive dataset that is named like a column or partition key (DuckDB would read it instead), two partition keys that differ only in letter case, a backslash in the root, path or folders of a Hive layout (DuckDB would read another key value), and a column DuckDB would not read as the finding names it (the same rule as `--bind`: a large `INT64` beside an empty `DOUBLE`). A view describes the checked state: files added later do not appear, a changed one changes it, a deleted one makes it fail.
  - `TARGET.sql` (or `--out -`, on stdout) is **offline** and needs no extra: the script holds the findings' paths (S3: `s3://bucket/…`) and, for S3, a comment that the one who runs it creates the secret; never an endpoint, profile or key.
  - `TARGET.duckdb` is **the one export that is not offline**: creating a view reads the footers of its files, and for S3 contacts the store. It needs the extra with DuckDB (`ducklake`). You name the root and connection as for `inspect` (`--root ROOT` with `--endpoint-url`, `--allow-http`, `--region`, `--profile`, `--auth aws-chain` or the credential options), and `--root` is **always required** for a `.duckdb` file, local roots too: root and the whole connection (store, `--connection-ref`, endpoint) must be those of every finding, as `inspect` compares them, and a local file or folder of a finding that is a symbolic link by now is refused before anything is read. The file holds only the views; the secret exists in memory only (`allow_persistent_secrets` is false) and always carries a region (`--region`, the profile's, `AWS_REGION`, `AWS_DEFAULT_REGION`, else `us-east-1`), `httpfs` is never installed or downloaded (a missing one is reported with `INSTALL httpfs` for you to run), every message is cleaned of key id, secret, token and endpoint, and the work, credential resolution included, runs under `--deadline` (default 120) and `--call-timeout` (default 30): DuckDB is interrupted at the limit, the time is read again after every statement and before the file is put in place, and nothing is written when a limit was exceeded. The file is built beside the target and put in place only when complete; the target is never overwritten (an existing `<target>.wal` is refused too, DuckDB would replay it) and lies outside every local root, compared by identity for a `.duckdb` file (it reads the lake anyway) and, for a `.sql` script, which never looks at the lake, by name ignoring letter case (another spelling of the root on a case-insensitive file system is refused); a `.sql` file is likewise written completely beside the target and linked into place; the temporary file and its log are always removed. It is only checked with the DuckDB major version that wrote it. Without `.duckdb` these options are refused (exit 2), also with the value `0`. Exit 1 for a missing extra or `httpfs`, a DuckDB failure or a spent budget.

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
| `--format parquet\|delta\|iceberg\|ducklake` | Dataset format to keep: a search filter, not an output format. Parquet means individual Parquet files, Hive hints and pure Parquet groups (the candidates with `format: parquet`, shown as one row; see [Explicit Parquet groups](#explicit-parquet-groups)); Delta and Iceberg include their weak markers. `ducklake` searches a local catalog instead of scanning; see [DuckLake tables](#ducklake-tables). |
| `--output json\|yaml` | The search object as a document. Default: a table of path, kind and status with one coverage line; a pure Parquet group adds a `group` column with its number of files and its name families. |
| `--catalog FILE` | DuckLake only, required with `--format ducklake`: a local DuckDB catalog file. The root is not listed; the matches carry `schema` and `table` and their `path` is the table's data directory below the root. |
| `--max-metadata-bytes N` | DuckLake search only: largest catalog file (write-ahead log included) that is opened; default 67108864. |
| `--inventory-out FILE` | Also save the unfiltered scan, including any coverage gaps, as a JSON inventory, from the same pass. Not available for a DuckLake search. |
| `--out FILE` | Output target for the table or document; default `-`. |

Both filters are validated before anything is listed: an empty name or an unknown format is exit code 2 with zero requests. `--format ducklake` and `--catalog` need each other, and `--inventory-out` and `--max-metadata-bytes` are refused without them: exit code 2 before the catalog is opened. In a DuckLake search `--name` is a glob for the table name. `--name` matches only the path of a candidate, never a name family: `--name 'results_*'` does not find the group whose files carry that name. Filters combine with AND. Without a format, every candidate except the pure containers `unknown`, `mixed` and `empty` is a match. Exit code 0 means the scan was complete, also with zero matches; an incomplete scan is exit code 3 even when the filter found matches. `--out` and `--inventory-out` must be distinct new files outside a local source root; both are checked before any work, and each file is written completely on its own. The search output is not an inventory; use `--inventory-out` when you want to inspect what you found.

## Selection and names

`INVENTORY` must be a version 1 inventory for the same root and connection options. `--path` is an exact root-relative file or Hive candidate from it; Hive directory paths end in `/`, except root `.`. A single Parquet file or Hive dataset is selected per inspection. `--as parquet-group` and `--as pydala` select file groups and PyDala layouts (a member of a name family is never selected on its own, and `--files` and `--sample` narrow or sample a `parquet-group` selection, unreleased development state that 0.3.1 does not have; see [Explicit Parquet groups](#explicit-parquet-groups)), `--as delta` selects a Delta candidate; `--as iceberg` with `--metadata-path` selects an Iceberg one. A DuckLake table is selected without an inventory and without `--path`: `--as ducklake` with `--catalog FILE`, `--schema NAME` and `--table NAME` (see below).

`--name` and `--model` match `[A-Za-z_][A-Za-z0-9_]{0,127}`. Dataset names must be unique ignoring case across findings; field names must be unique ignoring case within a dataset and must not collide with partition keys.

## Roots and connections

`ROOT` accepts a local directory (relative, absolute, or `file:///…`) or `s3://bucket[/prefix]`; `s3a://` is also accepted. Runtime local roots must not contain symbolic links, even a link followed by `..`. On macOS, use a physical path such as `/private/tmp/…` instead of `/tmp/…`. Saved roots are canonical; offline document validation is lexical and does not require the source to exist.

Other schemes, user information, queries, fragments, and encoded separators (`%2F`, `%5C`) are rejected. A child name that carries a signed query (presigned-URL or SAS parameters, or a name that is such a parameter) is never written to a document: the affected prefix is reported `incomplete` and none of its hints is selectable.

| Option | Meaning |
| --- | --- |
| `--connection-ref NAME` | Public label matching `[A-Za-z_][A-Za-z0-9_-]*`; recorded, never resolved or treated as a secret. |
| `--endpoint-url ORIGIN` | S3 only (never `az://`); bare HTTPS origin without user info, path, query, or fragment. An empty value is an error, never a silent fallback. |
| `--allow-http` | S3 only: allow a plain HTTP loopback endpoint for local tests. |
| `--region NAME` | S3 only; before `AWS_REGION`/`AWS_DEFAULT_REGION` and the SDK default. Never recorded; an empty value is an error. |
| `--access-key-id ID` | S3 only; direct credentials together with exactly one secret option. |
| `--secret-access-key SECRET` | S3 only; the secret as an argument. |
| `--secret-access-key-stdin` | S3 only; read the secret from stdin: one non-empty line, only its line ending is dropped, nothing else is trimmed. |
| `--session-token TOKEN` | S3 only; optional session token of the direct mode. |
| `--profile NAME` | S3 only; exactly this AWS profile and its configured chain; needs the `aws` extra. |
| `--auth aws-chain` | S3 only; the AWS SDK's default chain; needs the `aws` extra. |
| `--auth gcp-adc` | `gs://` roots only, and required for them; Google's application default credentials with the read-only storage scope; needs the `gcs` extra. May start processes and contact networks outside the store. |
| `--auth azure-default` | `az://` and `onelake://` roots only, and required for them; Azure's `DefaultAzureCredential` bearer token for `https://storage.azure.com/.default`; needs the `azure` extra. May start processes and contact networks outside the store. |
| `--account NAME` | `az://` roots only, and required for them; the storage account (3-24 lowercase letters or digits). Public: recorded in the root as `az://account/container/prefix/`. |

S3 needs exactly one credential mode per call. Without a selection, only `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` with an optional `AWS_SESSION_TOKEN` from the environment are used; `AWS_PROFILE` alone activates nothing and there is no credential-provider fallback. The direct mode is `--access-key-id` with exactly one of `--secret-access-key` or `--secret-access-key-stdin`, plus an optional `--session-token`; it ignores the static environment keys entirely, also as a supplement. `--profile` binds the named profile and its configured chain only: a missing profile is exit code 2 before any store, a broken one is an error status in the result, and neither falls back to the default profile, environment keys or instance metadata. `--auth aws-chain` is the SDK's default chain including `AWS_PROFILE`, web identity, container and instance metadata; it may start processes and contact networks. Neither mode prompts: MFA and logins are refused with an error status. Renewable credentials are refreshed before later accesses within the time limits of that call. An AWS setting the SDK cannot read is exit code 2 with a safe message. The SDK's own warnings about a failed credential refresh carry raw error text and tracebacks; lake-discover reduces them to the exception class on the `botocore.credentials` logger without changing any level or handler. Credential, profile and region options are rejected for local roots. Mixed or incomplete options are exit code 2 before any store exists. Direct arguments can be seen in process lists and shell history: prefer the environment or stdin. No document, log or diagnostic contains keys, tokens or raw backend errors.

Region: `--region` before the profile's region before `AWS_REGION`/`AWS_DEFAULT_REGION` before the SDK default; a region is never recorded. Endpoint: `--endpoint-url` before the profile's `s3.endpoint_url` before the `s3.endpoint_url` of the `services` section the profile names before the profile's global `endpoint_url` before the services section's global one before the regional AWS endpoint. Only the public endpoint and the optional connection reference are recorded, never a profile name; `inspect` resolves again and refuses a deviation before any access.

`AWS_ENDPOINT_URL_S3` must be unset; `AWS_ENDPOINT`, `AWS_ENDPOINT_URL`, and `AWS_S3_EXPRESS` must be unset unless an explicit endpoint is supplied. See [S3 setup](../how-to/s3.md).

## Limits

These options apply to `scan`, `find` and `inspect` unless marked otherwise. They are validated before storage I/O. A DuckLake read is four operations: the catalog and its sidecars are observed, the admitted bytes are copied into a private directory, the copy is read, and the catalog is observed again, so `--max-calls` must allow at least four; `--concurrency` has no effect on it (one catalog, one connection). `used.metadata_bytes` is the catalog size copied from the source, write-ahead log included; the read of the private copy adds no source bytes.

| Option | Default | Meaning |
| --- | ---: | --- |
| `--max-calls` | 1000 | Maximum started storage operations, including failures and marker confirmations; integer ≥ 1. |
| `--max-depth` | 25 | Largest listed depth below the root, including marker directories; integer ≥ 0. |
| `--deadline` | 120 | Overall monotonic time budget in seconds; finite and > 0. |
| `--call-timeout` | 30 | Time in seconds per operation including its body, at most the remaining deadline; finite and > 0. |
| `--concurrency` | 8 | Maximum storage operations in flight; integer ≥ 1. |
| `--max-footer-bytes` | 16777216 | Inspect only: largest declared footer per file; integer ≥ 1. |
| `--max-metadata-bytes` | 67108864 | Inspect only, version 2 findings: cumulative bytes of table metadata of one inspection (Delta log objects; the Iceberg metadata file, manifest list and manifests); integer ≥ 1. |
| `--metadata-path PATH` | — | Inspect only, required with `--as iceberg` and rejected otherwise: the current metadata file confirmed by the caller, relative to the table root. |
| `--catalog FILE` | — | Required with `--as ducklake` (inspect and `find --format ducklake`), rejected otherwise: a local DuckDB catalog file without symbolic links on the way. |
| `--schema NAME`, `--table NAME` | — | Inspect only, required together with `--as ducklake`: the one table to bind; both match `[A-Za-z_][A-Za-z0-9_]{0,127}`. |

A logical call is not an HTTP request budget: one delimiter listing may paginate and retry internally. A wide listing holds its children in memory; these settings do not guarantee an HTTP-request count, cost, total time, or memory ceiling.

## Progress

| Option | Commands | Meaning |
| --- | --- | --- |
| `--progress` | scan, find, inspect | Progress and sanitized events on stderr only; stdout keeps carrying the document. |

Without the flag there are no progress messages. Results and errors still use their normal channels. With it, start, phase changes (listing levels, marker confirmations, the way to a selection, Hive enumeration, footers checked of a known file count), warnings about flagged candidates by status name, and a final summary with counters are written to stderr. A terminal with the optional `rich` extra shows one live line that ends when the command ends; a pipe, or a missing extra, gets plain lines without control characters. Only counts and status names appear, never paths, URLs, keys or exceptions; the final line names the status and counters only, the reason stays in the document. An abort closes the display and exits with 130 without a result; a partial result is reported as such, never as a success. No additional storage call is made and documents and exit codes are unchanged.

## Exit codes

| Code | Result |
| --- | --- |
| 0 | Complete inventory, complete search (also with zero matches), verified finding, or successful export. |
| 3 | Incomplete inventory or search, or a blocked, incomplete or sampled finding was written. |
| 2 | Invalid invocation, document, selection, or export conflict. |
| 1 | Missing extra, I/O failure without a result, or internal error. |
| 130 | User abort. |

Codes 1, 2 and 130 produce no new result document. Diagnostics go to stderr; a document written to stdout is the only stdout payload.

## Migrating from the MVP

Version 0 inventories are rejected: scan again for version 1. Paths are now relative to the root, direct files are separate candidates, and a single `key=value` child is an inspectable `hive / uncertain` hint. The former store-based Python scan is replaced by `scan(root, …)`; supported backends are now local files and S3. Exit codes 3, 2, 1, and 130 are part of version 1.

## Explicit Parquet groups

!!! warning "Unreleased development state"
    Name families, the `format: parquet` marker, `--files`, `--sample`, the `sampled` status and the union schema with `missing_in` are not in the 0.3.1 package on PyPI. With 0.3.1, `--files` and `--sample` are refused with exit code 2, and a group is bound only when all files have the identical schema. Run them from a checkout with `uv run --locked --extra parquet lake-discover …`.

`inspect ROOT INVENTORY --path raw/ --name results --as parquet-group` binds the direct Parquet files of a flat folder, all of them or a selection by file name. `--as pydala` accepts a flat group or a Hive layout and ignores only `_metadata`, `_common_metadata`, and `_file_metadata` at the selected dataset root; they are never opened or deserialized. A normal Hive inspection does not ignore them. Both choices emit a version 2 finding with an exact binding; the optional `--max-metadata-bytes` defaults to 64 MiB (no metadata-object bytes are read by these modes). Everything below about `--files`, `--sample`, name families and the union schema applies to `--as parquet-group` only: Hive and PyDala keep the complete check and the exact schema comparison, and take neither option.

### Name families and the group marker

A listing shows names only. A folder that holds nothing but files stays a `file-group` candidate. It carries `format: parquet` when at least two of its direct files belong to it and all of them are Parquet (by the `.parquet` extension, in any case); a folder with `_SUCCESS`, a PyDala sidecar, any other non-Parquet file, a subdirectory or a child that the listing cannot represent safely (a signed-query name or a symbolic link; the prefix is then `incomplete`) has no marker. A file name outside the plain name alphabet (a space, for example) does not remove the marker: it is only written as `<name withheld>` in the evidence. `find --format parquet` finds a group through the marker and shows it as one row.

In a marked group, the files that share a **base name** form a **name family**. The base name is the file name without its extension, with every UUID (8-4-4-4-12 hexadecimal digits, any case) replaced by `<uuid>` and then every other run of digits by `#`; letter case is kept. A family has at least two files. Its members are not listed as `file` candidates: the group is the candidate. A file without a family stays a `file` candidate and can be inspected alone. Files of a folder without the marker always stay individual candidates.

The `evidence` of the group names up to ten families, largest first and then by base name, each with its number of files and the first file in path order as an example, and counts the remaining families and their files. A base name or example outside the plain name alphabet is shown as `<name withheld>`. A family is a hint from the listing: it is never a selection, and the base name alone never binds anything. A member that an old inventory still lists as a `file` is blocked when inspected alone (see below).

### Selecting files and sampling

| Option | Meaning |
| --- | --- |
| `--files GLOB` | Only with `--as parquet-group`. Keeps the files of the group whose name matches the case-sensitive glob (`*`, `?`, `[…]`), compared with the file name without its path, like `find --name`. At least two files must match. The glob is not recorded in the finding and never quoted in a reason. |
| `--sample N` | Only with `--as parquet-group`, integer from 2 to 1000. Reads the footers of `N` files instead of all of the selection. |
| `--widen string` | Only with `--as parquet-group`; `string` is the only value (unreleased, spec 0007). A column that is one string type and otherwise numbers or booleans in the files becomes a `String` column instead of a type conflict. See [documents](documents.md#type-widening-to-string). |

An empty glob, a `--sample` outside 2 to 1000, either option without `--as parquet-group`, and a selection that is not a pure group are invalid input with exit code 2. The first three are checked before the root or the inventory file is read or any storage is touched. Whether the path names a pure group is decided from the inventory: the inventory file is read and validated first (a missing or unreadable file is exit code 1), then a selection that is not eligible is exit code 2, still before any storage access. The group is always listed again, and the glob is applied to that fresh listing; the folder must still hold only Parquet files, so a foreign entry blocks even when the glob would not select it. Zero or one match is `blocked` ("selection is not a group") without any footer access.

Without `--sample`, every file of the selection is read. With `--sample N` and `N` smaller than the number `M` of selected files, the files at the indices `floor(i·(M−1)/(N−1))` for `i` from 0 to `N−1` of the selection sorted by path are read, the first and the last included; an `N` of `M` or more reads all files. Each file costs three ranges, as for any Parquet file. A sample describes only the files it read: it says nothing about the others and does not replace covering every family.

Reading goes through the files in path order and stops at the first hindering observation. The files are compatible when:

- they share at least one column; fully disjoint schemas block;
- a column that occurs in several files has the same Parquet type everywhere, physical and logical; there is no widening unless `--widen string` asks for it (and then only to a string), so INT32 against INT64 blocks with `schema conflict`;
- a column missing in at least one file belongs to the union schema and is `nullable: true`; otherwise its nullability is kept when it is the same in all files and `true` when it differs;
- the columns keep the order of the first footer, then new columns in the order of their first appearance.

Every column of the result carries `missing_in`, the number of files read that lack it.

### Results

The finding has `version: 2`, `kind: parquet-group` and the keys `reason`, `binding`, `files`, `fields` and `sample` (see [documents](documents.md#explicit-groups-version-2)):

| Status | When | Exit code |
| --- | --- | ---: |
| `verified` | All selected files were read and are compatible. `binding` names the group, `files` all selected files, `fields` the union schema. | 0 |
| `sampled` | `N` of `M` files were read and are compatible. `reason` is `sample: N of M files read`, `sample` is `{read: N, of: M}`, `files` and `fields` describe the files read, `binding` is null. | 3 |
| `blocked` | A conflict in or between the files read, a selection that is not a group, or a foreign entry. `binding`, `files` and `fields` are empty. | 3 |
| `incomplete` | The budget, the deadline or access stopped the check before it ended, also during a sample. `binding`, `files` and `fields` are empty. | 3 |

Only `verified` can be exported: `export ossie` refuses a `sampled` finding with exit code 2.

### A large folder in two steps

The default budget of 1000 calls does not cover a large group, and `--max-calls` is never raised for you. A sample shows the schema first at a fraction of the requests. The complete check then reads every selected file and needs `--max-calls` above three times the number of files plus the calls that list the way to the folder (the example below suits a selection of fewer than 9,900 files):

```sh
lake-discover inspect /data/lake inventory.json --path raw/ --name results \
  --as parquet-group --files 'results_2*' --sample 20 --out sample.yaml
lake-discover inspect /data/lake inventory.json --path raw/ --name results \
  --as parquet-group --files 'results_2*' --max-calls 30000 --deadline 3600 --out results.yaml
```

The first command ends with a `sampled` finding and exit code 3 when more than 20 files match and the footers read are compatible. With 20 or fewer matching files it reads all of them and can already be `verified` with exit code 0; conflicting schemas are `blocked` and a budget or time stop is `incomplete`, both exit code 3. A sample never confirms the files it did not read. The second command reads every selected file and can end with `verified` and exit code 0. No cost or run time is promised: see [limits](#limits).

### Old inventories

An inventory from 0.3.1 or earlier has no `format` at a group and lists every file of every group as a `file` candidate. It stays readable. An inventory counts as old when a group without the marker looks pure through its own file candidates: at least two, all Parquet, and as many as the group has `children`. For such an inventory:

- `--as parquet-group` is accepted for a group without the marker, and the fresh listing decides: a folder with a foreign entry is `blocked` and a pure one is checked;
- a member of a name family that the inventory still lists as a `file` is `blocked` ("member of a name family") when it is inspected alone, without any footer access; a file without a family stays inspectable;
- `find --format parquet` recognizes a pure group through its file candidates. The CLI always scans afresh, so only the Python function `lake_discover.inventory.project(inventory, name=…, format=…)` applies this to a saved inventory.

An old inventory that contains only folders with foreign entries (for example only `_SUCCESS` beside Parquet files) is indistinguishable from a new one, because no group gives it away as old. Selecting such a folder with `--as parquet-group` is then invalid input, exit code 2 before any storage access (after the inventory file is read). This is accepted: scan again, or use `--as pydala` where it applies. With a new inventory, the path of a family member is no candidate at all and ends the same way.

## Delta tables

`inspect ROOT INVENTORY --path orders/ --name orders --as delta` binds the current state of a Delta table from its log alone: it lists the way, the table root and `_delta_log/`, reads one complete classic checkpoint plus the contiguous commits above it (or every commit from 0 when there is no checkpoint), and never opens or lists a data file. The selection must be a `delta` or `delta-marker` candidate, never a `conflict`; other table evidence at the root or on the way blocks. Data files are not checked: files the log removed may still exist, and unreferenced files beside the table are ignored.

The result is a version 2 finding with `kind: delta` and a binding of `format`, the relative table root `path`, the stable `table_id` and the resolved `version` (see [documents](documents.md#delta-tables-version-2)). `--max-metadata-bytes` (default 64 MiB) bounds the sum of all log objects of one inspection; it is checked before any of them is fetched, whole objects only, and a stop is `incomplete` without a partial binding. The log is listed again after reading: a commit or object that changed meanwhile is `incomplete`.

**Supported subset.** Everything outside it is `blocked`, never approximated:

- Protocol reader version 1 with writer versions 1 to 3 and no table features. Deletion vectors, column mapping, row tracking, timestamp without zone, variant types, v2 checkpoints and any `readerFeatures`/`writerFeatures` list block.
- Parquet data (`format.provider` is `parquet`) with flat columns of type `byte`, `short`, `integer`, `long`, `float`, `double`, `boolean`, `string`, `date`, `timestamp` or `decimal(p,s)` with precision up to 38. Nested, binary and any other type block.
- The actions `add`, `remove`, `metaData` and `protocol` are applied; `commitInfo`, `txn`, `domainMetadata` and `text` are ignored. Any other action, unknown fields inside an applied action, and `delta.*` table properties outside a small allowlist (`appendOnly`, checkpoint and retention settings, `constraints.*`, optimizer settings) block.
- 20-digit JSON commits; classic single-part checkpoints and Spark-style multi-part checkpoints named `<version>.checkpoint.<part>.<total>.parquet`, complete when parts 1 to total exist for one version and total (an incomplete set is ignored, never used; parts that disagree on their total or that name one index twice, whatever their leading zeros, block). `_last_checkpoint`, `*.crc` and `*.tmp` are never read; a directory inside the log and any other entry block. The state is the newest commit or complete checkpoint, whichever is later: commits below the checkpoint are history and are never read.
- Plain relative data paths below the table root. Absolute, escaping, percent-encoded, backslash or scheme paths block, and a rejected path is reported by category only: its segments never enter a finding.
- A missing commit between the checkpoint and the latest version is a gap: no older version is bound, and contiguity is checked against the observed commit names only. An empty active set, an empty schema, a changed table id, an add of an active file and a remove of a file that is not active block.
- A repeated key in a commit or in a schema string blocks before any decoder sees the object. Checkpoint maps are not all validated: after decoding, only the `partitionValues` and `tags` maps of `add` rows and the `configuration` and format `options` maps of the `metaData` row are checked for repeated keys. A tombstone is checked for unknown fields, an unbindable path and a deletion vector although it is never replayed; its own maps are not checked.

The package has no Delta dependency. The tests write and read synthetic tables with an independent Delta reader that only the development environment installs; live storage is untested.

## Iceberg tables

`inspect ROOT INVENTORY --path orders/ --name orders --as iceberg --metadata-path metadata/00002-<uuid>.metadata.json` binds the snapshot that one metadata file names. The pointer is the caller's confirmed choice, relative to the table root: lake-discover never takes the newest or the lexically largest `*.metadata.json` by itself, and the finding records the confirmed file as the state it bound. Without `--metadata-path` (or with one for another `--as` mode) the command is exit code 2 before any storage access.

From that file the inspection reads the table metadata JSON, the manifest list of the current snapshot and every manifest that list names: each whole, only after the cumulative `--max-metadata-bytes` (default 64 MiB) admitted the stage (the metadata, then the manifest list, then all manifests together), and only after the object was seen in a listing of its directory with the identity the read must return. A manifest list or manifest is first read for its four-byte Avro object container magic, one ranged GET that counts towards the budget, and fetched whole only when that signature matches: a data file the metadata names as metadata is `blocked` after those four bytes, so no row of it is read. Every directory read from is listed again afterwards: an object that changed meanwhile is `incomplete`. Data files are never opened or listed. The selection must be an `iceberg` or `iceberg-marker` candidate, never a `conflict`; other table evidence at the root or on the way blocks. Files the snapshot deleted may still exist, and unreferenced files beside the table are ignored: neither is bound.

The result is a version 2 finding with `kind: iceberg` and a binding of `format`, the relative table root `path`, the `table_uuid`, the confirmed `metadata_path` relative to the scan root and the `snapshot_id` that file names (see [documents](documents.md#iceberg-tables-version-2)). No optional extra is needed: the metadata is JSON and Avro, decoded by the standard library.

**Supported subset.** Everything outside it is `blocked`, never approximated:

- Format versions 1 and 2 with a current snapshot; version 3, unknown metadata or snapshot fields and inline `manifests` lists block. A table without a current snapshot, a current snapshot missing from `snapshots` and a `main` reference pointing elsewhere block.
- The table's `location` must be the selected table root as the store addresses it (`file:///…`, `s3://bucket/prefix/table`; `s3a://` is accepted for S3). Manifest and data file locations must name a file below that root, relative or absolute: the table root itself, a moved table, a foreign host or bucket and percent-encoded, escaping, backslash or drive paths block, reported by category only.
- Parquet data files; Avro, ORC or Puffin entries block. Flat columns of type `boolean`, `int`, `long`, `float`, `double`, `decimal(p,s)` with precision up to 38, `date`, `time`, `timestamp`, `timestamptz` and `string`; nested, binary, fixed, uuid and any other type block. Column names and ids must be unique.
- Identity partition transforms only: their source columns become the partition keys. Any other transform (`bucket`, `year`, `void`, …) and manifests of one snapshot that follow different partition specs block.
- No deletes of any kind: delete manifests (`content` 1 in the manifest list or `deletes` in the manifest file), position and equality delete files and deletion vectors block. Entries with status `DELETED` are excluded; a file live in two entries, or live and deleted in the same snapshot, blocks, as does an empty live set.
- Manifest lists and manifests as Avro object container files whose writer schema is a record with the Iceberg fields of versions 1 to 3; a list, map or scalar writer schema and unknown fields block. Uncompressed and DEFLATE blocks are decoded; Snappy, Zstandard, bzip2 and XZ block, and a block may not inflate beyond `--max-metadata-bytes`. A manifest listed twice, or whose stored size differs from the manifest list, blocks.
- A missing or unreadable metadata file, manifest list or manifest is `incomplete`, as is a budget stop; none of them leaves a partial binding.

The package has no Iceberg dependency. The tests write and read synthetic tables with an independent Iceberg reader that only the development environment installs, locally and against a loopback S3 endpoint; live storage is untested.

## DuckLake tables

A DuckLake table is not found by listing: its files, schema and snapshots live in a catalog. lake-discover takes that catalog explicitly and never scans for it. `find ROOT --format ducklake --catalog /lake/lake.ducklake --name orders` reads the catalog's newest snapshot and lists its live tables; the root is not listed, there is no `--inventory-out`, and the search object carries the catalog, the `snapshot_id` and matches with `schema`, `table` and the table's data directory as `path` (a table whose data path cannot be resolved below the root is a `blocked` match with path `.` and the category in its evidence; a schema or table name outside the identifier alphabet, terminal control characters included, is withheld as null and makes the search `incomplete`, exit code 3). `inspect ROOT --as ducklake --catalog /lake/lake.ducklake --schema main --table orders --name orders` binds that one table: its live columns in order and the data files that are part of the newest snapshot, sorted and relative to the root. `INVENTORY` and `--path` are not given; the finding's `path` is the table's data path.

The catalog is a local DuckDB file. The connection never opens the path others write to: the admitted catalog and its write-ahead log are copied once into a new private directory under the system's temporary directory, and only that copy is opened, read-only, by the optional `ducklake` extra with extension installation and loading, external access and writes disabled: nothing is downloaded or attached, the `ducklake` extension is never installed or loaded, a view in place of a metadata table is refused (no SQL from the catalog runs), and no original is created or changed. Nothing is followed: a symbolic link to the catalog is refused as an argument, and a catalog or write-ahead log that is not a regular file (a symbolic link, a directory or a special file), or a sidecar that is a symbolic link or special file, is `blocked` before any byte is charged or the catalog is opened; a named pipe swapped in after that observation is opened without waiting for a writer and refused the same way. The copy is taken under the shared record lock a second DuckDB reader would take: a writer holding the catalog is `incomplete`, and none can start writing during the copy. The source is opened without following links and must be the observed file before the copy (size and modification time), the file that was read after it (device, inode, size and time, still a regular file at that name), and unchanged in size and time; the copy must read back as the bytes that were read (SHA-256). A catalog that is no longer the observed file, that changed during the copy or whose copy does not verify is `incomplete` without a connection; a symbolic link swapped in is `blocked`. The private directory is removed after the read. Every row comes from one transaction of one connection, so tables, columns and files are one consistent view. The catalog and its sidecars (`name.wal`, `name.tmp/`) are observed before the copy and again after the read: a catalog that changed meanwhile is `incomplete`. The catalog's size, write-ahead log included, must fit `--max-metadata-bytes` (default 64 MiB) before anything is read; a write-ahead log a crashed writer left behind travels with the catalog into the copy and stays in place. Only fixed SQL statements run; the caller's schema and table names are bound as parameters. The root must be local: the catalog's relative data path is resolved below the root and an absolute one must lie below it.

Opening is hardened further (unreleased, spec 0010 D4): `allow_persistent_secrets` is off in the configuration the connection is opened with, so no stored secret is read from or written to `~/.duckdb`. Only fixed queries run, and the system functions and views are named with their catalog (`system.main.…`), so a macro stored in the catalog cannot stand in for one of them. Before any metadata table is read, the reader proves that each is a base table without a generated column: a generated column runs SQL stored in the catalog on every read, even in read-only mode, and is `blocked`. Of everything named like the catalog only the catalog file and its `.wal` are copied and charged to `--max-metadata-bytes`; other sidecars are observed (a change is `incomplete`) but not copied. The private copy is removed on every exit, also when the caller is cancelled. `--out` must not be the catalog or a file named like it in its directory (`NAME.wal`, `NAME.tmp`, any `NAME.…`, compared ignoring case) for `inspect --as ducklake` and `find --format ducklake`, exit code 2 before any work. With `inspect` on files, `--as` modes and Hive, a folder that holds DuckLake data file names is `blocked` instead of read as loose files (see [documents](documents.md#ducklake-data-file-names)).

The result is a version 2 finding with `kind: ducklake` and a binding of `format`, the relative data `path`, `schema`, `table`, the `table_id` and the `snapshot_id` the catalog was read at (see [documents](documents.md#ducklake-tables-version-2)). Data files are never opened or listed: a file the snapshot ended may still exist, and unreferenced files beside the table are ignored.

**Supported subset.** Everything outside it is `blocked`, never approximated:

- Format versions 1.0 and 1.1 with the metadata tables of the specification in schema `main` (the extension's default); older versions, `2.0-dev1`, a custom metadata schema, a missing table or column, and a view in place of a table block. A table that is not live at the newest snapshot, or that does not exist in the schema, blocks; nothing else is chosen.
- Parquet data files below the data root with plain relative paths, below the table's data path. An absolute, escaping, percent-encoded, backslash or scheme path, and a path outside the root or the table's directory, block, reported by category only. A path the snapshot ended is not bound.
- Flat columns of type `boolean`, `int8` to `int64`, `uint8` to `uint64`, `float32`, `float64`, `decimal(p,s)` with precision up to 38, `date`, `time`, `timestamp`, `timestamptz` and `varchar`; nested, 128-bit, other time and timestamp widths, `blob`, `uuid`, `json`, `interval`, `variant`, `geometry` and any other type block.
- No deletes of any kind: a live delete file (Parquet or Puffin) blocks. Inlined data blocks: a registration in `ducklake_inlined_data_tables`, an inlined data or deletion table of the selected table, or an inlined table of a shape the reader cannot attribute. Partitioned, encrypted, name-mapped and partial data files block.
- An empty live set, a file live twice, a repeated global metadata key and an encrypted catalog block.

The package has no mandatory DuckDB dependency: the `ducklake` extra brings DuckDB (MIT), and the tests write synthetic catalogs with the DuckLake specification's own SQL, without any extension. Live catalogs written by the extension were not available (and the extension is deliberately not taken from a user's `~/.duckdb` in tests); file names in the fixtures are the documented `ducklake-<uuid>.parquet`, not names observed from the extension. The subset follows the specification and the extension's source.

## Azure roots

`az://container[/prefix]` with `--account NAME --auth azure-default` addresses Azure Blob Storage, or ADLS Gen2 through its Blob access. Documents record the canonical root `az://account/container/prefix/` and `connection.store` `az`; older readers reject that store. An `az://` root takes no `--profile`, `--region`, key, secret or token option, and an S3 or local root rejects `--account` and `--auth azure-default`; every violation is exit code 2 before any request. `--endpoint-url` and `--allow-http` are rejected for `az://` (exit code 2 before any credential is resolved): the bearer token goes only to `https://ACCOUNT.blob.core.windows.net`, and a saved document whose Azure connection names an endpoint is invalid. Environment variables that would redirect the endpoint or replace the credential (`AZURE_STORAGE_ENDPOINT`, `AZURE_SKIP_SIGNATURE`, `AZURE_STORAGE_SAS_TOKEN`, account keys and related) are refused. The command only lists and reads byte ranges; nothing is written to the account.

## OneLake roots

`onelake://workspace-id/item-id/Files[/prefix]` with `--auth azure-default` reads the Files area of a Fabric item through OneLake's Blob endpoint. Both ids must be GUIDs, never display names; upper, lower or mixed hexadecimal case is accepted when you type them, and both ids are stored lowercase. The area must be exactly `Files` and the prefix keeps its case. The canonical root in documents is that string with a trailing slash and `connection.store` is `onelake`; saved documents must already hold the lowercase ids and are rejected otherwise; older readers reject that store. The origin is fixed (`https://onelake.blob.fabric.microsoft.com`): `--endpoint-url`, `--allow-http`, `--account`, `--profile`, `--region` and key options are exit code 2 before any credential is resolved, and so are Azure environment variables that would redirect the endpoint or replace the credential. A saved document whose OneLake connection names an endpoint is invalid. Only list and byte-range reads are sent.

## Google Cloud Storage roots

`gs://bucket[/prefix]` with `--auth gcp-adc` reads a bucket through the Google Cloud Storage XML API. The canonical root in documents is `gs://bucket/prefix/` with `connection.store` `gs`; older readers reject that store. Bucket and prefix keep their case. The origin is fixed (`https://storage.googleapis.com`): `--endpoint-url`, `--allow-http`, `--account`, `--profile`, `--region` and key options are exit code 2 before any credential is resolved, and so are the `GOOGLE_*` environment variables that would redirect the endpoint, supply a token or skip the signature. A saved document whose Google connection names an endpoint is invalid. Only list and byte-range reads are sent.
