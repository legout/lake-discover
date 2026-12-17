# Command-line reference

The executable is `lake-discover`. In a checkout, prefix the examples with `uv run --locked`; add `--extra parquet` to the **uv** command for inspection. Run `lake-discover --help` or `lake-discover COMMAND --help` for the installed version.

```text
lake-discover --version
lake-discover scan ROOT [OPTIONS]
lake-discover find ROOT [OPTIONS]
lake-discover inspect ROOT [INVENTORY] --name NAME [--path PATH | --as ducklake --catalog FILE --schema NAME --table NAME] [OPTIONS]
lake-discover export ossie FINDING [FINDING ...] --model NAME [--out FILE]
```

- **scan** lists one root and produces an inventory without reading object contents.
- **find** lists one root once and filters its candidates by name and dataset format; with `--format ducklake --catalog FILE` it reads a local DuckLake catalog instead and lists the root never. It needs no extra, except the `ducklake` extra for a DuckLake search.
- **inspect** rechecks one selected Parquet file or Hive hint, then reads footer metadata. It requires the `parquet` extra, except for Iceberg (no extra) and DuckLake (`ducklake` extra).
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
| `--format parquet\|delta\|iceberg\|ducklake` | Dataset format to keep: a search filter, not an output format. Parquet means individual Parquet files and Hive hints; Delta and Iceberg include their weak markers. `ducklake` searches a local catalog instead of scanning; see [DuckLake tables](#ducklake-tables-unreleased). |
| `--output json\|yaml` | The search object as a document. Default: a table of path, kind and status with one coverage line. |
| `--catalog FILE` | DuckLake only, required with `--format ducklake`: a local DuckDB catalog file. The root is not listed; the matches carry `schema` and `table` and their `path` is the table's data directory below the root. |
| `--max-metadata-bytes N` | DuckLake search only: largest catalog file (write-ahead log included) that is opened; default 67108864. |
| `--inventory-out FILE` | Also save the unfiltered scan, including any coverage gaps, as a JSON inventory, from the same pass. Not available for a DuckLake search. |
| `--out FILE` | Output target for the table or document; default `-`. |

Both filters are validated before anything is listed: an empty name or an unknown format is exit code 2 with zero requests. `--format ducklake` and `--catalog` need each other, and `--inventory-out` and `--max-metadata-bytes` are refused without them: exit code 2 before the catalog is opened. In a DuckLake search `--name` is a glob for the table name. Filters combine with AND. Without a format, every candidate except the pure containers `unknown`, `mixed` and `empty` is a match. Exit code 0 means the scan was complete, also with zero matches; an incomplete scan is exit code 3 even when the filter found matches. `--out` and `--inventory-out` must be distinct new files outside a local source root; both are checked before any work, and each file is written completely on its own. The search output is not an inventory; use `--inventory-out` when you want to inspect what you found.

## Selection and names

`INVENTORY` must be a version 1 inventory for the same root and connection options. `--path` is an exact root-relative file or Hive candidate from it; Hive directory paths end in `/`, except root `.`. A single Parquet file or Hive dataset is selected per inspection. In the unreleased checkout `--as parquet-group` and `--as pydala` select file groups and PyDala layouts, `--as delta` selects a Delta candidate; `--as iceberg` with `--metadata-path` selects an Iceberg one. A DuckLake table is selected without an inventory and without `--path`: `--as ducklake` with `--catalog FILE`, `--schema NAME` and `--table NAME` (see below).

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
| `--auth gcp-adc` | **Unreleased.** `gs://` roots only, and required for them; Google's application default credentials with the read-only storage scope; needs the `gcs` extra. May start processes and contact networks outside the store. |
| `--auth azure-default` | **Unreleased.** `az://` and `onelake://` roots only, and required for them; Azure's `DefaultAzureCredential` bearer token for `https://storage.azure.com/.default`; needs the `azure` extra. May start processes and contact networks outside the store. |
| `--account NAME` | **Unreleased.** `az://` roots only, and required for them; the storage account (3-24 lowercase letters or digits). Public: recorded in the root as `az://account/container/prefix/`. |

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
| 3 | Incomplete inventory or search, or blocked/incomplete finding was written. |
| 2 | Invalid invocation, document, selection, or export conflict. |
| 1 | Missing extra, I/O failure without a result, or internal error. |
| 130 | User abort. |

Codes 1, 2 and 130 produce no new result document. Diagnostics go to stderr; a document written to stdout is the only stdout payload.

## Migrating from the MVP

Version 0 inventories are rejected: scan again for version 1. Paths are now relative to the root, direct files are separate candidates, and a single `key=value` child is an inspectable `hive / uncertain` hint. The former store-based Python scan is replaced by `scan(root, …)`; supported backends are now local files and S3. Exit codes 3, 2, 1, and 130 are part of version 1.

## Explicit Parquet groups (unreleased)

`inspect ROOT INVENTORY --path finance/ --name finance --as parquet-group` explicitly binds all direct Parquet files in a flat group; at least two are required, and foreign files or directories block the group. `--as pydala` accepts a flat group or a Hive layout and ignores only `_metadata`, `_common_metadata`, and `_file_metadata` at the selected dataset root; they are never opened or deserialized. A normal Hive inspection does not ignore them. Both choices emit a version 2 finding with an exact binding; the optional `--max-metadata-bytes` defaults to 64 MiB (no metadata-object bytes are read by these modes).

## Delta tables (unreleased)

`inspect ROOT INVENTORY --path orders/ --name orders --as delta` binds the current state of a Delta table from its log alone: it lists the way, the table root and `_delta_log/`, reads one complete classic checkpoint plus the contiguous commits above it (or every commit from 0 when there is no checkpoint), and never opens or lists a data file. The selection must be a `delta` or `delta-marker` candidate, never a `conflict`; other table evidence at the root or on the way blocks. Data files are not checked: files the log removed may still exist, and unreferenced files beside the table are ignored.

The result is a version 2 finding with `kind: delta` and a binding of `format`, the relative table root `path`, the stable `table_id` and the resolved `version` (see [documents](documents.md#delta-tables-version-2-unreleased)). `--max-metadata-bytes` (default 64 MiB) bounds the sum of all log objects of one inspection; it is checked before any of them is fetched, whole objects only, and a stop is `incomplete` without a partial binding. The log is listed again after reading: a commit or object that changed meanwhile is `incomplete`.

**Supported subset.** Everything outside it is `blocked`, never approximated:

- Protocol reader version 1 with writer versions 1 to 3 and no table features. Deletion vectors, column mapping, row tracking, timestamp without zone, variant types, v2 checkpoints and any `readerFeatures`/`writerFeatures` list block.
- Parquet data (`format.provider` is `parquet`) with flat columns of type `byte`, `short`, `integer`, `long`, `float`, `double`, `boolean`, `string`, `date`, `timestamp` or `decimal(p,s)` with precision up to 38. Nested, binary and any other type block.
- The actions `add`, `remove`, `metaData` and `protocol` are applied; `commitInfo`, `txn`, `domainMetadata` and `text` are ignored. Any other action, unknown fields inside an applied action, and `delta.*` table properties outside a small allowlist (`appendOnly`, checkpoint and retention settings, `constraints.*`, optimizer settings) block.
- 20-digit JSON commits; classic single-part checkpoints and Spark-style multi-part checkpoints named `<version>.checkpoint.<part>.<total>.parquet`, complete when parts 1 to total exist for one version and total (an incomplete set is ignored, never used; parts that disagree on their total or that name one index twice, whatever their leading zeros, block). `_last_checkpoint`, `*.crc` and `*.tmp` are never read; a directory inside the log and any other entry block. The state is the newest commit or complete checkpoint, whichever is later: commits below the checkpoint are history and are never read.
- Plain relative data paths below the table root. Absolute, escaping, percent-encoded, backslash or scheme paths block, and a rejected path is reported by category only: its segments never enter a finding.
- A missing commit between the checkpoint and the latest version is a gap: no older version is bound, and contiguity is checked against the observed commit names only. An empty active set, an empty schema, a changed table id, an add of an active file and a remove of a file that is not active block.
- A repeated key in a commit or in a schema string blocks before any decoder sees the object. Checkpoint maps are not all validated: after decoding, only the `partitionValues` and `tags` maps of `add` rows and the `configuration` and format `options` maps of the `metaData` row are checked for repeated keys. A tombstone is checked for unknown fields, an unbindable path and a deletion vector although it is never replayed; its own maps are not checked.

The package has no Delta dependency. The tests write and read synthetic tables with an independent Delta reader that only the development environment installs; live storage is untested.

## Iceberg tables (unreleased)

`inspect ROOT INVENTORY --path orders/ --name orders --as iceberg --metadata-path metadata/00002-<uuid>.metadata.json` binds the snapshot that one metadata file names. The pointer is the caller's confirmed choice, relative to the table root: lake-discover never takes the newest or the lexically largest `*.metadata.json` by itself, and the finding records the confirmed file as the state it bound. Without `--metadata-path` (or with one for another `--as` mode) the command is exit code 2 before any storage access.

From that file the inspection reads the table metadata JSON, the manifest list of the current snapshot and every manifest that list names: each whole, only after the cumulative `--max-metadata-bytes` (default 64 MiB) admitted the stage (the metadata, then the manifest list, then all manifests together), and only after the object was seen in a listing of its directory with the identity the read must return. A manifest list or manifest is first read for its four-byte Avro object container magic, one ranged GET that counts towards the budget, and fetched whole only when that signature matches: a data file the metadata names as metadata is `blocked` after those four bytes, so no row of it is read. Every directory read from is listed again afterwards: an object that changed meanwhile is `incomplete`. Data files are never opened or listed. The selection must be an `iceberg` or `iceberg-marker` candidate, never a `conflict`; other table evidence at the root or on the way blocks. Files the snapshot deleted may still exist, and unreferenced files beside the table are ignored: neither is bound.

The result is a version 2 finding with `kind: iceberg` and a binding of `format`, the relative table root `path`, the `table_uuid`, the confirmed `metadata_path` relative to the scan root and the `snapshot_id` that file names (see [documents](documents.md#iceberg-tables-version-2-unreleased)). No optional extra is needed: the metadata is JSON and Avro, decoded by the standard library.

**Supported subset.** Everything outside it is `blocked`, never approximated:

- Format versions 1 and 2 with a current snapshot; version 3, unknown metadata or snapshot fields and inline `manifests` lists block. A table without a current snapshot, a current snapshot missing from `snapshots` and a `main` reference pointing elsewhere block.
- The table's `location` must be the selected table root as the store addresses it (`file:///…`, `s3://bucket/prefix/table`; `s3a://` is accepted for S3). Manifest and data file locations must name a file below that root, relative or absolute: the table root itself, a moved table, a foreign host or bucket and percent-encoded, escaping, backslash or drive paths block, reported by category only.
- Parquet data files; Avro, ORC or Puffin entries block. Flat columns of type `boolean`, `int`, `long`, `float`, `double`, `decimal(p,s)` with precision up to 38, `date`, `time`, `timestamp`, `timestamptz` and `string`; nested, binary, fixed, uuid and any other type block. Column names and ids must be unique.
- Identity partition transforms only: their source columns become the partition keys. Any other transform (`bucket`, `year`, `void`, …) and manifests of one snapshot that follow different partition specs block.
- No deletes of any kind: delete manifests (`content` 1 in the manifest list or `deletes` in the manifest file), position and equality delete files and deletion vectors block. Entries with status `DELETED` are excluded; a file live in two entries, or live and deleted in the same snapshot, blocks, as does an empty live set.
- Manifest lists and manifests as Avro object container files whose writer schema is a record with the Iceberg fields of versions 1 to 3; a list, map or scalar writer schema and unknown fields block. Uncompressed and DEFLATE blocks are decoded; Snappy, Zstandard, bzip2 and XZ block, and a block may not inflate beyond `--max-metadata-bytes`. A manifest listed twice, or whose stored size differs from the manifest list, blocks.
- A missing or unreadable metadata file, manifest list or manifest is `incomplete`, as is a budget stop; none of them leaves a partial binding.

The package has no Iceberg dependency. The tests write and read synthetic tables with an independent Iceberg reader that only the development environment installs, locally and against a loopback S3 endpoint; live storage is untested.

## DuckLake tables (unreleased)

A DuckLake table is not found by listing: its files, schema and snapshots live in a catalog. lake-discover takes that catalog explicitly and never scans for it. `find ROOT --format ducklake --catalog /lake/lake.ducklake --name orders` reads the catalog's newest snapshot and lists its live tables; the root is not listed, there is no `--inventory-out`, and the search object carries the catalog, the `snapshot_id` and matches with `schema`, `table` and the table's data directory as `path` (a table whose data path cannot be resolved below the root is a `blocked` match with path `.` and the category in its evidence; a schema or table name outside the identifier alphabet, terminal control characters included, is withheld as null and makes the search `incomplete`, exit code 3). `inspect ROOT --as ducklake --catalog /lake/lake.ducklake --schema main --table orders --name orders` binds that one table: its live columns in order and the data files that are part of the newest snapshot, sorted and relative to the root. `INVENTORY` and `--path` are not given; the finding's `path` is the table's data path.

The catalog is a local DuckDB file. The connection never opens the path others write to: the admitted catalog and its write-ahead log are copied once into a new private directory under the system's temporary directory, and only that copy is opened, read-only, by the optional `ducklake` extra with extension installation and loading, external access and writes disabled: nothing is downloaded or attached, the `ducklake` extension is never installed or loaded, a view in place of a metadata table is refused (no SQL from the catalog runs), and no original is created or changed. Nothing is followed: a symbolic link to the catalog is refused as an argument, and a catalog or write-ahead log that is not a regular file (a symbolic link, a directory or a special file), or a sidecar that is a symbolic link or special file, is `blocked` before any byte is charged or the catalog is opened; a named pipe swapped in after that observation is opened without waiting for a writer and refused the same way. The copy is taken under the shared record lock a second DuckDB reader would take: a writer holding the catalog is `incomplete`, and none can start writing during the copy. The source is opened without following links and must be the observed file before the copy (size and modification time), the file that was read after it (device, inode, size and time, still a regular file at that name), and unchanged in size and time; the copy must read back as the bytes that were read (SHA-256). A catalog that is no longer the observed file, that changed during the copy or whose copy does not verify is `incomplete` without a connection; a symbolic link swapped in is `blocked`. The private directory is removed after the read. Every row comes from one transaction of one connection, so tables, columns and files are one consistent view. The catalog and its sidecars (`name.wal`, `name.tmp/`) are observed before the copy and again after the read: a catalog that changed meanwhile is `incomplete`. The catalog's size, write-ahead log included, must fit `--max-metadata-bytes` (default 64 MiB) before anything is read; a write-ahead log a crashed writer left behind travels with the catalog into the copy and stays in place. Only fixed SQL statements run; the caller's schema and table names are bound as parameters. The root must be local: the catalog's relative data path is resolved below the root and an absolute one must lie below it.

The result is a version 2 finding with `kind: ducklake` and a binding of `format`, the relative data `path`, `schema`, `table`, the `table_id` and the `snapshot_id` the catalog was read at (see [documents](documents.md#ducklake-tables-version-2-unreleased)). Data files are never opened or listed: a file the snapshot ended may still exist, and unreferenced files beside the table are ignored.

**Supported subset.** Everything outside it is `blocked`, never approximated:

- Format versions 1.0 and 1.1 with the metadata tables of the specification in schema `main` (the extension's default); older versions, `2.0-dev1`, a custom metadata schema, a missing table or column, and a view in place of a table block. A table that is not live at the newest snapshot, or that does not exist in the schema, blocks; nothing else is chosen.
- Parquet data files below the data root with plain relative paths, below the table's data path. An absolute, escaping, percent-encoded, backslash or scheme path, and a path outside the root or the table's directory, block, reported by category only. A path the snapshot ended is not bound.
- Flat columns of type `boolean`, `int8` to `int64`, `uint8` to `uint64`, `float32`, `float64`, `decimal(p,s)` with precision up to 38, `date`, `time`, `timestamp`, `timestamptz` and `varchar`; nested, 128-bit, other time and timestamp widths, `blob`, `uuid`, `json`, `interval`, `variant`, `geometry` and any other type block.
- No deletes of any kind: a live delete file (Parquet or Puffin) blocks. Inlined data blocks: a registration in `ducklake_inlined_data_tables`, an inlined data or deletion table of the selected table, or an inlined table of a shape the reader cannot attribute. Partitioned, encrypted, name-mapped and partial data files block.
- An empty live set, a file live twice, a repeated global metadata key and an encrypted catalog block.

The package has no mandatory DuckDB dependency: the `ducklake` extra brings DuckDB (MIT), and the tests write synthetic catalogs with the DuckLake specification's own SQL, without any extension. Live catalogs written by the extension were not available; the subset follows the specification and the extension's source.

## Azure roots (unreleased)

`az://container[/prefix]` with `--account NAME --auth azure-default` addresses Azure Blob Storage, or ADLS Gen2 through its Blob access. Documents record the canonical root `az://account/container/prefix/` and `connection.store` `az`; older readers reject that store. An `az://` root takes no `--profile`, `--region`, key, secret or token option, and an S3 or local root rejects `--account` and `--auth azure-default`; every violation is exit code 2 before any request. `--endpoint-url` and `--allow-http` are rejected for `az://` (exit code 2 before any credential is resolved): the bearer token goes only to `https://ACCOUNT.blob.core.windows.net`, and a saved document whose Azure connection names an endpoint is invalid. Environment variables that would redirect the endpoint or replace the credential (`AZURE_STORAGE_ENDPOINT`, `AZURE_SKIP_SIGNATURE`, `AZURE_STORAGE_SAS_TOKEN`, account keys and related) are refused. The command only lists and reads byte ranges; nothing is written to the account.

## OneLake roots (unreleased)

`onelake://workspace-id/item-id/Files[/prefix]` with `--auth azure-default` reads the Files area of a Fabric item through OneLake's Blob endpoint. Both ids must be GUIDs, never display names; upper, lower or mixed hexadecimal case is accepted when you type them, and both ids are stored lowercase. The area must be exactly `Files` and the prefix keeps its case. The canonical root in documents is that string with a trailing slash and `connection.store` is `onelake`; saved documents must already hold the lowercase ids and are rejected otherwise; older readers reject that store. The origin is fixed (`https://onelake.blob.fabric.microsoft.com`): `--endpoint-url`, `--allow-http`, `--account`, `--profile`, `--region` and key options are exit code 2 before any credential is resolved, and so are Azure environment variables that would redirect the endpoint or replace the credential. A saved document whose OneLake connection names an endpoint is invalid. Only list and byte-range reads are sent.

## Google Cloud Storage roots (unreleased)

`gs://bucket[/prefix]` with `--auth gcp-adc` reads a bucket through the Google Cloud Storage XML API. The canonical root in documents is `gs://bucket/prefix/` with `connection.store` `gs`; older readers reject that store. Bucket and prefix keep their case. The origin is fixed (`https://storage.googleapis.com`): `--endpoint-url`, `--allow-http`, `--account`, `--profile`, `--region` and key options are exit code 2 before any credential is resolved, and so are the `GOOGLE_*` environment variables that would redirect the endpoint, supply a token or skip the signature. A saved document whose Google connection names an endpoint is invalid. Only list and byte-range reads are sent.
