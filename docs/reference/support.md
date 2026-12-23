# Storage and table formats

Version 0.3.1, the release on PyPI, supports the backends and format subsets below, except where a row or the limits section says *unreleased*. The Parquet group features of spec 0005 (name families and the group marker, `--files`, `--sample`, the `sampled` status, the union schema) and column names kept as written are unreleased development state: a checkout and `uv run --locked` are needed, and the 0.3.1 package refuses `--files` and `--sample` and blocks names such as `487`. Connecting to a storage location and verifying a dataset are separate operations: detecting a table does not by itself establish its active files.

## Storage backends

| Storage | Native access | Root or limitation |
| --- | --- | --- |
| Local filesystem | Yes | A directory path or `file:///data/lake`. Start at a directory, not an individual file. |
| Amazon S3 | Yes | `s3://bucket/prefix/`; `s3a://` is normalized to `s3://`. Live AWS has not been tested. |
| S3-compatible storage, including MinIO | Yes | Use an S3 root and a custom endpoint. Tested with local MinIO, not every S3 implementation. |
| Azure Blob Storage | Yes | `az://container/prefix/` with `--account NAME --auth azure-default`; needs the `azure` extra. Verified only against a synthetic loopback endpoint injected by tests (no endpoint option exists): pages, prefix boundary, 403, exact footer ranges, token refresh per call, no writes. **Live Azure is not tested.** |
| Azure Data Lake Storage Gen2 (ADLS Gen2) | Yes, Blob access only | Reached through the account's Blob endpoint with the same `az://` root. No DFS endpoint, no `abfss://`, no ACL or hierarchical-namespace semantics (directory markers are not interpreted). |
| Microsoft Fabric OneLake | Yes | `onelake://workspace-id/item-id/Files/prefix/` with `--auth azure-default` (GUIDs in any hex case, stored lowercase, never display names; only the `Files` area); needs the `azure` extra. Addressing is pinned to `https://onelake.blob.fabric.microsoft.com` by the library, with no endpoint option. Verified only by synthetic loopback tests (pages, prefix, workspace and item isolation, 403, three exact ranges, token renewal, GET only); the Fabric address itself is shown by obstore's own request URI. **Live OneLake is not tested**; `Tables`, shortcuts and OneLake's DFS API are not supported. |
| Google Cloud Storage (GCS) | Yes | `gs://bucket/prefix/` with `--auth gcp-adc` (Google application default credentials, read-only scope); needs the `gcs` extra. The origin is pinned to `https://storage.googleapis.com` by the library, with no endpoint option. Verified only by synthetic loopback tests (pages, prefix, 403, three exact ranges, token renewal, GET only); the Google address itself is shown by obstore's own request URI. **Live GCS is not tested**; no HMAC or service-account key arguments, no anonymous mode. |

For [S3 connections](../how-to/s3.md), static environment or direct credentials work without extras. Install the `aws` extra for a named profile or the AWS SDK credential chain. An S3 endpoint option does not enable another provider's native API. For [Azure](../how-to/azure.md), [OneLake](../how-to/onelake.md) and [GCS](../how-to/gcs.md) install the `azure` or `gcs` extra; there is no fallback between providers, no storage-account key, SAS token or anonymous mode, and the tool never discovers accounts.

## File and table formats

`scan` and `find` use listings, not file contents. **Detection is not verification.** The `parquet` extra enables `inspect` to check footer metadata without reading rows. Only verified findings can be exported as Apache Ossie model drafts.

| Format or layout | What discovery reports | What you can inspect and export |
| --- | --- | --- |
| Single Parquet file | A file candidate for a `.parquet` name. A file that belongs to a name family of a pure group is no candidate of its own. | The selected file, if its footer and schema pass inspection. Column names are kept as written; see the limits below. |
| Hive-partitioned Parquet | A layout hint from directories such as `year=2026/month=01/` | The selected Hive directory after checking all partition paths and file footers. |
| Flat group of Parquet files | A `file-group` candidate (in 0.3.1: all files of the group as separate candidates, no marker). Unreleased: a pure group (at least two direct files, all Parquet, no foreign entry) carries `format: parquet`, lists its name families in the evidence and is shown by `find --format parquet` as one row. Family members are no separate candidates; other files stay individual. | `--as parquet-group` checks all direct Parquet files and binds them when the columns decoded from their footers are identical, in the same order with the same Parquet types and nullability; footer bytes and row counts are not compared (0.3.1). Unreleased: `--files GLOB` selects files, the union schema accepts compatible footers, and `--sample N` with `N` below the number of selected files reads only `N` (`sampled`, exit code 3, not exportable); a complete check, also with a sample of at least that number, can be `verified` and exported. |
| Delta Lake | `_delta_log/` and evidence such as 20-digit JSON commit names | `--as delta` resolves the current state from classic checkpoints and the contiguous commits above them (a documented subset; `parquet` extra), binds table id and version, and exports offline. Data files are never read. |
| Apache Iceberg | `metadata/` and `*.metadata.json` names, including metadata files directly under the candidate | `--as iceberg --metadata-path FILE` binds the snapshot that the caller-confirmed metadata file names, from its JSON, Avro manifest list and manifests (a documented subset; no extra needed), binds table uuid and snapshot id, and exports offline. Data files are never read. |
| DuckLake | no scan finds a catalog, but a folder with `ducklake-<uuid>.parquet` or `ducklake-<uuid>-delete.parquet` names is a `ducklake-marker` (unreleased): `inspect` blocks every raw-file reading of it, also below Hive levels, and points to the catalog; `find ROOT --format ducklake --catalog FILE` lists the live tables of a local DuckDB catalog's newest snapshot without listing the root. | `inspect ROOT --as ducklake --catalog FILE --schema S --table T` binds that table's schema and active files at that snapshot from the catalog, read read-only by the `ducklake` extra without the `ducklake` extension (a documented subset), and exports offline. Data files are never read. |
| PyDala2 layouts | Named sidecars are recorded as hints; they do not prove PyDala2 ownership. | `--as pydala` inspects a flat group or Hive layout using fresh listings and every footer, with an exact schema comparison and no `--files` or `--sample`. The three named root sidecars are ignored, never opened or deserialized. No snapshot or catalog import. |
| CSV, JSON, ORC and other files | Names may appear as files of unknown format | No schema inspection or export. JSON and YAML are document formats, not input table readers. |

### Limits of Parquet groups and column names

The following describes unreleased development state, except where it says that a mode keeps its behavior.

- **No type widening.** A column that has another Parquet type in two files of a group (INT32 against INT64, or another logical annotation) blocks; a column missing in some files is allowed and becomes nullable.
- **No recursive groups.** A group holds only direct Parquet files; a subdirectory, `_SUCCESS` or any other foreign entry blocks, even when `--files` would not select it. Use `--as pydala` where a Hive layout or the PyDala sidecars apply.
- **No samples, selection filters or union schemas for Hive, PyDala or tables.** Hive and PyDala keep the complete footer check and the exact schema comparison, and `--files` and `--sample` are refused for them. Delta, Iceberg and DuckLake read table metadata, never the footers of data files, and keep their documented subsets.
- **A sample is not a binding.** It describes only the files it read and cannot be exported. The complete check needs three ranges per file, so a large group needs a raised `--max-calls`; the budget is never raised for you.
- **A name family is a hint**, not a selection. Its members cannot be inspected alone.
- **Column names are kept as written**, with digits, spaces and special characters; the export derives the Ossie identifier and quotes the SQL expression. Names with signatures (signed URLs, signature or SAS parameters), empty names, control characters, more than 1024 characters, and columns that differ only in letter case still block. Two columns whose derived identifiers collide (`a-b`, `a_b`) are `verified` but refuse the export as a whole.

A marker directory alone can be a false positive. Check the [candidate status and evidence](documents.md#inventory) before interpreting a match. lake-discover does not treat the files under a detected Delta or Iceberg boundary as loose Parquet: those files may include obsolete data.

## Search by format

Run any of these examples against a local directory:

```sh
lake-discover find /data/lake --format parquet --inventory-out inventory.json
lake-discover find /data/lake --format delta
lake-discover find /data/lake --format iceberg
```

These are the scan-based format filters. Each command runs its own scan. The Parquet filter includes pure flat groups as well as Hive hints; the Delta and Iceberg filters include weak markers. To list all formats in one pass, omit `--format`. An incomplete scan exits with code 3 even when there are matches. A DuckLake catalog is not scanned for: pass it explicitly.

```sh
lake-discover find /lake --format ducklake --catalog /lake/lake.ducklake --name orders
```

To [inspect a result](../how-to/inspect-lake.md), use the exact path and the **inventory**, not the filtered search document. The [Ossie draft](../explanation/discovery.md#a-logical-model-is-not-a-physical-binding) describes logical sources; it does not connect a query engine to the storage backend.
