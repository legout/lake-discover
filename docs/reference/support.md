# Storage and table formats

The released package on PyPI is **0.2.0**. This checkout also contains **unreleased** work, marked below; it is not in any PyPI release until a new version is published. Two questions determine what you can do: can the tool connect to the storage location, and can it verify the dataset it finds there? For example, the released package can flag a Delta table on S3 but cannot resolve its current snapshot; the unreleased checkout can, with `--as delta`, bind an Iceberg snapshot from a confirmed metadata file with `--as iceberg --metadata-path`, and list and bind the tables of a local DuckLake catalog with `--format ducklake --catalog FILE` and `--as ducklake --catalog FILE --schema S --table T` (`ducklake` extra). The released 0.2.0 package cannot connect directly to OneLake, even for an ordinary Parquet file; the unreleased checkout can through `onelake://...`.

## Storage backends

| Storage | Native access | Root or limitation |
| --- | --- | --- |
| Local filesystem | Yes | A directory path or `file:///data/lake`. Start at a directory, not an individual file. |
| Amazon S3 | Yes | `s3://bucket/prefix/`; `s3a://` is normalized to `s3://`. Live AWS has not been tested. |
| S3-compatible storage, including MinIO | Yes | Use an S3 root and a custom endpoint. Tested with local MinIO, not every S3 implementation. |
| Azure Blob Storage | **Unreleased** (not in PyPI 0.2.0) | `az://container/prefix/` with `--account NAME --auth azure-default`; needs the `azure` extra. Verified only against a synthetic loopback endpoint injected by tests (no endpoint option exists): pages, prefix boundary, 403, exact footer ranges, token refresh per call, no writes. **Live Azure is not tested.** |
| Azure Data Lake Storage Gen2 (ADLS Gen2) | **Unreleased**, Blob access only | Reached through the account's Blob endpoint with the same `az://` root. No DFS endpoint, no `abfss://`, no ACL or hierarchical-namespace semantics (directory markers are not interpreted). |
| Microsoft Fabric OneLake | **Unreleased** (not in PyPI 0.2.0) | `onelake://workspace-id/item-id/Files/prefix/` with `--auth azure-default` (GUIDs in any hex case, stored lowercase, never display names; only the `Files` area); needs the `azure` extra. Addressing is pinned to `https://onelake.blob.fabric.microsoft.com` by the library, with no endpoint option. Verified only by synthetic loopback tests (pages, prefix, workspace and item isolation, 403, three exact ranges, token renewal, GET only); the Fabric address itself is shown by obstore's own request URI. **Live OneLake is not tested**; `Tables`, shortcuts and OneLake's DFS API are not supported. |
| Google Cloud Storage (GCS) | **Unreleased** (not in PyPI 0.2.0) | `gs://bucket/prefix/` with `--auth gcp-adc` (Google application default credentials, read-only scope); needs the `gcs` extra. The origin is pinned to `https://storage.googleapis.com` by the library, with no endpoint option. Verified only by synthetic loopback tests (pages, prefix, 403, three exact ranges, token renewal, GET only); the Google address itself is shown by obstore's own request URI. **Live GCS is not tested**; no HMAC or service-account key arguments, no anonymous mode. |

For [S3 connections](../how-to/s3.md), static environment or direct credentials work without extras. Install the `aws` extra for a named profile or the AWS SDK credential chain. An S3 endpoint option does not enable another provider's native API. For [Azure](../how-to/azure.md), [OneLake](../how-to/onelake.md) and [GCS](../how-to/gcs.md) (all unreleased) install the `azure` or `gcs` extra; there is no fallback between providers, no storage-account key, SAS token or anonymous mode, and the tool never discovers accounts.

## File and table formats

`scan` and `find` use listings, not file contents. **Detection is not verification.** The `parquet` extra enables `inspect` to check footer metadata without reading rows. Only verified findings can be exported as Apache Ossie model drafts.

| Format or layout | What discovery reports | What you can inspect and export |
| --- | --- | --- |
| Single Parquet file | A file candidate for a `.parquet` name | The selected file, if its footer and schema pass inspection. |
| Hive-partitioned Parquet | A layout hint from directories such as `year=2026/month=01/` | The selected Hive directory after checking all partition paths and file footers. |
| Flat group of Parquet files | Individual files; `find --format parquet` also shows pure groups of at least two direct Parquet files. | **Unreleased:** explicitly inspect the whole group with `--as parquet-group`; without it, individual files stay separate. |
| Delta Lake | `_delta_log/` and evidence such as 20-digit JSON commit names | **Unreleased:** `--as delta` resolves the current state from classic checkpoints and the contiguous commits above them (a documented subset; `parquet` extra), binds table id and version, and exports offline. Data files are never read. |
| Apache Iceberg | `metadata/` and `*.metadata.json` names, including metadata files directly under the candidate | **Unreleased:** `--as iceberg --metadata-path FILE` binds the snapshot that the caller-confirmed metadata file names, from its JSON, Avro manifest list and manifests (a documented subset; no extra needed), binds table uuid and snapshot id, and exports offline. Data files are never read. |
| DuckLake | **Unreleased:** no scan finds a catalog; `find ROOT --format ducklake --catalog FILE` lists the live tables of a local DuckDB catalog's newest snapshot without listing the root. | **Unreleased:** `inspect ROOT --as ducklake --catalog FILE --schema S --table T` binds that table's schema and active files at that snapshot from the catalog, read read-only by the `ducklake` extra without the `ducklake` extension (a documented subset), and exports offline. Data files are never read. |
| PyDala2 layouts | Named sidecars are recorded as hints; they do not prove PyDala2 ownership. | **Unreleased:** `--as pydala` inspects a flat group or Hive layout using fresh listings and every footer. The three named root sidecars are ignored, never opened or deserialized. No snapshot or catalog import. |
| CSV, JSON, ORC and other files | Names may appear as files of unknown format | No schema inspection or export. JSON and YAML are document formats, not input table readers. |

A marker directory alone can be a false positive. Check the [candidate status and evidence](documents.md#inventory) before interpreting a match. lake-discover does not treat the files under a detected Delta or Iceberg boundary as loose Parquet: those files may include obsolete data.

## Search by format

Run any of these examples against a local directory:

```sh
lake-discover find /data/lake --format parquet --inventory-out inventory.json
lake-discover find /data/lake --format delta
lake-discover find /data/lake --format iceberg
```

These are the scan-based format filters. Each command runs its own scan. In the unreleased checkout the Parquet filter includes pure flat groups as well as Hive hints; the Delta and Iceberg filters include weak markers. To list all formats in one pass, omit `--format`. An incomplete scan exits with code 3 even when there are matches. A DuckLake catalog is not scanned for: pass it explicitly.

```sh
lake-discover find /lake --format ducklake --catalog /lake/lake.ducklake --name orders
```

To [inspect a result](../how-to/inspect-lake.md), use the exact path and the **inventory**, not the filtered search document. The [Ossie draft](../explanation/discovery.md#a-logical-model-is-not-a-physical-binding) describes logical sources; it does not connect a query engine to the storage backend.
