# Documents and statuses

The package release is **0.2.0**. Its inventory, search and inspection documents use **schema version 1**. `scan` and `inspect` default to YAML; use `--format json` for JSON. `find` defaults to a table; use `--output json` or `--output yaml` for a search document. The Python API returns dictionaries. These artifacts may contain sensitive names and paths.

## Inventory

The top-level fields are `version: 1`, `type: inventory`, `generated`, `root`, `connection`, `status`, `reason`, `listing_only`, `budget`, `used`, `unvisited`, and `candidates`.

`connection` contains `store` (`file` or `s3`), a public `ref` or null, and an S3 `endpoint` or null. `used` records calls and elapsed seconds. Candidates are sorted by path with root `.` first; their evidence and optional `children`, `partition_keys`, `format`, or `http_status` describe the listing.

| Kind | Status | Meaning |
| --- | --- | --- |
| `file` | `candidate` | One file; `format: parquet` is an extension hint, not a content check. |
| `file-group` | `candidate` | A prefix containing only files. In the unreleased checkout, select a group explicitly with `--as parquet-group` or `--as pydala`; individual files remain separate. |
| `hive` | `candidate` or `uncertain` | Two or more same-key `key=value` children, or one child respectively; deeper levels remain unverified. |
| `delta` / `delta-marker` | `candidate` / `blocked` | A `_delta_log/` with a 20-digit JSON commit / without such a commit. |
| `iceberg` / `iceberg-marker` | `candidate` / `uncertain` | A `*.metadata.json` found / a bare `metadata/` directory. In the unreleased checkout, select either explicitly with `--as iceberg --metadata-path`. |
| `conflict` | `blocked` | Delta and Iceberg hints at one level. |
| `numeric` | `uncertain` | Numeric directories; partition keys are not invented. |
| `mixed`, `unknown` | `candidate` | Prefix is traversed; direct files are separate candidates. |
| `empty` | `uncertain` | An empty listing cannot distinguish empty from non-existent. |
| `unknown` | `denied`, `not-found`, `error`, or `incomplete` | Listing failed or was not completed; not reported as empty. |

A marker confirmation can itself carry a failure status. An inventory is `incomplete` if needed listings fail, budget limits stop work, names or symlinks are skipped, or prefixes remain `unvisited`. A blocked marker or empty result alone does not make it incomplete. A child name that carries a signed query (presigned-URL or SAS parameters) is skipped like an unrepresentable name: it never appears as a path, partition key or evidence, its prefix is `incomplete`, and no hint below it is selectable.

## Search

`find` returns or writes a search object with `version: 1`, `type: search`, `root`, `status`, `reason`, `used`, `unvisited`, and `matches`. The status, reason and coverage fields are those of the one scan it ran; `matches` holds the unmodified candidates that passed both filters, in inventory order. It replaces no inventory: to inspect a match, save the scan with `--inventory-out`.

A candidate matches a format when it is an individual Parquet file or Hive hint (`parquet`), or a Delta or Iceberg candidate including its weak marker (`delta`, `iceberg`). In the unreleased checkout `parquet` also matches a pure group of at least two direct Parquet files. A `ducklake` search is not a scan: see below. Without a format every candidate except `unknown`, `mixed` and `empty` matches. `--name` is a case-sensitive glob against the last path part; the root `.` is compared by the root name.

### DuckLake search (unreleased)

`find --format ducklake --catalog FILE` reads the catalog instead of scanning. Its search object has `version: 1`, `type: search`, `root`, `catalog` (the local file), `snapshot_id` (the newest snapshot, or null when the catalog could not be read), `status`, `reason`, `used`, an empty `unvisited`, and `matches`: one per live table of that snapshot with `path` (the table's data directory below the root), `kind: ducklake`, `status`, `schema`, `table` and `evidence`. A table whose data path cannot be resolved below the root is `blocked` with path `.` and the category in its evidence. A schema or table name outside the identifier alphabet (terminal control characters included) is never written: the match is `blocked` with that name null and the reason in its evidence, and the search is `incomplete` with the count of withheld names as its reason (exit code 3). The status is `complete` when the catalog was read, `incomplete` with the reason otherwise (also when the catalog is not a DuckLake catalog); exit code 3. The read is four calls (observed, copied into a private directory, read, observed again); `--name` is a glob for the table name.

## Inspection finding

Top-level fields are `version: 1`, `type: inspection`, `generated`, `root`, `connection`, `path`, `kind`, `name`, `status`, `reason`, `budget`, `used`, `partition_keys`, `files`, and `fields`. `used.range_bytes` is the sum of requested range lengths.

| Status | Meaning |
| --- | --- |
| `verified` | The selection passed; reason is null and a binding is present. |
| `blocked` | A marker, layout, name, format, or schema conflict was observed. |
| `incomplete` | Access, source identity, a range response, time, or budget prevented completion. |

Blocked and incomplete findings have a reason and empty `partition_keys`, `files`, and `fields`. A verified file finding binds exactly its selected file and no partition keys. A verified Hive finding binds all exact file paths and partition keys in path order. Partition values remain in the file paths, so `month=01` stays `01`. Fields appear in footer order, each with `name`, Parquet `physical` and `logical` types, `nullable`, and mapped Ossie `datatype`.

### Explicit groups: version 2 (unreleased)

`inspect --as parquet-group` selects all direct Parquet files of a flat group; it requires at least two and blocks on other entries. `--as pydala` accepts a flat group or Hive layout and excludes only `_metadata`, `_common_metadata`, and `_file_metadata` at the selected dataset root. Those sidecars are never read or deserialized. Neither mode infers a catalog, snapshot, or ownership. Normal Hive inspection does not silently ignore the sidecars.

These selections emit `version: 2`, `kind: parquet-group` or `pydala`, a `binding: {format: parquet, path: <selected root>}`, `budget.max_metadata_bytes`, and `used.metadata_bytes` (zero for these selections). Verified findings carry exact sorted file paths, partition keys and fields. Blocked or incomplete findings have `binding: null` and empty lists. Export validates both version 1 and version 2 offline; the Ossie draft still needs a consumer to bind the exact files.

### Delta tables: version 2 (unreleased)

`inspect --as delta` binds the current state of a Delta table from its log alone; the [CLI reference](cli.md#delta-tables-unreleased) lists the supported subset. The finding has `kind: delta`, `partition_keys` (the table's partition columns, which are also table columns), `files` (the active data files, sorted and relative to the scan root; they are never opened) and `fields` whose `physical` type is the Delta type string, for example `long` or `decimal(12,2)`, with `logical: null`. `budget.max_metadata_bytes` bounds every log object of the inspection cumulatively; `used.metadata_bytes` is the log bytes requested and equals `used.range_bytes`.

A verified finding carries `binding: {format: delta, path: <table root>, table_id: <id>, version: N}`: the stable table id from the metadata action and the version the log resolved. Blocked and incomplete findings have `binding: null` and empty lists; their `reason` names categories, never the segments of a rejected data path. Export validates the binding strictly offline: format, root, table id and version must agree with the finding, every file must be a plain relative path below the root, every partition key must be a column, and a Delta datatype must follow from the Delta type. The Ossie draft still binds only the logical name; a consumer needs the table id and version to bind the exact state.

### Iceberg tables: version 2 (unreleased)

`inspect --as iceberg --metadata-path …` binds the snapshot that the confirmed metadata file names; the [CLI reference](cli.md#iceberg-tables-unreleased) lists the supported subset. The finding has `kind: iceberg`, `partition_keys` (the source columns of the snapshot's identity partition spec), `files` (the live data files of the snapshot, sorted and relative to the scan root; they are never opened) and `fields` whose `physical` type is the Iceberg type string, for example `long` or `decimal(12,2)`, with `logical: null`. `budget.max_metadata_bytes` bounds the metadata file, manifest list and manifests of the inspection cumulatively, including a four-byte signature read before each Avro object is fetched whole; `used.metadata_bytes` is the bytes requested and equals `used.range_bytes`.

A verified finding carries `binding: {format: iceberg, path: <table root>, table_uuid: <uuid>, metadata_path: <confirmed metadata file, relative to the scan root>, snapshot_id: N}`: the stable table uuid from the metadata and the snapshot the confirmed file names. Blocked and incomplete findings have `binding: null` and empty lists; their `reason` names categories, never the segments of a rejected location. Export validates the binding strictly offline: format, root, uuid, the confirmed file below the root and a non-negative snapshot id must agree with the finding, every file must be a plain relative path below the root, every partition key must be a column, and an Iceberg datatype must follow from the Iceberg type. The Ossie draft still binds only the logical name; a consumer needs the table uuid and the snapshot id to bind the exact state.

### DuckLake tables: version 2 (unreleased)

`inspect --as ducklake --catalog FILE --schema S --table T` binds one table of a local DuckLake catalog at its newest snapshot; the [CLI reference](cli.md#ducklake-tables-unreleased) lists the supported subset. The finding has `kind: ducklake`, no `partition_keys`, `files` (the live data files of that snapshot, sorted and relative to the scan root; they are never opened) and `fields` whose `physical` type is the DuckLake type string, for example `int64` or `decimal(12,2)`, with `logical: null`. The finding's `path` is the table's data directory below the root. `budget.max_metadata_bytes` must admit the catalog's size (write-ahead log included) before anything is read; `used.metadata_bytes` is that size as copied from the source and equals `used.range_bytes` (the connection reads a private copy and adds no source bytes; `used.calls` is four for a complete read).

A verified finding carries `binding: {format: ducklake, path: <data directory>, schema: S, table: T, table_id: N, snapshot_id: N}`: the stable table id from the catalog and the snapshot the catalog was read at. Blocked and incomplete findings have `binding: null` and empty lists; their `reason` names categories, never the segments of a rejected path. Export validates the binding strictly offline: format, the data directory, schema and table names in the identifier alphabet, a non-negative table id and snapshot id must agree with the finding, every file must be a plain relative path below the data directory, and a DuckLake datatype must follow from the DuckLake type. The Ossie draft still binds only the logical name; a consumer needs the table id and the snapshot id to bind the exact state. A later commit does not invalidate an earlier finding: it stays the record of the state it bound.

## Parquet type mapping

The logical annotation takes precedence but must fit its physical type. Unannotated Boolean, INT32/INT64, FLOAT/DOUBLE map to Boolean, Integer, and Float respectively. Supported annotations are STRING → String, DECIMAL → Decimal, INTEGER → Integer, DATE → Date, TIME → Time, and TIMESTAMP → DateTime or DateTimeTz according to its UTC flag.

For example, DATE requires INT32; INTEGER widths 8/16/32 require INT32 and 64 requires INT64. TIME units must match the physical width. Decimal precision is bounded by the physical capacity: 9 for INT32, 18 for INT64, 14 for FIXED_LEN_BYTE_ARRAY(6), 76 for 32 bytes, and no fixed cap for BYTE_ARRAY. Physical and logical strings must use complete Parquet notation. Unsupported or incompatible types, nested or repeated columns, and conflicting names block inspection.

## Delta type mapping

Delta types map to the same Ossie datatypes: `byte`, `short`, `integer` and `long` to Integer; `float` and `double` to Float; `boolean` to Boolean; `string` to String; `date` to Date; `timestamp` (an instant in UTC) to DateTimeTz; and `decimal(p,s)` with precision 1 to 38 and a scale no larger than the precision to Decimal. Types must use the canonical Delta notation. Nested, binary, `timestamp_ntz`, `variant` and any other type block inspection.

## Iceberg type mapping

Iceberg types map to the same Ossie datatypes: `boolean` to Boolean; `int` and `long` to Integer; `float` and `double` to Float; `decimal(p,s)` with precision 1 to 38 and a scale no larger than the precision to Decimal; `date` to Date; `time` to Time; `timestamp` (no time zone) to DateTime; `timestamptz` to DateTimeTz; and `string` to String. Nested, binary, `fixed(n)`, `uuid`, nanosecond timestamps, `variant` and any other type block inspection.

## DuckLake type mapping

DuckLake types map to the same Ossie datatypes: `boolean` to Boolean; `int8`, `int16`, `int32`, `int64`, `uint8`, `uint16`, `uint32` and `uint64` to Integer; `float32` and `float64` to Float; `decimal(p,s)` with precision 1 to 38 and a scale no larger than the precision to Decimal; `date` to Date; `time` to Time; `timestamp` (no time zone) to DateTime; `timestamptz` to DateTimeTz; and `varchar` to String. Nested (`list`, `struct`, `map`), `int128`, `uint128`, other time and timestamp widths, `blob`, `uuid`, `json`, `interval`, `variant`, `geometry` and any other type block inspection.

## Ossie model draft

Export produces an Ossie `0.3.0.dev0` model with one dataset per finding. A dataset's `name` and `source` are its logical name; fields use the mapped datatype and a double-quoted SQL column expression. The draft includes no physical paths, partitions, credentials, relationships, or descriptions. It is not an executable binding: keep the findings and arrange the logical sources separately. Export validates the entire input and fails without a partial model on any conflict or unverified finding.
