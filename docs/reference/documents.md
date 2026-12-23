# Documents and statuses

The package release on PyPI is **0.3.1**. This reference also describes the repository state after it: name families and the group marker, the `sampled` status with `sample` and `missing_in`, and column names kept as written with derived Ossie identifiers (spec 0005). These are unreleased and not in 0.3.1; the sections that describe them say so. Spec 0006 adds, also unreleased, empty columns (`empty_in`, `unknown`), `conflicts` and `name_families`. Inventories and searches use schema version 1; inspection findings use version 1 or 2 depending on the selection. `scan` and `inspect` default to YAML; use `--format json` for JSON. `find` defaults to a table; use `--output json` or `--output yaml` for a search document. The Python API returns dictionaries. These artifacts may contain sensitive names and paths.

## Inventory

The top-level fields are `version: 1`, `type: inventory`, `generated`, `root`, `connection`, `status`, `reason`, `listing_only`, `budget`, `used`, `unvisited`, and `candidates`.

`connection` contains `store` (`file` or `s3`), a public `ref` or null, and an S3 `endpoint` or null. `used` records calls and elapsed seconds. Candidates are sorted by path with root `.` first; their evidence and optional `children`, `partition_keys`, `format`, or `http_status` describe the listing.

| Kind | Status | Meaning |
| --- | --- | --- |
| `file` | `candidate` | One file; `format: parquet` is an extension hint, not a content check. A file of a name family in a pure group is not a `file` candidate. |
| `file-group` | `candidate` | A prefix containing only files. Select a group explicitly with `--as parquet-group` or `--as pydala`. `format: parquet` marks a pure group (see below); the members of its name families are not separate candidates, other files remain separate. |
| `hive` | `candidate` or `uncertain` | Two or more same-key `key=value` children, or one child respectively; deeper levels remain unverified. |
| `delta` / `delta-marker` | `candidate` / `blocked` | A `_delta_log/` with a 20-digit JSON commit / without such a commit. |
| `iceberg` / `iceberg-marker` | `candidate` / `uncertain` | A `*.metadata.json` found / a bare `metadata/` directory. Select either explicitly with `--as iceberg --metadata-path`. |
| `ducklake-marker` | `uncertain` | Unreleased (spec 0010 D1): a direct file named in full `ducklake-<uuid>.parquet` or `ducklake-<uuid>-delete.parquet` (UUID in any hex case). The folder is a table boundary of a DuckLake catalog without descendants: its files are no candidates, and the marker is no selection for any `--as` mode (exit code 2). See below. |
| `conflict` | `blocked` | Delta and Iceberg hints at one level, or one of them beside DuckLake data file names. |
| `numeric` | `uncertain` | Numeric directories; partition keys are not invented. |
| `mixed`, `unknown` | `candidate` | Prefix is traversed; direct files are separate candidates. |
| `empty` | `uncertain` | An empty listing cannot distinguish empty from non-existent. |
| `unknown` | `denied`, `not-found`, `error`, or `incomplete` | Listing failed or was not completed; not reported as empty. |

### DuckLake data file names

Unreleased (spec 0010 D1). The files of a DuckLake table are named `ducklake-<uuid>.parquet`, and its delete files `ducklake-<uuid>-delete.parquet`. A listing with such a direct name makes its folder a `ducklake-marker`, because the live set of the table is in the catalog, not in the folder: expired and deleted rows would be read as if they were current. `ducklake-marker` is a new inventory kind inside inventory version 1; old `file`, `file-group` and `hive` entries stay readable, **but a strict reader of an earlier release (0.3.1 and before) refuses the whole inventory** that holds the new kind. Only a complete, exact name counts (`ducklake-<uuid>-0.parquet`, `….parquet.bak` or a prefix or a short UUID do not), and a foreign file with such a name is blocked as well.

`inspect` blocks by itself, with a fresh listing and whatever the inventory says (also an inventory of 0.3.x): for a file, a group, a Hive dataset or a PyDala layout it lists every ancestor, the whole selection folder and every Hive leaf before `--files`, `--sample` and the first footer range, and any hit, also one that `--files` would leave out and one beside a single selected file, ends as `blocked` (exit code 3) without a range request; the reason points to `--as ducklake --catalog`. `export ossie` refuses a `file`, `hive`, `parquet-group` or `pydala` finding of an older release whose file list holds such a name; a `ducklake` finding is not affected.

Limits: the scan stops at Hive and numeric levels, so a partitioned table without a direct hit shows as a `hive` hint and only `inspect` finds the names below it; files registered by hand under other names and tables with only inlined data are not recognized; a name is evidence of a table, not a proof, and says nothing about which files are live.

### Pure groups and name families

Unreleased (development state, not in 0.3.1): inventories of 0.3.1 have no marker and list every file of a group as a candidate.

A `file-group` carries `format: parquet` when at least two direct files belong to it and all of them are Parquet by extension. This is the one prefix kind that may carry `format`; a folder with `_SUCCESS`, a PyDala sidecar or any other non-Parquet file, a subdirectory, a child the listing cannot represent safely (a signed-query name or a symbolic link, which also makes the prefix `incomplete`) or fewer than two files has no marker, and its files stay individual candidates. The marker is a hint from the listing, like the extension: it is not a content check.

Within a marked group, the files that share a base name form a name family of at least two files, and those files are not listed as `file` candidates: the group is the candidate. The base name is the file name without its extension, each UUID replaced by `<uuid>`, then each other run of digits by `#`. A file without a family stays a `file` candidate. The `evidence` of the group holds, after `files: N; whether they belong together is not visible from names`, up to ten lines `name family BASE: COUNT files, first EXAMPLE` (largest family first, then by base name; the example is the first file in path order), and one line `further name families: K, files: N` for the rest. A base name or example outside the plain name alphabet is written as `<name withheld>`. The lines are a hint from the listing and never a selection. A table shows the group as one row with its number of files and families.

Unreleased (spec 0006): the same families are also structured. A marked group carries `name_families: [{pattern, count, first}]`, the same up to ten families in the same order and with the same withholding as the evidence lines (`pattern` is the base name, `first` the first file in path order; either is `<name withheld>` outside the plain alphabet); a marked group without a family has `[]`. The families beyond ten are only counted in the evidence. `evidence` is unchanged and stays the display text. An inventory without the key stays valid.

A marker confirmation can itself carry a failure status. An inventory is `incomplete` if needed listings fail, budget limits stop work, names or symlinks are skipped, or prefixes remain `unvisited`. A blocked marker or empty result alone does not make it incomplete. A child name that carries a signed query (presigned-URL or SAS parameters) is skipped like an unrepresentable name: it never appears as a path, partition key or evidence, its prefix is `incomplete`, and no hint below it is selectable.

## Search

`find` returns or writes a search object with `version: 1`, `type: search`, `root`, `status`, `reason`, `used`, `unvisited`, and `matches`. The status, reason and coverage fields are those of the one scan it ran; `matches` holds the unmodified candidates that passed both filters, in inventory order. It replaces no inventory: to inspect a match, save the scan with `--inventory-out`.

A candidate matches a format when it is an individual Parquet file or Hive hint (`parquet`), or a Delta or Iceberg candidate including its weak marker (`delta`, `iceberg`). `parquet` also matches a pure group, found through its `format: parquet` marker; `--name` compares only the path of the group, never a name family. An inventory without the marker (from 0.3.1 or earlier) stays readable: there, a pure group is recognized through its individual `file` candidates (at least two, all Parquet, as many as the group has `children`). The command line scans afresh and never reads such an inventory for `find`; the fallback is reachable only through the Python function `lake_discover.inventory.project(inventory, name=…, format=…)`. A `ducklake` search is not a scan: see below. Without a format every candidate except `unknown`, `mixed` and `empty` matches. `--name` is a case-sensitive glob against the last path part; the root `.` is compared by the root name.

### DuckLake search

`find --format ducklake --catalog FILE` reads the catalog instead of scanning. Its search object has `version: 1`, `type: search`, `root`, `catalog` (the local file), `snapshot_id` (the newest snapshot, or null when the catalog could not be read), `status`, `reason`, `used`, an empty `unvisited`, and `matches`: one per live table of that snapshot with `path` (the table's data directory below the root), `kind: ducklake`, `status`, `schema`, `table` and `evidence`. A table whose data path cannot be resolved below the root is `blocked` with path `.` and the category in its evidence. A schema or table name outside the identifier alphabet (terminal control characters included) is never written: the match is `blocked` with that name null and the reason in its evidence, and the search is `incomplete` with the count of withheld names as its reason (exit code 3). The status is `complete` when the catalog was read, `incomplete` with the reason otherwise (also when the catalog is not a DuckLake catalog); exit code 3. The read is four calls (observed, copied into a private directory, read, observed again); `--name` is a glob for the table name.

## Inspection finding

Top-level fields are `version: 1`, `type: inspection`, `generated`, `root`, `connection`, `path`, `kind`, `name`, `status`, `reason`, `budget`, `used`, `partition_keys`, `files`, and `fields`. `used.range_bytes` is the sum of requested range lengths. A version 2 finding adds `binding`; a `parquet-group` finding also carries `sample`.

| Status | Meaning |
| --- | --- |
| `verified` | The selection passed; reason is null and a binding is present. |
| `blocked` | A marker, layout, name, format, or schema conflict was observed. |
| `incomplete` | Access, source identity, a range response, time, or budget prevented completion. |
| `sampled` | Only for `kind: parquet-group`: some of the selected files were read and are compatible. They describe only those files and bind nothing; see [explicit groups](#explicit-groups-version-2). |

Blocked and incomplete findings have a reason and empty `partition_keys`, `files`, and `fields`. A verified file finding binds exactly its selected file and no partition keys. A verified Hive finding binds all exact file paths and partition keys in path order. Partition values remain in the file paths, so `month=01` stays `01`. Fields appear in footer order, each with `name`, Parquet `physical` and `logical` types, `nullable`, and mapped Ossie `datatype`.

### Explicit groups: version 2

The version 2 binding of `parquet-group` and `pydala` is part of 0.3.1. Unreleased (development state, not in 0.3.1): the union schema, the `sampled` status, `sample` and `missing_in`. In 0.3.1, a group is `verified` only when every file has the identical schema.

`inspect --as parquet-group` selects the direct Parquet files of a flat group, all of them or those whose name matches `--files`, and checks them as described in the [CLI reference](cli.md#explicit-parquet-groups). `--as pydala` accepts a flat group or Hive layout and excludes only `_metadata`, `_common_metadata`, and `_file_metadata` at the selected dataset root. Those sidecars are never read or deserialized. Neither mode infers a catalog, snapshot, or ownership. Normal Hive inspection does not silently ignore the sidecars.

These selections emit `version: 2`, `kind: parquet-group` or `pydala`, a `binding: {format: parquet, path: <selected root>}`, `budget.max_metadata_bytes`, and `used.metadata_bytes` (zero for these selections). Blocked or incomplete findings have `binding: null` and empty lists. Export validates both version 1 and version 2 offline; the Ossie draft still needs a consumer to bind the exact files.

A `parquet-group` finding has four statuses and the keys `reason`, `binding`, `files`, `fields` and `sample`; PyDala findings carry neither `sample` nor `missing_in`, and keep the exact schema comparison.

| Status | `reason` | `binding` | `files` | `fields` | `sample` | Exit code |
| --- | --- | --- | --- | --- | --- | ---: |
| `verified` | null | the group | every selected file, sorted by path | the union schema | null | 0 |
| `sampled` | `sample: N of M files read` | null | the `N` files read | the union schema of those files | `{read: N, of: M}` | 3 |
| `blocked` | the category | null | empty | empty | null | 3 |
| `incomplete` | the category | null | empty | empty | null | 3 |

`verified` means every selected file was read and the footers are compatible. `sampled` means `N` of `M` files were read, the files at the indices the CLI reference gives, and compatible; it says nothing about the other files and is never exported. `blocked` covers a conflict in or between the files read (no shared column, `schema conflict` for a column with different Parquet types, a name that differs only in case), a selection with fewer than two files, and a foreign entry beside the Parquet files. `incomplete` covers a budget, deadline or access stop before the check ended, also during a sample, and a source that changed while it was read.

Every field of a `verified` or `sampled` group finding carries `missing_in`, the number of files read that lack the column. A column that is missing in some file is `nullable: true`; the fields are in the order of the first file read, then of first appearance. A finding of 0.3.x has neither `sample` nor `missing_in`: both stay valid, and absent keys mean every file was read and no column is missing.

**Empty columns** (unreleased, spec 0006). A column is *empty* in a file when the footer statistics of every row group show that all its values are null (`null_count == num_values`; `num_values` counts the nulls). Only the footer is read, never a row. An empty column says nothing about its type, because writers give an all-null column a type of their own (often `DOUBLE` without annotation):

- Empty against typed is compatible. The column takes the type of the files where it is not empty, is `nullable: true`, and `empty_in` counts the empty files. Two different types where neither column is empty still block (`DOUBLE` with values against `STRING`; no type widening).
- Equivalent integer notations are one type (unreleased, spec 0008). A signed full-width integer is written `INT32` or `INT64` without annotation by some writers and `INT32 INTEGER(32,true)` or `INT64 INTEGER(64,true)` by others, which the Parquet format defines as the same type. Comparing the files of a group treats them as equal: no `blocked`, no `widened` entry, and `conflicts` never lists such a pair. Only that pair is equal: `INTEGER(8|16,*)`, unsigned `INTEGER(32|64,false)` and `INT32` against `INT64` still block. The field keeps `physical` and `logical` as written in the first file where the column is typed, and `datatype` is `Integer` either way.
- Emptiness is read before a type mapping is required (a Parquet group only): an unannotated `BYTE_ARRAY` that has no Ossie datatype but not a single value in a file is empty like any other column, so beside a `STRING` it is a `String` and beside empty columns it is `unknown`; with a value, or without statistics, it blocks as before, and every other kind blocks as before.
- A column that is empty wherever it is present has no type: `unknown: true` with `physical`, `logical` and `datatype` set to null, `nullable: true`, and `empty_in` equal to the number of files that have it. The finding is `verified`, but `export ossie` refuses it and names the column.
- A footer without a null-count statistic (written without statistics, or an Arrow null column) does not show emptiness. It matters only when its type collides with another file's type: the finding is then `incomplete` with the reason `statistics missing: …` and not `blocked`. Without a collision the statistic plays no role, and a file with no row group has none.

Every field of a `parquet-group` finding carries `empty_in` (default 0) and `unknown` (default false) next to `missing_in`; Hive, PyDala, single files and the table formats carry neither and compare their schemas exactly as before.

#### Recorded types of empty files and the bound source

Unreleased (spec 0009 B1 to B4). Two keys are new, both additive and only on a `parquet-group` finding:

- `selection` at the finding: the glob of `--files` the group was selected with, or `null` for the whole group. A group finding written by an earlier release has no such key: it stays valid and exports unbound, but a bound export (`export ossie --bind`) refuses it, because nothing says which files it covers.
- `empty_types` at a field that is empty in some file (`empty_in > 0`; no key otherwise): the distinct physical and logical types of the files where the column is empty, in the notation of `conflicts` (`DOUBLE`, `INT64 INTEGER(64,true)`), sorted by physical type and then annotation, and the two notations of a signed full-width integer (spec 0008) are one type, listed once in the notation of the first empty file. The type of a column is the type of the files where it has values; `empty_types` is what the other files were written as, which no reader of the finding could know before. Offline validation refuses `empty_types` that is not a list of such names, that is empty, longer than `empty_in`, unsorted, with a repeated type (also in the other notation of an integer), or on any field of another kind.

`export ossie --bind` (`bind=True`) turns `source` into `read_parquet('<root>/<path>/<glob>')`: the root without its trailing slash (a local path or `s3://bucket/prefix`), the path of the finding (the point `.` of a group at the root is dropped), and `*.parquet` for a whole group or its `selection`; a single file binds to its path. A `'` in any of them is doubled. Nothing but this path stands in the model: never an endpoint, region, profile or key. The model **discloses the root** (a local path or the bucket and prefix) to whoever gets it.

The whole export is refused (nothing is written) when the dataset is not a Parquet file or group, or its root is not a local path or an S3 prefix; when a group finding records no `selection`; when the root or the path holds `*`, `?`, `[` or `]` (in S3 also `#`), or, for a group only, a backslash (DuckDB reads the exact path of a single file with a backslash as written, so a file binds, a group does not); when the glob holds a `/`, `**`, `[`, `]` or a backslash, or in S3 a `?` or `#` (only `*` and `?` in a file name are read by DuckDB as the check read them); when a file of the finding does not match the glob as DuckDB reads it (case-sensitive, so `*.parquet` does not take `X.PARQUET`; a name with a backslash is skipped by DuckDB's `*`); and when a column cannot be read losslessly. Only a type that was shown to come back from DuckDB 2.0.1 as the finding names it is allowed. Refused: a `DECIMAL` above 38 digits (DuckDB reads a `DOUBLE`, so `2**60 + 1` loses its last digit, also from a single file), a `DECIMAL` in a `BYTE_ARRAY` and a `TIME` adjusted to UTC (a `TIMETZ`, shifted to UTC), both not shown. A column that is empty in some file is read by DuckDB under one type for all files, so an empty file of another type than the column can change the values: a large `INT64` beside an empty `DOUBLE` becomes a `DOUBLE`. A column that is not a `String` is therefore refused when any entry of its `empty_types` differs from its own type (the two integer notations are equal), or when the finding records none (an older finding). A `String` column keeps its values beside an empty file of any type that has an Ossie datatype (measured, both file orders), but not beside an unannotated binary (`BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` without annotation: DuckDB reads the strings as `BLOB`), a `UUID` or a `JSON` (the read fails), and also not beside a type that was not shown; it is refused then, and also when an older finding records no `empty_types` at all. A backslash is refused in the root, the path, the glob and the file names of a group (DuckDB's glob finds nothing in a directory whose name holds one and skips such a file name), but not for a single file, whose exact path DuckDB reads as written (measured). These rules were measured against DuckDB 2.0.1 on local files, which also is the only evidence: S3 globbing is not exercised here.

A glob that carries control characters, more than 1024 characters or a signature (a signed-URL or SAS parameter, the rule for column names) is refused as `--files` (exit code 2 before any access; the value is never echoed or stored) and as `selection` in an offline finding (also without `--bind`); no refusal of the export quotes the glob, the root or the path.

At `inspect`, a local group is `blocked` when the real directory holds an entry that the store does not list (object_store hides a name that ends in `#` and digits, such as `a1.parquet#1`) and its name matches the glob that a bound source reads (`*.parquet`, or the `--files` glob): DuckDB would read a file that was never checked. The reason counts the entries and names none. An unlisted entry that matches no such glob changes nothing, and a remote store is not compared. This also changes an unbound inspection of a local group in that one case, from `verified` to `blocked`.

The binding is not a snapshot: a file added later that matches the glob is read as well and was never checked. A column left out with `--unknown skip` still shows in `SELECT *`.

**Structured conflicts.** A `parquet-group` finding carries `conflicts`, a list that is empty except for a `blocked` finding caused by a type conflict, where it holds the first conflict found: `{column, a: {type, file}, b: {type, file}}`. `type` is the physical type, followed by the annotation when there is one (`DOUBLE`, `BYTE_ARRAY STRING`), `a` is the first file read with that column typed and `b` the file that contradicts it. A column name or file path outside the plain name alphabet is `<name withheld>` here too. `reason` is unchanged and stays the display text.

The new keys are additive and the document keeps `version: 1` for inventories and findings: a reader that ignores unknown keys can ignore them. The strict validation of this package from before spec 0006 (0.3.1 and the development state before it) does not ignore them: it refuses a finding with `conflicts`, `empty_in` or `unknown` and an inventory with `name_families`.

#### Type widening to STRING

Unreleased (spec 0007). Real lakes drift: the same column is a `DOUBLE` with values in one file and a `STRING` in another, which is no empty column and still blocks. `inspect --as parquet-group --widen string` (Python `widen="string"`) accepts that case on request; without it every type conflict stays `blocked` as before and the document has none of the keys below. Any other value of `widen`, and `widen` with another kind than `parquet-group`, is invalid input (exit code 2, `ValueError`) before any access.

- A column is widened when the types of the files where it is not empty (see above) are exactly one `BYTE_ARRAY` with the `STRING` annotation and otherwise only numbers (`INT32`, `INT64`, `FLOAT`, `DOUBLE`, with or without an `INTEGER` annotation) or `BOOLEAN`. Every other combination stays `blocked` with the usual `conflicts` entry: `DOUBLE` against a timestamp, a decimal or a date, and two different number types without a string (`INT32` against `INT64`). A column that is empty in one file and a string in another is no widening: the rule of spec 0006 applies and nothing is listed. A footer without statistics that collides still ends as `incomplete`.
- The finding stays `verified` (or `sampled`, for the files read). The column is `String` with `physical: BYTE_ARRAY`, `logical: STRING` and `widened: true`; in a finding made with `widen` every field carries `widened`, `false` for the others. The finding carries `widened: [{column, from: [type names], to: "STRING"}]`, empty when nothing was widened. `from` names the number and boolean types the files held, sorted by physical type and then annotation (an unannotated type first), once each (the two notations of one integer are one type), in the notation of `conflicts` (`DOUBLE`, `INT32 INTEGER(8,true)`). `reason`, which is null for every other `verified` finding, is the display text `widened to STRING: column 'E' from DOUBLE; …`; it never quotes a name outside the plain alphabet, `column` in the list is the name as written.
- Numbers become text: the widened column is a string for every reader of the finding, and a number is only as readable as the consumer's cast makes it (`1.5` and `1.50` are different texts). The finding says nothing about the values.

Offline validation and export, additionally: `widened` only on a `parquet-group`, only as a list, entries only in a `verified` finding, each with `column`, a non-empty `from` of unique number or boolean types and `to: "STRING"`; the columns of the entries are exactly the fields with `widened: true`, such a field is `BYTE_ARRAY` `STRING`, the field flag and the finding key come together, and a `verified` finding has a `reason` exactly when it lists a widened column. Every source type and the string need a file of their own that has values in the column: `len(from) + 1 <= files - missing_in - empty_in`, and the two notations of one integer are not two sources.

The keys are additive and the document keeps `version: 1`, but older readers refuse them: the strict validation of 0.3.1 and of the development state before spec 0007 rejects `widened` in a finding and in a field. Findings without `widen` are unchanged and valid for every reader. The same holds for `selection` and `empty_types` (spec 0009, see above): **a strict older reader rejects a group finding that carries either key**, and every new group finding does (`selection`, also when it is `null`); only a finding without an empty file is free of `empty_types`.

Offline validation and export refuse:

- a `sampled` finding, of any kind, and a `sample` that is not null;
- `sample` on any kind other than `parquet-group`, and `missing_in` outside the fields of a `parquet-group`;
- a `missing_in` that is not smaller than the number of `files`, that is negative or not an integer, or that is above zero for a column with `nullable: false`;
- `empty_in` or `unknown` outside the fields of a `parquet-group`, an `empty_in` above the number of files that have the column, above zero for a column with `nullable: false`, an `unknown` column with a type, and a column that is empty wherever it is present without `unknown: true` (or the reverse);
- `conflicts` on any kind other than `parquet-group`, entries that are not `{column, a: {type, file}, b: {type, file}}`, and entries in a finding that is not `blocked`;
- an inconsistent `widened` (see [type widening](#type-widening-to-string));
- `selection` on any kind other than `parquet-group`, an empty or non-text `selection`, and `empty_types` that is malformed (see [recorded types](#recorded-types-of-empty-files-and-the-bound-source));
- a group in which every column is missing in at least one file, because such a check would have ended as `blocked` (no shared column).

### Column names

Unreleased (development state, not in 0.3.1): 0.3.1 blocks every column name outside `[A-Za-z_][A-Za-z0-9_]{0,127}`.

Every Parquet column appears in `fields[].name` exactly as written: with digits (`487`), spaces (`order number`), brackets or quotes, and also non-ASCII text. This holds for files, Hive datasets, groups, PyDala layouts and the table formats. Inspection still blocks, and offline validation and export refuse, a name that is empty, that has control characters or more than 1024 characters, that carries a signature (a recognizable signed URL or a signature or SAS parameter), or that differs from another column of the dataset only in letter case. Reasons never quote a name outside the plain name alphabet; they say `<name withheld>` or give the column's position. Partition keys taken from directory names keep their earlier rule. A reader from before this change (0.3.1 and earlier) refuses a finding that carries such a name.

The identifier in the Ossie draft is derived from the name only at export (see below); the finding stays unchanged.

### Delta tables: version 2

`inspect --as delta` binds the current state of a Delta table from its log alone; the [CLI reference](cli.md#delta-tables) lists the supported subset. The finding has `kind: delta`, `partition_keys` (the table's partition columns, which are also table columns), `files` (the active data files, sorted and relative to the scan root; they are never opened) and `fields` whose `physical` type is the Delta type string, for example `long` or `decimal(12,2)`, with `logical: null`. `budget.max_metadata_bytes` bounds every log object of the inspection cumulatively; `used.metadata_bytes` is the log bytes requested and equals `used.range_bytes`.

A verified finding carries `binding: {format: delta, path: <table root>, table_id: <id>, version: N}`: the stable table id from the metadata action and the version the log resolved. Blocked and incomplete findings have `binding: null` and empty lists; their `reason` names categories, never the segments of a rejected data path. Export validates the binding strictly offline: format, root, table id and version must agree with the finding, every file must be a plain relative path below the root, every partition key must be a column, and a Delta datatype must follow from the Delta type. The Ossie draft still binds only the logical name; a consumer needs the table id and version to bind the exact state.

### Iceberg tables: version 2

`inspect --as iceberg --metadata-path …` binds the snapshot that the confirmed metadata file names; the [CLI reference](cli.md#iceberg-tables) lists the supported subset. The finding has `kind: iceberg`, `partition_keys` (the source columns of the snapshot's identity partition spec), `files` (the live data files of the snapshot, sorted and relative to the scan root; they are never opened) and `fields` whose `physical` type is the Iceberg type string, for example `long` or `decimal(12,2)`, with `logical: null`. `budget.max_metadata_bytes` bounds the metadata file, manifest list and manifests of the inspection cumulatively, including a four-byte signature read before each Avro object is fetched whole; `used.metadata_bytes` is the bytes requested and equals `used.range_bytes`.

A verified finding carries `binding: {format: iceberg, path: <table root>, table_uuid: <uuid>, metadata_path: <confirmed metadata file, relative to the scan root>, snapshot_id: N}`: the stable table uuid from the metadata and the snapshot the confirmed file names. Blocked and incomplete findings have `binding: null` and empty lists; their `reason` names categories, never the segments of a rejected location. Export validates the binding strictly offline: format, root, uuid, the confirmed file below the root and a non-negative snapshot id must agree with the finding, every file must be a plain relative path below the root, every partition key must be a column, and an Iceberg datatype must follow from the Iceberg type. The Ossie draft still binds only the logical name; a consumer needs the table uuid and the snapshot id to bind the exact state.

### DuckLake tables: version 2

`inspect --as ducklake --catalog FILE --schema S --table T` binds one table of a local DuckLake catalog at its newest snapshot; the [CLI reference](cli.md#ducklake-tables) lists the supported subset. The finding has `kind: ducklake`, no `partition_keys`, `files` (the live data files of that snapshot, sorted and relative to the scan root; they are never opened) and `fields` whose `physical` type is the DuckLake type string, for example `int64` or `decimal(12,2)`, with `logical: null`. The finding's `path` is the table's data directory below the root. `budget.max_metadata_bytes` must admit the catalog's size (write-ahead log included) before anything is read; `used.metadata_bytes` is that size as copied from the source and equals `used.range_bytes` (the connection reads a private copy and adds no source bytes; `used.calls` is four for a complete read).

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

Export produces an Ossie `0.3.0.dev0` model with one dataset per finding. Only a `verified` finding is exported; `blocked`, `incomplete` and `sampled` findings are refused. A dataset's `name` is its logical name, and so is its `source` unless the export is bound (`--bind`, below). Each field has an identifier, the mapped datatype and a SQL expression:

- The identifier is the Parquet name itself when it matches `[A-Za-z_][A-Za-z0-9_]{0,127}`. Otherwise it is derived: every other character becomes `_`, a result that starts with a digit gets a `c` in front, and it is cut to 128 characters. `487` becomes `c487`, `order number` becomes `order_number` and `Messwert [mm]` becomes `Messwert__mm_`.
- The expression is the Parquet name in double quotes with each embedded double quote doubled, and nothing else: `"487"`, `"order number"` and `"a"" + ""b"` for the name `a" + "b`, whose identifier is `a_____b`.
- A column with `unknown: true` (empty in every file read) refuses the whole export and is named in the error: it has no type to release.
- A widened column (spec 0007, `widened: true`) is a `String` whose expression is `CAST("<name>" AS VARCHAR)`, the name quoted as above, and whose `description` says that it was widened to STRING from the listed types and cast to text. It is the only field with a description. A reader that does not know the widening sees the type `String`; numbers become text.
- Two fields of one dataset with the same identifier, letter case ignored (`a-b` and `a_b`), refuse the whole export, also beside other valid findings. Nothing is renamed silently; the findings stay `verified`.

Unless `--bind` is given, the draft includes no physical paths, partitions, credentials or relationships, and no descriptions except the note on a widened column. It is not an executable binding: keep the findings and arrange the logical sources separately. With `--bind` the `source` is `read_parquet('<root>/<path>/<glob>')` for a Parquet file or group and discloses the root (see [recorded types of empty files and the bound source](#recorded-types-of-empty-files-and-the-bound-source)); nothing else changes. Export validates the entire input and fails without a partial model on any conflict or unverified finding.
