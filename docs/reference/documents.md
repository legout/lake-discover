# Documents and statuses

Scan returns or writes an inventory; inspect returns or writes an inspection finding. Both use version 1. YAML and JSON represent the same data. The CLI writes YAML by default, while the Python API returns dictionaries. These artifacts may contain sensitive names and paths.

## Inventory

The top-level fields are `version: 1`, `type: inventory`, `generated`, `root`, `connection`, `status`, `reason`, `listing_only`, `budget`, `used`, `unvisited`, and `candidates`.

`connection` contains `store` (`file` or `s3`), a public `ref` or null, and an S3 `endpoint` or null. `used` records calls and elapsed seconds. Candidates are sorted by path with root `.` first; their evidence and optional `children`, `partition_keys`, `format`, or `http_status` describe the listing.

| Kind | Status | Meaning |
| --- | --- | --- |
| `file` | `candidate` | One file; `format: parquet` is an extension hint, not a content check. |
| `file-group` | `candidate` | A prefix containing only files; select a file, not the group. |
| `hive` | `candidate` or `uncertain` | Two or more same-key `key=value` children, or one child respectively; deeper levels remain unverified. |
| `delta` / `delta-marker` | `candidate` / `blocked` | A `_delta_log/` with a 20-digit JSON commit / without such a commit. |
| `iceberg` / `iceberg-marker` | `candidate` / `uncertain` | A `*.metadata.json` found / a bare `metadata/` directory. |
| `conflict` | `blocked` | Delta and Iceberg hints at one level. |
| `numeric` | `uncertain` | Numeric directories; partition keys are not invented. |
| `mixed`, `unknown` | `candidate` | Prefix is traversed; direct files are separate candidates. |
| `empty` | `uncertain` | An empty listing cannot distinguish empty from non-existent. |
| `unknown` | `denied`, `not-found`, `error`, or `incomplete` | Listing failed or was not completed; not reported as empty. |

A marker confirmation can itself carry a failure status. An inventory is `incomplete` if needed listings fail, budget limits stop work, names or symlinks are skipped, or prefixes remain `unvisited`. A blocked marker or empty result alone does not make it incomplete. A child name that carries a signed query (presigned-URL or SAS parameters) is skipped like an unrepresentable name: it never appears as a path, partition key or evidence, its prefix is `incomplete`, and no hint below it is selectable.

## Search

`find` returns or writes a search object with `version: 1`, `type: search`, `root`, `status`, `reason`, `used`, `unvisited`, and `matches`. The status, reason and coverage fields are those of the one scan it ran; `matches` holds the unmodified candidates that passed both filters, in inventory order. It replaces no inventory: to inspect a match, save the scan with `--inventory-out`.

A candidate matches a format when it is an individual Parquet file or Hive hint (`parquet`), or a Delta or Iceberg candidate including its weak marker (`delta`, `iceberg`). Without a format every candidate except `unknown`, `mixed` and `empty` matches. `--name` is a case-sensitive glob against the last path part; the root `.` is compared by the root name.

## Inspection finding

Top-level fields are `version: 1`, `type: inspection`, `generated`, `root`, `connection`, `path`, `kind`, `name`, `status`, `reason`, `budget`, `used`, `partition_keys`, `files`, and `fields`. `used.range_bytes` is the sum of requested range lengths.

| Status | Meaning |
| --- | --- |
| `verified` | The selection passed; reason is null and a binding is present. |
| `blocked` | A marker, layout, name, format, or schema conflict was observed. |
| `incomplete` | Access, source identity, a range response, time, or budget prevented completion. |

Blocked and incomplete findings have a reason and empty `partition_keys`, `files`, and `fields`. A verified file finding binds exactly its selected file and no partition keys. A verified Hive finding binds all exact file paths and partition keys in path order. Partition values remain in the file paths, so `month=01` stays `01`. Fields appear in footer order, each with `name`, Parquet `physical` and `logical` types, `nullable`, and mapped Ossie `datatype`.

## Parquet type mapping

The logical annotation takes precedence but must fit its physical type. Unannotated Boolean, INT32/INT64, FLOAT/DOUBLE map to Boolean, Integer, and Float respectively. Supported annotations are STRING → String, DECIMAL → Decimal, INTEGER → Integer, DATE → Date, TIME → Time, and TIMESTAMP → DateTime or DateTimeTz according to its UTC flag.

For example, DATE requires INT32; INTEGER widths 8/16/32 require INT32 and 64 requires INT64. TIME units must match the physical width. Decimal precision is bounded by the physical capacity: 9 for INT32, 18 for INT64, 14 for FIXED_LEN_BYTE_ARRAY(6), 76 for 32 bytes, and no fixed cap for BYTE_ARRAY. Physical and logical strings must use complete Parquet notation. Unsupported or incompatible types, nested or repeated columns, and conflicting names block inspection.

## Ossie model draft

Export produces an Ossie `0.3.0.dev0` model with one dataset per finding. A dataset's `name` and `source` are its logical name; fields use the mapped datatype and a double-quoted SQL column expression. The draft includes no physical paths, partitions, credentials, relationships, or descriptions. It is not an executable binding: keep the findings and arrange the logical sources separately. Export validates the entire input and fails without a partial model on any conflict or unverified finding.
