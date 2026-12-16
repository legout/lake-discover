# Discovery and bindings

lake-discover separates three questions: *what appears to be present*, *what can be verified about a chosen source now*, and *what logical model can be drafted from those observations*. It does not infer business meaning.

## A candidate is not a table

A scan lists names and markers; it sends no object GET or HEAD requests. An inventory describes coverage as well as candidates. A `complete` inventory means the required listings finished, not that every candidate is a valid table. Conversely, an incomplete inventory can still contain a useful selection; inspection rechecks the path to that selection rather than trusting its old status.

Delta and Iceberg markers prevent a raw-file fallback. A Hive hint describes a `key=value` layout, not proof that the files belong together. Numeric directories do not supply invented partition names. See [inventory kinds](../reference/documents.md#inventory).

## A finding is an observation at a point in time

Inspection re-lists the path from the root. Newly observed Delta or Iceberg evidence blocks the selection, even before marker confirmation. For Hive, it lists every directory first and checks that all leaves and schemas agree; only then can all file bindings be released.

A successful inspection requests exactly three ranges per selected file: `[0,4)` for the leading magic, `[N-8,N)` for the trailer, and `[N-8-L,N-8)` for the declared footer of length `L`. Checks can stop earlier on a failure. Each response must match the listed size, ETag, modification time and version, and the requested range and length. No full object is requested, and rows, statistics, and free metadata are not stored. There is no full-read fallback if the server ignores `Range`.

A changed or inaccessible source produces an incomplete finding; a proven layout, marker, name, format, or schema conflict is blocked. Neither carries a binding. A verified finding records exact files and schema as observed during that check, not a guarantee about future versions.

## A logical model is not a physical binding

Export works from findings alone, even when the lake is offline. It produces logical dataset/source names and fields, not storage paths or partition bindings. A consumer must supply the logical source. This separation prevents a plausible schema from silently selecting extra files.

The model was accepted by an Ossie validator and SDK at revision `225f0d1b666db3e32137b899aff8777097f5d960`; logical validity does not prove a dataset is executable.

## What was exercised

The local and synthetic MinIO acceptance covered Python 3.12 and 3.14, obstore 0.12.1 and PyArrow 26.0.1. In the example lake, an independent reader of the bound files summed 10 for `actual` and 50 for `sales`, excluding the unselected budget file. The scan used only `ListObjectsV2`; inspection used range requests for selected files; export succeeded after the store was switched off. Source keys, sizes and ETags were unchanged. The disposable-container driver is `tests/s3_acceptance.py` in the repository.

## Scope and limits

- Local storage and synthetic loopback MinIO were exercised; AWS, Azure, GCS, OneLake, versioned buckets, IAM-level denials, proxy environments, and broad Unicode-key behavior were not assessed.
- Listings can paginate and retry invisibly, and wide listings hold children in memory. Logical call limits are not HTTP-request, cost, time, or memory guarantees.
- S3 GET modification times have whole-second precision. A same-size, same-ETag rewrite within one second cannot be observed using the available identity fields.
- Delta commit detection recognizes 20-digit JSON names. Iceberg v1 layouts without `metadata/` are only recognized when a direct `*.metadata.json` is present.
- Local symlinks are never followed; skipped entries make the affected prefix incomplete.

Keep inventories and findings private: they contain observed names and paths. See the [CLI reference](../reference/cli.md) for root, connection, budget, and output restrictions.
