# Python API reference

The public exports are `scan`, `find`, `inspect`, `export_ossie`, `export_sql`, and the CLI entry point `main` from `lake_discover`. The first four functions use plain dictionaries for inventories, search results, findings, and model drafts; `export_sql` returns text. None of them writes documents. `scan`, `find` and `inspect` are asynchronous; `export_ossie` and `export_sql` are synchronous.

```python
import asyncio
from lake_discover import export_ossie, inspect, scan

async def run():
    root = "/data/lake"
    inventory = await scan(root)
    finding = await inspect(
        root, inventory, path="finance/actual.parquet", name="actual"
    )
    if finding["status"] != "verified":
        raise RuntimeError(finding["reason"])
    return export_ossie([finding], model="finance")

model = asyncio.run(run())
```

Run `uv add 'lake-discover[parquet]'` in your Python project. A `uv tool` installation makes the CLI available but does not add the library to your project. `inspect` validates that root and connection parameters match the saved inventory. An incomplete inventory may still contain an inspectable candidate.

## `scan`

```python
async def scan(
    root: str, *,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
) -> dict
```

Returns an inventory after listing one root. It does not read object contents. For S3 roots, `access_key_id` with `secret_access_key` and an optional `session_token` is the direct credential mode; without them the two static environment keys are used. `profile` binds one AWS profile and its configured chain, `auth="aws-chain"` the SDK's default chain; both need the `aws` extra and raise `ImportError` without it. `region` selects the signing region. Invalid or mixed options raise `ValueError` before any store is opened; credentials are never part of the returned dictionary.

## `find`

Use `await find(root, name='*.parquet', format='parquet')` to get filtered `matches`. Check `status` before treating an empty result as evidence that nothing matched. For inspection, use the inventory from `await scan(root)` instead. Python `find` does not return the underlying inventory; the CLI can save it in the same pass with `--inventory-out`. To search an inventory you already hold (for example one saved by 0.3.1 or earlier, which has no `format: parquet` marker on its groups), call the pure function `lake_discover.inventory.project(inventory, name=…, format=…)`: it lists nothing, takes the same filters and recognizes a pure group by the marker or, without it, through its individual `file` candidates. It is not one of the public exports.

```python
async def find(
    root: str, *,
    name: str | None = None,
    format: str | None = None,
    catalog: str | None = None,
    max_metadata_bytes: int | None = None,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
) -> dict
```

Returns a search object after exactly one scan: `name` is a case-sensitive glob for the last path part (for `.` the root name), `format` one of `"parquet"`, `"delta"`, `"iceberg"`. It reads no object contents and writes nothing; the same connection and limit keywords as `scan` apply. Invalid filters or options raise `ValueError` before any request. With `format="ducklake"` and `catalog` (a local DuckDB file) it reads that catalog's newest snapshot instead of scanning and `name` is a glob for the table name; `max_metadata_bytes` (default 64 MiB) bounds the catalog size that is opened. Both are refused without the other, as is `max_metadata_bytes` for a scan.

## `inspect`

```python
async def inspect(
    root: str, inventory: dict | None, *,
    path: str | None = None, name: str,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
    max_footer_bytes: int = 16777216,
    max_metadata_bytes: int = 67108864,
    as_format: str | None = None,
    metadata_path: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    files: str | None = None,
    sample: int | None = None,
) -> dict
```

Returns one inspection finding, including a status. It re-lists the selection and checks Parquet metadata; it never writes to the source. Install the `parquet` extra for this function, except for an Iceberg table (no extra) or a DuckLake table (`ducklake` extra). `path` is required unless a DuckLake table is selected. `files` and `sample` select and sample a Parquet group; they are unreleased development state, not in the 0.3.1 package (see [Explicit Parquet groups](#explicit-parquet-groups)).

## `export_ossie`

```python
def export_ossie(findings: list[dict], *, model: str, unknown: str = "error", bind: bool = False) -> dict
```

Returns an Ossie `0.3.0.dev0` model draft from a non-empty list of verified findings. All inputs are validated before a model is returned; the function does not access storage. A column that is empty in every file read (`unknown: true`) has no type: `unknown="error"` (default) raises `ValueError` naming it, `unknown="skip"` leaves it out and names it in the description of its dataset; any other value raises `ValueError`. The CLI option is `export ossie --unknown error|skip`.

`bind=True` (unreleased, spec 0009; CLI `export ossie --bind`) writes each dataset's `source` as `read_parquet('<root>/<path>/<glob>')` for a Parquet file or a Parquet group of a local path or an S3 prefix, and raises `ValueError` for everything it cannot bind exactly (see the [CLI reference](cli.md) and [documents](documents.md#recorded-types-of-empty-files-and-the-bound-source)); anything other than a `bool` raises as well. The model then discloses the root, so treat it like the path itself. `bound_source` of `lake_discover.ossie` is the one function that forms it. Without `bind` the model is what it was.

## `export_sql`

```python
def export_sql(findings: list[dict], *, unknown: str = "error") -> str
```

Unreleased, spec 0011. Returns a script with one `CREATE VIEW` per verified finding, over the exact file list of the finding, from the findings alone: it contacts no storage, imports no DuckDB and writes nothing. Any input it cannot turn into a view exactly raises `ValueError` and nothing is produced (the cases are listed under `export duckdb` in the [CLI reference](cli.md)). `unknown` is as in `export_ossie`. S3 files get a comment that the one who runs the script creates the secret; the script never holds an endpoint, profile or key. The `.duckdb` file that the CLI can build instead is not offline and has no Python function.

## `main`

`main(argv: list[str] | None = None) -> None` runs the CLI, using process arguments when `argv` is `None`. It reads and writes local documents and exits via `SystemExit`; see [exit codes](cli.md#exit-codes).

## Errors and parameters

Invalid arguments, documents, selections, or export conflicts raise `ValueError`. A missing Parquet extra raises `ImportError` before storage access. Async cancellation propagates as `asyncio.CancelledError`. An inaccessible or changed source can instead be reported in the returned status and reason; check the result, not just exceptions.

For option meanings, valid names, roots and budgets, see the [CLI reference](cli.md). Python uses `deadline_s` and `call_timeout_s` in place of the CLI's `--deadline` and `--call-timeout`. The [document reference](documents.md) describes returned dictionaries.

## Azure

`scan`, `find` and `inspect` accept `account="NAME"` and `auth="azure-default"` for an `az://container/prefix/` root (the optional extra `azure`; `ImportError` without it). Both are required together and are rejected for any other root; `profile`, `region` and key arguments and `endpoint_url`/`allow_http` are rejected for `az://`. The returned root is `az://account/container/prefix/` with `connection["store"] == "az"`. Tokens come from `DefaultAzureCredential` and are never part of a document.

## OneLake

`scan`, `find` and `inspect` accept `onelake://workspace-id/item-id/Files/prefix/` with `auth="azure-default"` (extra `azure`); `account`, `profile`, `region`, key arguments, `endpoint_url` and `allow_http` are rejected for it. Results carry `connection["store"] == "onelake"` and no endpoint.

## Explicit Parquet groups

`await inspect(root, inventory, path="finance/", name="finance", as_format="parquet-group")` checks the direct Parquet files in the selected flat group. `as_format="pydala"` accepts a flat group or Hive layout and excludes only `_metadata`, `_common_metadata`, and `_file_metadata` at the dataset root; it never opens or deserializes those sidecars. Other files and table markers block verification. Without an explicit mode, the existing single-file and strict Hive behavior remains.

These modes produce a version 2 finding with exact sorted file paths and a Parquet root binding. An optional `max_metadata_bytes` defaults to 64 MiB; these modes read no metadata objects. `export_ossie` validates v1 and v2 findings offline and emits logical names, not an executable physical binding.

For a Parquet group, two keywords narrow and sample the check. Unreleased development state: `files=` and `sample=` are not in the 0.3.1 package, whose `inspect()` raises `TypeError` for them; use a checkout (`uv run --locked`). The same holds for the `sampled` status, `missing_in`, `empty_in`, `unknown`, `conflicts`, `name_families` and column names kept as written.

```python
finding = await inspect(
    root, inventory, path="raw/", name="results", as_format="parquet-group",
    files="results_2*", sample=20,
)
```

- `files` is a case-sensitive glob on the file names without their path; at least two files must match, otherwise the finding is `blocked` without any footer access.
- `sample` is an integer from 2 to 1000: that many files, spread over the selection sorted by path with the first and the last included, are read instead of all. A `sample` of at least the number of selected files reads all of them.
- An empty or non-string `files`, a `sample` outside 2 to 1000 or of another type (`bool` and `float` included), either keyword with another `as_format`, and a selection that is no pure group (for example a candidate path that is a member of a name family, or a folder with a foreign entry in an inventory made by this version) raise `ValueError` before any storage access. Only an inventory made by 0.3.1 or earlier gets a fresh listing for a group without the marker; the [CLI reference](cli.md#old-inventories) describes both cases.
- The finding has `status` `verified`, `sampled`, `blocked` or `incomplete`, and the keys `reason`, `binding`, `files`, `fields` and `sample`. Every field carries `missing_in`, `empty_in` and `unknown`, and the finding carries `conflicts` (empty unless a type conflict blocked it; unreleased, spec 0006: a column that is empty in a file does not conflict with a typed one, and `export_ossie` refuses a column that is empty in every file read and names it). A `sampled` finding has `binding: None`, `sample: {"read": N, "of": M}` and the files and union schema of the files read; it is refused by `export_ossie` with `ValueError`. Only `verified` is exported. The [documents reference](documents.md#explicit-groups-version-2) lists the keys and the offline validation rules.

- `widen="string"` (unreleased, spec 0007; the only value, `None` by default, only with `as_format="parquet-group"`; anything else raises `ValueError` before any storage access) turns a column that is one string type and otherwise numbers or booleans in the files into a `String` column instead of a type conflict. The finding stays `verified` and lists it in `widened: [{"column", "from", "to": "STRING"}]` with `widened` on every field and the display text in `reason`; `export_ossie` writes `CAST("<name>" AS VARCHAR)` for it and describes the widening in the field. Numbers become text. Every other combination, for example `DOUBLE` against a timestamp, stays `blocked`. Strict readers of 0.3.1 and earlier refuse the new keys; without `widen` the document is unchanged. See [documents](documents.md#type-widening-to-string).

The CLI writes the same document as `inspect` for the same arguments, apart from `generated` and `used`.

## Delta tables

`await inspect(root, inventory, path="orders/", name="orders", as_format="delta")` binds the current state of a Delta table from its log alone: classic checkpoints and the contiguous commits above them, or every commit from 0, under the cumulative `max_metadata_bytes` (default 64 MiB, checked before any log object is fetched). It is the same selection as `--as delta`; the [CLI reference](cli.md#delta-tables) lists the supported subset and [documents](documents.md#delta-tables-version-2) the version 2 finding with its `table_id` and `version` binding. Data files are never opened. The `parquet` extra is required (`ImportError` before any storage access).

## Iceberg tables

`await inspect(root, inventory, path="orders/", name="orders", as_format="iceberg", metadata_path="metadata/00002-….metadata.json")` binds the snapshot that the confirmed metadata file names: the caller gives the file relative to the table root, and only it, the snapshot's manifest list and that list's manifests are read, each Avro object whole after a four-byte signature read, under the cumulative `max_metadata_bytes` (default 64 MiB, admitted per stage before the read). It is the same selection as `--as iceberg --metadata-path`; the [CLI reference](cli.md#iceberg-tables) lists the supported subset and [documents](documents.md#iceberg-tables-version-2) the version 2 finding with its `table_uuid`, `metadata_path` and `snapshot_id` binding. Data files are never opened. No optional extra is needed: the standard library decodes the JSON and Avro metadata. `metadata_path` is required for `as_format="iceberg"` and rejected for every other mode; both raise `ValueError` before any storage access.

## DuckLake tables

`await find(root, format="ducklake", catalog="/lake/lake.ducklake", name="orders")` reads the live tables of the newest snapshot of a local DuckLake catalog; the root is never listed and the matches carry `schema`, `table` and the table's data directory as `path`. `await inspect(root, None, name="orders", as_format="ducklake", catalog="/lake/lake.ducklake", schema="main", table="orders")` binds that table: `inventory` is `None`, `path` is derived, and `catalog`, `schema` and `table` are refused for every other mode (as are `inventory` and `path` for this one); all raise `ValueError` before anything is touched. The source is observed before the copy and after the read and its size must fit `max_metadata_bytes` (default 64 MiB) before anything is read; only a verified private copy of it is opened read-only by the `ducklake` extra, in one transaction. It is the same selection as `--as ducklake`; the [CLI reference](cli.md#ducklake-tables) lists the supported subset and [documents](documents.md#ducklake-tables-version-2) the version 2 finding with its `schema`, `table`, `table_id` and `snapshot_id` binding. Data files are never opened. The root must be local.

## Google Cloud Storage

`scan`, `find` and `inspect` accept `gs://bucket/prefix/` with `auth="gcp-adc"` (extra `gcs`; `ImportError` without it); `account`, `profile`, `region`, key arguments, `endpoint_url` and `allow_http` are rejected for it. Results carry `connection["store"] == "gs"` and no endpoint.
