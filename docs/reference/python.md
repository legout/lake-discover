# Python API reference

The public exports are `scan`, `inspect`, `export_ossie`, and the CLI entry point `main` from `lake_discover`. The first three functions use plain dictionaries for inventories, findings, and model drafts; they do not write documents. `scan` and `inspect` are asynchronous; `export_ossie` is synchronous.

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

The example requires the `parquet` extra. `inspect` validates that root and connection parameters match the saved inventory. An incomplete inventory may still contain an inspectable candidate.

## `scan`

```python
async def scan(
    root: str, *,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
) -> dict
```

Returns an inventory after listing one root. It does not read object contents.

## `inspect`

```python
async def inspect(
    root: str, inventory: dict, *,
    path: str, name: str,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
    max_footer_bytes: int = 16777216,
) -> dict
```

Returns one inspection finding, including a status. It re-lists the selection and checks Parquet metadata; it never writes to the source. Install the `parquet` extra for this function.

## `export_ossie`

```python
def export_ossie(findings: list[dict], *, model: str) -> dict
```

Returns an Ossie `0.3.0.dev0` model draft from a non-empty list of verified findings. All inputs are validated before a model is returned; the function does not access storage.

## `main`

`main(argv: list[str] | None = None) -> None` runs the CLI, using process arguments when `argv` is `None`. It reads and writes local documents and exits via `SystemExit`; see [exit codes](cli.md#exit-codes).

## Errors and parameters

Invalid arguments, documents, selections, or export conflicts raise `ValueError`. A missing Parquet extra raises `ImportError` before storage access. Async cancellation propagates as `asyncio.CancelledError`. An inaccessible or changed source can instead be reported in the returned status and reason; check the result, not just exceptions.

For option meanings, valid names, roots and budgets, see the [CLI reference](cli.md). Python uses `deadline_s` and `call_timeout_s` in place of the CLI's `--deadline` and `--call-timeout`. The [document reference](documents.md) describes returned dictionaries.
