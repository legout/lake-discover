# Discover a local Parquet file

In this tutorial you will create a small Parquet file, discover it, inspect its schema, and export an Ossie model draft. The lake and results are temporary and separate.

## 1. Set up the project

In a shell with [uv](https://docs.astral.sh/uv/), install the CLI from PyPI with the Parquet extra (Python 3.12+):

```sh
uv tool install "lake-discover[parquet]==0.4.0"
```

If you already installed all extras, skip this command. The sample generator below runs in a separate environment.

## 2. Create a sample lake

```sh
export WORK="$(cd "$(mktemp -d)" && pwd -P)"
mkdir "$WORK/lake"

uv run --no-project --with pyarrow python - <<'PY'
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

path = Path(os.environ["WORK"]) / "lake" / "sales.parquet"
pq.write_table(pa.table({"amount": [10, 20]}), path)
print(path)
PY
```

`pwd -P` uses the physical path: lake-discover rejects local roots containing symbolic links, including macOS's `/tmp` alias.

## 3. Scan

```sh
lake-discover scan "$WORK/lake" \
  --format json --out "$WORK/inventory.json"
```

Open `$WORK/inventory.json`. Its status is `complete`, and its candidates include `sales.parquet` as a file. The scan lists names; it does not read the file.

## 4. Inspect the selected file

```sh
lake-discover inspect "$WORK/lake" "$WORK/inventory.json" \
  --path sales.parquet --name sales --out "$WORK/sales.yaml"
```

Open `$WORK/sales.yaml`. Its status is `verified`, its `files` list contains `sales.parquet`, and its `fields` include `amount`. Only Parquet metadata ranges are read, not the rows. The finding records the observed file binding and schema.

## 5. Export the model

```sh
lake-discover export ossie "$WORK/sales.yaml" \
  --model demo --out "$WORK/demo.ossie.yaml"
```

Open `$WORK/demo.ossie.yaml`. It contains a `demo` model with a dataset named `sales`, its logical source `sales`, and the field `amount`. Export reads the finding, not the lake. A consumer must supply the logical source: the model is not a physical binding.

The output files are outside the lake. Output paths must be new; choose new names or remove these tutorial files before repeating the commands. When finished, remove the temporary directory with `rm -r "$WORK"`.

Next, [inspect an existing lake](../how-to/inspect-lake.md) or learn [what a finding guarantees](../explanation/discovery.md).
