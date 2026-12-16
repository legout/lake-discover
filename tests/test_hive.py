"""M4: one Hive selection as one dataset (I2–I4): the Z2 lake of A1, layout conflicts, budget end, schemas."""

import asyncio
import decimal
import json
import shutil
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from recording import run

import lake_discover
from lake_discover import export_ossie, inspect
from lake_discover.inventory import scan, select_candidate

AMOUNT = pa.field("amount", pa.decimal128(12, 2), nullable=False)
COMMIT = "00000000000000000000.json"
EXPECTED_FIELD = {"name": "amount", "physical": "FIXED_LEN_BYTE_ARRAY(6)", "logical": "DECIMAL(12,2)", "nullable": False, "datatype": "Decimal"}


def write(path, value="1.00", field=AMOUNT):
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([field])
    row = {"amount": decimal.Decimal(value)} if pa.types.is_decimal(field.type) else {"amount": field is None}
    pq.write_table(pa.Table.from_pylist([row], schema=schema), path)
    return path


def z2_lake(root):
    """The lake of Z2/A1: actual 10, budget 900, sales 20 and 30 — all with the I4 column."""
    write(root / "finance" / "actual.parquet", "10.00")
    write(root / "finance" / "budget.parquet", "900.00")
    write(root / "sales" / "year=2025" / "month=01" / "a.parquet", "20.00")
    write(root / "sales" / "year=2026" / "month=02" / "b.parquet", "30.00")
    return root


def footer_length(path) -> int:
    return struct.unpack("<i", path.read_bytes()[-8:-4])[0]


def test_z2_cli_path_binds_10_and_50_not_910(tmp_path, capsys):
    root = z2_lake(tmp_path / "lake")
    out = tmp_path / "out"
    out.mkdir()
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root), "--format", "json", "--out", str(out / "inventory.json")])
    assert code.value.code == 0
    inv = json.loads((out / "inventory.json").read_text())
    assert [(c["path"], c["kind"], c["status"]) for c in inv["candidates"] if c["kind"] in ("file", "hive")] == [
        ("finance/actual.parquet", "file", "candidate"), ("finance/budget.parquet", "file", "candidate"), ("sales/", "hive", "candidate"),
    ]
    for args, name in (("finance/actual.parquet", "actual"), ("sales/", "sales")):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["inspect", str(root), str(out / "inventory.json"), "--path", args, "--name", name, "--out", str(out / f"{name}.yaml")])
        assert code.value.code == 0 and capsys.readouterr().out == ""
    actual = yaml.safe_load((out / "actual.yaml").read_text())
    sales = yaml.safe_load((out / "sales.yaml").read_text())
    assert (actual["status"], actual["files"], actual["partition_keys"]) == ("verified", ["finance/actual.parquet"], [])
    assert (sales["status"], sales["kind"], sales["path"], sales["name"]) == ("verified", "hive", "sales/", "sales")
    assert sales["partition_keys"] == ["year", "month"]  # in path order
    assert sales["files"] == ["sales/year=2025/month=01/a.parquet", "sales/year=2026/month=02/b.parquet"]  # '01' stays '01'
    assert sales["fields"] == actual["fields"] == [EXPECTED_FIELD]
    assert sales["used"]["calls"] == 12  # 6 listings (root, sales, 2 branches, 2 leaves) + 2 files × 3 ranges
    assert sales["used"]["range_bytes"] == 2 * (4 + 8 + footer_length(root / "sales" / "year=2025" / "month=01" / "a.parquet"))  # magic, trailer and footer per file
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(out / "actual.yaml"), str(out / "sales.yaml"), "--model", "finance", "--out", str(out / "finance.ossie.yaml")])
    assert code.value.code == 0
    model = yaml.safe_load((out / "finance.ossie.yaml").read_text())
    assert [(d["name"], d["source"]) for d in model["datasets"]] == [("actual", "actual"), ("sales", "sales")]
    sums = {finding["name"]: sum((pq.read_table(root / rel, columns=["amount"]).column("amount").to_pylist()[0] for rel in finding["files"]), decimal.Decimal(0)) for finding in (actual, sales)}  # the independent reader opens only the bound files
    assert sums == {"actual": decimal.Decimal("10"), "sales": decimal.Decimal("50")}  # 10 and 50; budget.parquet (900) is never bound, so never 910


def test_same_model_from_json_and_yaml_inputs(tmp_path, capsys):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    actual = asyncio.run(inspect(str(root), inv, path="finance/actual.parquet", name="actual"))
    sales = asyncio.run(inspect(str(root), inv, path="sales/", name="sales"))
    from_json = export_ossie([json.loads(json.dumps(actual)), json.loads(json.dumps(sales))], model="finance")
    (tmp_path / "actual.json").write_text(json.dumps(actual))
    (tmp_path / "sales.json").write_text(json.dumps(sales))
    (tmp_path / "inventory.json").write_text(json.dumps(inv))
    assert export_ossie([yaml.safe_load(yaml.safe_dump(f)) for f in (actual, sales)], model="finance") == from_json
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(tmp_path / "actual.json"), str(tmp_path / "sales.json"), "--model", "finance"])
    assert code.value.code == 0 and yaml.safe_load(capsys.readouterr().out) == from_json
    with pytest.raises(SystemExit) as code:  # a JSON inventory in, a JSON finding out: the same content
        lake_discover.main(["inspect", str(root), str(tmp_path / "inventory.json"), "--path", "sales/", "--name", "sales", "--format", "json"])
    as_json = json.loads(capsys.readouterr().out)
    assert code.value.code == 0 and as_json | {"generated": "", "used": {}} == sales | {"generated": "", "used": {}}


def sales_layout(root, *relfiles: str):
    for rel in relfiles:
        if rel.endswith("/"):
            (root / "sales" / rel).mkdir(parents=True)  # an empty branch
        else:
            write(root / "sales" / rel, "1.00")
    return root


LAYOUTS = {
    "depth": (  # A4: one branch one level deeper than the other
        "year=2025/month=01/a.parquet", "year=2026/b.parquet", "leaves at depth",
    ),
    "foreign": ("year=2025/month=01/a.parquet", "year=2026/month=02/b.parquet", "year=2025/month=01/_SUCCESS", "non-Parquet file"),
    "sidecar-beside-directories": ("year=2025/month=01/a.parquet", "year=2026/month=02/b.parquet", "year=2025/notes.txt", "files beside directories"),
    "marker": ("year=2025/month=01/a.parquet", "year=2026/month=02/b.parquet", f"year=2025/_delta_log/{COMMIT}", "marker"),
    "empty-branch": ("year=2025/month=01/a.parquet", "year=2026/month=02/b.parquet", "year=2027/", "empty branch"),
    "numeric-directory": ("year=2025/month=01/a.parquet", "year=2026/2025/c.parquet", "is not key=value"),
    "repeated-key": ("year=2025/year=2026/a.parquet", "year=2026/month=02/b.parquet", "repeated key 'year'"),
    "second-key-differs": ("year=2025/month=01/a.parquet", "year=2026/day=02/b.parquet", "layout conflict at level 2"),
}


@pytest.mark.parametrize("label", LAYOUTS, ids=list(LAYOUTS))
def test_layout_conflicts_block_the_whole_selection_before_any_footer(tmp_path, monkeypatch, label):
    *files, reason = LAYOUTS[label]
    root = sales_layout(tmp_path / "lake", *files)
    inv = asyncio.run(scan(str(root)))
    assert select_candidate(inv, "sales/")["kind"] == "hive"  # the scan may guess hive
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
    assert finding["status"] == "blocked" and reason in finding["reason"], finding["reason"]
    assert rec.ranges() == [] and finding["files"] == finding["fields"] == finding["partition_keys"] == []


def test_marked_hive_directory_names_never_reach_persisted_reasons(tmp_path, monkeypatch, capsys):
    """A directory name may pass key=value and still carry a signed-URL marker (one '=', no '/').

    A signed query in a name is withheld by the scan itself: the prefix becomes incomplete and no unsafe
    subset is selectable. A marker without a query (here: no '=' after it) is a plain name that must still
    never be copied into a reason.
    """
    marker = "SECRET123?X-Amz-Signature"
    cases = {  # layout under sales/ -> (status of inspect, text of its reason); None: not selectable at all
        "empty branch": (("year=2025/month=01/a.parquet", f"year={marker}/"), "blocked", "empty branch"),
        "inconsistent keys": (("year=2025/month=01/a.parquet", f"year=2026/{marker}=02/b.parquet"), "incomplete", "not safely representable"),
        "repeated key": ((f"{marker}=2025/{marker}=01/a.parquet", f"{marker}=2026/{marker}=02/b.parquet"), None, None),
    }
    for label, (files, status, text) in cases.items():
        root = sales_layout(tmp_path / label, *files)
        inv = asyncio.run(scan(str(root)))
        assert "SECRET123" not in json.dumps(inv) and "X-Amz-Signature" not in json.dumps(inv), label  # never a persisted path or partition key
        if status is None:  # withheld by the scan: the hint is incomplete, hence not selectable
            candidate = next(c for c in inv["candidates"] if c["path"] == "sales/")
            assert candidate["status"] == "incomplete" and "not safely representable" in " ".join(candidate["evidence"]), label
            with pytest.raises(ValueError):
                asyncio.run(inspect(str(root), inv, path="sales/", name="sales"))
            continue
        finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
        assert finding["status"] == status and text in finding["reason"], (label, finding["reason"])
        assert rec.ranges() == [] and finding["files"] == finding["fields"] == finding["partition_keys"] == [], label  # every directory is checked before any footer
        assert "SECRET123" not in finding["reason"] and "X-Amz-Signature" not in finding["reason"], (label, finding["reason"])
        inv_file = tmp_path / label / "inventory.json"
        inv_file.write_text(json.dumps(inv))
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["inspect", str(root), str(inv_file), "--path", "sales/", "--name", "sales", "--format", "json"])
        captured = capsys.readouterr()
        assert code.value.code == 3 and "SECRET123" not in captured.out + captured.err and "X-Amz-Signature" not in captured.out + captured.err, label


def test_a_selection_that_changed_after_the_scan_is_not_released(tmp_path, monkeypatch):
    root = sales_layout(tmp_path / "lake", "year=2025/month=01/a.parquet", "year=2026/month=02/b.parquet")
    inv = asyncio.run(scan(str(root)))
    (root / "sales" / "_delta_log").mkdir()
    (root / "sales" / "_delta_log" / COMMIT).touch()  # a late marker at the selection root itself
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
    assert finding["status"] == "blocked" and "marker found at sales/" in finding["reason"] and rec.ranges() == []
    shutil.rmtree(root / "sales")
    write(root / "sales" / "a.parquet", "1.00")
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
    assert finding["status"] == "blocked" and "not a hive layout" in finding["reason"] and rec.ranges() == []
    shutil.rmtree(root / "sales")
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
    assert finding["status"] == "incomplete" and "no longer a directory below the root" in finding["reason"] and rec.ranges() == []


def test_one_partition_is_a_dataset_even_from_an_uncertain_hint(tmp_path, monkeypatch):
    root = sales_layout(tmp_path / "lake", "year=2025/a.parquet")
    inv = asyncio.run(scan(str(root)))
    assert select_candidate(inv, "sales/")["status"] == "uncertain"  # one child: a weak hint, still inspectable
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
    assert finding["status"] == "verified" and finding["partition_keys"] == ["year"]
    assert finding["files"] == ["sales/year=2025/a.parquet"] and len(rec.ranges()) == 3


def test_budget_end_right_before_the_last_footer_leaves_no_partial_binding(tmp_path, monkeypatch):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    for calls in (9, 11):  # 6 listings, then 3 ranges per file: 9 ends before b.parquet's first range, 11 before its footer
        finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales", max_calls=calls))
        assert finding["status"] == "incomplete", calls
        assert "budget exhausted while reading sales/year=2026/month=02/b.parquet" in finding["reason"], calls
        assert finding["files"] == finding["fields"] == finding["partition_keys"] == []  # a.parquet was verified: still no binding
        assert len(rec.ranges()) == calls - 6


def test_schema_deviation_in_the_last_file_blocks_with_identical_datatype(tmp_path, monkeypatch):
    root = z2_lake(tmp_path / "lake")
    inv = asyncio.run(scan(str(root)))
    last = root / "sales" / "year=2026" / "month=02" / "b.parquet"
    variants = {
        "DECIMAL(12,3)": pa.field("amount", pa.decimal128(12, 3), nullable=False),
        "nullable": pa.field("amount", pa.decimal128(12, 2), nullable=True),
        "other column": pa.field("total", pa.decimal128(12, 2), nullable=False),
    }
    for label, field in variants.items():
        pq.write_table(pa.Table.from_pylist([{"amount" if field.name == "amount" else "total": decimal.Decimal("30.000" if "3)" in label else "30.00")}], schema=pa.schema([field])), last)
        finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
        assert finding["status"] == "blocked" and finding["reason"] == "schema conflict: sales/year=2026/month=02/b.parquet does not match the first file's columns", label
        assert len(rec.ranges()) == 6 and finding["files"] == finding["fields"] == [], label
    for path in (root / "sales" / "year=2025" / "month=01" / "a.parquet", last):  # a column named like the partition key
        write(path, field=pa.field("year", pa.int64()))
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "sales/", name="sales"))
    assert finding["status"] == "blocked" and "name conflict: column 'year'" in finding["reason"] and finding["files"] == []


def test_a_hive_dataset_or_a_file_at_the_scan_root_itself(tmp_path, monkeypatch):
    root = tmp_path / "lake"  # the scan root is the hive directory itself
    write(root / "year=2025" / "month=01" / "a.parquet", "20.00")
    write(root / "year=2026" / "month=02" / "b.parquet", "30.00")
    inv = asyncio.run(scan(str(root)))
    assert select_candidate(inv, ".")["kind"] == "hive" and select_candidate(inv, ".")["path"] == "."
    finding, rec = asyncio.run(run(root, monkeypatch, inv, ".", name="sales"))
    assert finding["status"] == "verified" and finding["path"] == "." and finding["partition_keys"] == ["year", "month"]
    assert finding["files"] == ["year=2025/month=01/a.parquet", "year=2026/month=02/b.parquet"] and len(rec.ranges()) == 6
    assert export_ossie([finding], model="finance")["datasets"][0]["source"] == "sales"
    shutil.rmtree(root)
    write(root / "a.parquet", "10.00")
    inv = asyncio.run(scan(str(root)))
    finding, rec = asyncio.run(run(root, monkeypatch, inv, "a.parquet", name="a"))
    assert finding["status"] == "verified" and finding["files"] == ["a.parquet"] and rec.listed() == [""] and len(rec.ranges()) == 3
