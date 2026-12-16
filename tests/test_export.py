"""Offline Ossie export (O1): the CLI path of Z2, the I4 example, and whole-or-nothing failures."""

import builtins
import json
import sys

import pyarrow as pa
import pytest
import yaml

import lake_discover
from lake_discover import export_ossie
from lake_discover.documents import parse_document

# The inspection example of spec I4, verbatim: the independent oracle for the export.
I4_FINDING = """\
version: 1
type: inspection
generated: '2026-12-16T15:05:00+00:00'
root: /lake
connection: {store: file, ref: null, endpoint: null}
path: sales/
kind: hive
name: sales
status: verified
reason: null
budget: {max_calls: 1000, max_depth: 25, deadline_s: 120, call_timeout_s: 30, concurrency: 8, max_footer_bytes: 16777216}
used: {calls: 12, elapsed_s: 0.03, range_bytes: 984}
partition_keys: [year, month]
files: [sales/year=2025/month=01/a.parquet, sales/year=2026/month=02/b.parquet]
fields:
  - {name: amount, physical: INT64, logical: 'DECIMAL(12,2)', nullable: false, datatype: Decimal}
"""
O1_MODEL = """\
version: 0.3.0.dev0
name: finance
datasets:
  - name: sales
    source: sales
    fields:
      - name: amount
        expression: {sql: '"amount"'}
        datatype: Decimal
"""


def test_the_i4_example_exports_to_the_o1_model():
    model = export_ossie([parse_document(I4_FINDING)], model="finance")
    assert model == yaml.safe_load(O1_MODEL)
    assert model["datasets"][0]["fields"][0]["expression"] == {"sql": '"amount"'}  # the double-quoted identifier, nothing else
    assert set(model) == {"version", "name", "datasets"} and "files" not in json.dumps(model)  # paths stay in the finding


def test_z2_cli_path_actual_then_export(tmp_path, capsys):
    import decimal

    import pyarrow.parquet as pq

    root = tmp_path / "lake"
    (root / "finance").mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist([{"amount": decimal.Decimal("10.00")}] * 2, schema=pa.schema([pa.field("amount", pa.decimal128(12, 2), nullable=False)])),
        root / "finance" / "actual.parquet",
    )
    (tmp_path / "budget.parquet").write_bytes(b"not selected")
    inv = tmp_path / "inventory.json"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root), "--format", "json", "--out", str(inv)])
    assert code.value.code == 0
    finding = tmp_path / "actual.yaml"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(inv), "--path", "finance/actual.parquet", "--name", "actual", "--out", str(finding)])
    assert code.value.code == 0 and capsys.readouterr().out == ""
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(finding), "--model", "finance"])
    captured = capsys.readouterr()
    assert code.value.code == 0 and captured.err == ""
    assert yaml.safe_load(captured.out) == {
        "version": "0.3.0.dev0", "name": "finance",
        "datasets": [{"name": "actual", "source": "actual", "fields": [{"name": "amount", "expression": {"sql": '"amount"'}, "datatype": "Decimal"}]}],
    }


def test_export_needs_neither_store_nor_decoder(monkeypatch):
    real_import = builtins.__import__

    def blocked(name, *args, **kwargs):
        if name.split(".")[0] in ("obstore", "pyarrow"):
            raise AssertionError(f"{name} must not be imported for an export")
        return real_import(name, *args, **kwargs)

    for module in ("pyarrow", "obstore"):
        monkeypatch.setitem(sys.modules, module, None)  # an import attempt now fails
    monkeypatch.setattr(builtins, "__import__", blocked)
    assert export_ossie([parse_document(I4_FINDING)], model="finance")["name"] == "finance"


def test_conflicts_and_invalid_inputs_produce_no_partial_model_or_file(tmp_path, capsys):
    good = parse_document(I4_FINDING)
    out = tmp_path / "model.yaml"
    sales = tmp_path / "sales.yaml"
    sales.write_text(I4_FINDING)
    upper = tmp_path / "upper.yaml"  # not "Sales.yaml": the scratch volume may be case-insensitive
    upper.write_text(I4_FINDING.replace("name: sales", "name: Sales"))
    negative_finding = parse_document(I4_FINDING) | {
        "status": "incomplete", "reason": "listing sales/year=2026/ failed (denied): access denied",
        "partition_keys": [], "files": [], "fields": [],
    }
    negative = tmp_path / "negative.yaml"
    negative.write_text(yaml.safe_dump(negative_finding, sort_keys=False))
    wrong_type = tmp_path / "wrong.yaml"
    wrong_type.write_text(I4_FINDING.replace("datatype: Decimal", "datatype: Integer"))
    inventory_doc = tmp_path / "inventory.yaml"
    inventory_doc.write_text("version: 1\ntype: inventory\n")
    for findings in ([str(sales), str(upper)], [str(sales), str(negative)], [str(negative), str(sales)], [str(wrong_type)], [str(inventory_doc)]):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["export", "ossie", *findings, "--model", "finance", "--out", str(out)])
        captured = capsys.readouterr()
        assert code.value.code == 2 and captured.out == "" and not out.exists() and "denied" not in captured.err
        assert "error:" in captured.err
    for bad in ("../y", "", "9model", "a b", "x.y"):
        with pytest.raises(ValueError):
            export_ossie([good], model=bad)
    with pytest.raises(ValueError):
        export_ossie([], model="finance")
    with pytest.raises(ValueError):
        export_ossie([good, good | {"name": "SALES"}], model="finance")
    with pytest.raises(ValueError):
        export_ossie([good | {"fields": good["fields"] + [good["fields"][0] | {"name": "AMOUNT"}]}], model="finance")
    with pytest.raises(ValueError):
        export_ossie([good | {"fields": good["fields"] + [good["fields"][0] | {"name": "year"}]}], model="finance")  # partition key
    with pytest.raises(ValueError):
        export_ossie([good | {"files": ["sales/year=2025/day=02/a.parquet"]}], model="finance")  # binding off the key sequence
    assert export_ossie([good, good | {"name": "budget", "path": "budget.parquet", "kind": "file", "files": ["budget.parquet"], "partition_keys": []}], model="finance")["datasets"][1]["source"] == "budget"
