"""Spec 0005 N1–N4: a Parquet column name outside the identifier alphabet is kept in the finding; the export derives an Ossie identifier."""

import asyncio
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import lake_discover
from lake_discover import _delta, _ducklake, _iceberg, export_ossie, inspect, scan
from lake_discover.inspection import validate_finding

SIGNED = "https://h/x?X-Amz-Signature=SECRET123&X-Amz-Credential=KEY"  # a column name that must never enter a document
N4 = {"487": pa.float64(), "order number": pa.string(), "Messwert [mm]": pa.float64(), "orderNumber": pa.int64(), 'a" + "b': pa.string()}
N4_EXPORT = [
    ("c487", '"487"'),
    ("order_number", '"order number"'),
    ("Messwert__mm_", '"Messwert [mm]"'),
    ("orderNumber", '"orderNumber"'),
    ("a_____b", '"a"" + ""b"'),
]


def lake_with(root, columns, name="lake.parquet"):
    root.mkdir()
    pq.write_table(pa.table({c: pa.array([None, None], t) for c, t in columns.items()}), root / name)
    return asyncio.run(scan(str(root)))


def file_finding(root, inv, path="lake.parquet", name="x"):
    return asyncio.run(inspect(str(root), inv, path=path, name=name))


def test_n4_names_are_kept_in_the_finding_and_derived_in_the_export(tmp_path, capsys):
    root = tmp_path / "lake"
    inv = lake_with(root, N4)
    finding = file_finding(root, inv)
    assert finding["status"] == "verified", finding["reason"]
    assert [f["name"] for f in finding["fields"]] == list(N4)
    model = export_ossie([finding], model="m")
    assert [(f["name"], f["expression"]["sql"]) for f in model["datasets"][0]["fields"]] == N4_EXPORT

    inv_file = tmp_path / "inventory.json"
    inv_file.write_text(json.dumps(inv))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(inv_file), "--path", "lake.parquet", "--name", "x", "--format", "json"])
    assert code.value.code == 0
    cli = json.loads(capsys.readouterr().out)
    assert [f["name"] for f in cli["fields"]] == list(N4) and cli["status"] == "verified"  # the CLI carries the same names


def test_a_collision_of_derived_identifiers_refuses_the_whole_export(tmp_path, capsys):
    root = tmp_path / "lake"
    plain = tmp_path / "plain"
    inv = lake_with(root, {"a-b": pa.string(), "a_b": pa.string()})
    plain_inv = lake_with(plain, {"amount": pa.int64()}, name="plain.parquet")
    colliding, valid = file_finding(root, inv), file_finding(plain, plain_inv, path="plain.parquet", name="plain")
    assert colliding["status"] == "verified" and valid["status"] == "verified"
    with pytest.raises(ValueError, match="same Ossie name"):
        export_ossie([valid, colliding], model="m")
    for finding, name in ((colliding, "colliding"), (valid, "plain")):
        (tmp_path / f"{name}.json").write_text(json.dumps(finding))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["export", "ossie", str(tmp_path / "plain.json"), str(tmp_path / "colliding.json"), "--model", "m", "--out", str(tmp_path / "model.yaml")])
    assert code.value.code == 2 and not (tmp_path / "model.yaml").exists()  # nothing is exported, also not the valid finding


def test_a_signed_column_name_stays_blocked_and_is_rejected_offline(tmp_path):
    root = tmp_path / "lake"
    finding = file_finding(root, lake_with(root, {SIGNED: pa.string()}))
    assert finding["status"] == "blocked" and finding["fields"] == [] and "SECRET123" not in json.dumps(finding)
    assert "signature" in finding["reason"]

    root = tmp_path / "ok"
    verified = file_finding(root, lake_with(root, {"487": pa.int64()}))
    assert verified["status"] == "verified"
    forged = json.loads(json.dumps(verified).replace('"487"', json.dumps(SIGNED)))  # a finding nobody should be able to hand over
    with pytest.raises(ValueError):
        validate_finding(forged)
    with pytest.raises(ValueError):
        export_ossie([forged], model="m")
    for length in ("", "x" * 1025, "a\nb"):
        forged = json.loads(json.dumps(verified).replace('"487"', json.dumps(length)))
        with pytest.raises(ValueError):
            validate_finding(forged)


def test_table_column_mappers_follow_the_same_rule():
    delta = json.dumps({"type": "struct", "fields": [{"name": "487", "type": "integer", "nullable": True, "metadata": {}}]})
    iceberg = {"type": "struct", "fields": [{"id": 1, "name": "487", "type": "int", "required": False}]}
    ducklake = [(1, 0, "487", "int64", True, None, 1, None)]
    assert _delta._schema(delta, [])[0][0]["name"] == "487"
    assert _iceberg._fields(iceberg)[0][0]["name"] == "487"
    assert _ducklake.columns(ducklake, 1)[0]["name"] == "487"
    signed = json.dumps(SIGNED)
    with pytest.raises(_delta.Unsupported):
        _delta._schema(delta.replace('"487"', signed), [])
    with pytest.raises(_iceberg.Unsupported):
        _iceberg._fields({"type": "struct", "fields": [{"id": 1, "name": SIGNED, "type": "int", "required": False}]})
    with pytest.raises(_ducklake.Unsupported):
        _ducklake.columns([(1, 0, SIGNED, "int64", True, None, 1, None)], 1)
