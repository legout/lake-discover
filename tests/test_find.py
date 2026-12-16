"""M8: find (F1–F3): one scan, a pure name and format projection, the saved inventory usable for inspect.

Loopback only, dummy keys, temporary AWS files. The endpoint is the ground truth for "exactly
one scan": the LIST count of a filtered find equals the one of an unfiltered scan, and no object
is ever read.
"""

import asyncio
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from loops3 import LoopS3, parquet

import lake_discover
from lake_discover import find, inspect, scan

pytestmark = pytest.mark.network  # loopback servers and the console script: only under a proven sandbox

COMMIT = "00000000000000000000.json"
OBJECTS = {
    "silver/orders.parquet": parquet("10.00"),
    "silver/orders/year=2025/part-0.parquet": parquet("20.00"),
    "silver/orders/year=2026/part-0.parquet": parquet("30.00"),
    "silver/customers.parquet": parquet("40.00"),
    "silver/notes.txt": b"not a dataset hint",
    f"bronze/events/_delta_log/{COMMIT}": b"{}",
    "bronze/ice/metadata/version-hint.text": b"1",
    "bronze/ice/readme.md": b"iceberg without metadata.json",
}
SEARCH_KEYS = {"version", "type", "root", "status", "reason", "used", "unvisited", "matches"}


@pytest.fixture
def lab(tmp_path, monkeypatch) -> tuple[LoopS3, dict[str, str]]:
    """s3://lake/ behind a temporary AWS profile ``lab`` (the F2 example): (endpoint, environment for the console script)."""
    server = LoopS3(dict(OBJECTS), {"labkey": "labsecret"})
    server.start()
    aws = tmp_path / "aws"
    aws.mkdir()
    (aws / "config").write_text(f"[profile lab]\nregion = eu-west-1\ns3 =\n    endpoint_url = {server.url}\n")
    (aws / "credentials").write_text("[lab]\naws_access_key_id = labkey\naws_secret_access_key = labsecret\n")  # noqa: S105
    for name, value in (("HOME", str(tmp_path)), ("AWS_CONFIG_FILE", str(aws / "config")), ("AWS_SHARED_CREDENTIALS_FILE", str(aws / "credentials"))):
        monkeypatch.setenv(name, value)
    return server, {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "AWS_CONFIG_FILE": str(aws / "config"), "AWS_SHARED_CREDENTIALS_FILE": str(aws / "credentials"), "AWS_ENDPOINT_URL": "http://127.0.0.1:9"}


def paths(search: dict[str, Any]) -> list[str]:
    return [c["path"] for c in search["matches"]]


def test_f2_example_through_the_installed_cli_two_hits_partial_status_and_a_usable_inventory(lab, tmp_path, capsys):
    """find via the console script: two hits, LIST only, the saved inventory feeds inspect directly."""
    lab, env = lab
    script = Path(sys.executable).with_name("lake-discover")
    out = tmp_path / "out"
    out.mkdir()
    r = subprocess.run([str(script), "find", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "parquet", "--name", "*orders*", "--inventory-out", str(out / "scan.json")], env=env, capture_output=True, text=True)
    assert r.returncode == 0 and r.stderr == "", (r.returncode, r.stderr)
    assert "silver/orders.parquet" in r.stdout and "silver/orders/" in r.stdout and "customers" not in r.stdout
    assert f"2 match(es); scan complete; {len(lab.lists())} calls; 0 unvisited prefix(es)" in r.stdout, r.stdout
    assert lab.gets() == [] and lab.signed_with("labkey")  # no object access
    r = subprocess.run([str(script), "inspect", "s3://lake/", str(out / "scan.json"), "--profile", "lab", "--allow-http", "--path", "silver/orders/", "--name", "orders"], env=env, capture_output=True, text=True)
    assert r.returncode == 0 and yaml.safe_load(r.stdout)["status"] == "verified", r.stderr
    assert "labsecret" not in r.stdout + r.stderr

    # a denied neighbor: the filter still finds both, the overall status stays incomplete, the inventory still feeds inspect
    lab.objects["locked/part=1/f.parquet"] = parquet("1.00")
    lab.rules["prefix=locked/"] = ("deny", 0)
    lists, gets = len(lab.lists()), len(lab.gets())
    r = subprocess.run([str(script), "find", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "parquet", "--name", "*orders*", "--inventory-out", str(out / "partial.json"), "--output", "json"], env=env, capture_output=True, text=True)
    search = json.loads(r.stdout)
    assert r.returncode == 3 and set(search) == SEARCH_KEYS and search["type"] == "search" and search["version"] == 1
    assert paths(search) == ["silver/orders.parquet", "silver/orders/"] and search["status"] == "incomplete" and "'denied': 1" in search["reason"]
    assert search["unvisited"] == [] and search["used"]["calls"] == len(lab.lists()) - lists
    assert len(lab.lists()) - lists == 9 and len(lab.gets()) == gets  # one scan of now nine prefixes, no object access
    r = subprocess.run([str(script), "inspect", "s3://lake/", str(out / "partial.json"), "--profile", "lab", "--allow-http", "--path", "silver/orders/", "--name", "orders"], env=env, capture_output=True, text=True)
    assert r.returncode == 0 and yaml.safe_load(r.stdout)["status"] == "verified", r.stderr


def test_find_is_one_scan_and_a_pure_projection(lab, tmp_path, capsys, monkeypatch):
    """The LIST count equals an unfiltered scan whatever the filter; formats and names combine with AND."""
    lab, _ = lab
    inventory = asyncio.run(scan("s3://lake/", profile="lab", allow_http=True))
    assert len(lab.lists()) == 8 and lab.gets() == []
    cases = {  # (name, format) -> candidate paths in inventory order
        (None, None): ["bronze/events/", "bronze/ice/", "silver/customers.parquet", "silver/notes.txt", "silver/orders.parquet", "silver/orders/"],
        (None, "parquet"): ["silver/customers.parquet", "silver/orders.parquet", "silver/orders/"],  # code point order: "." before "/"
        ("*orders*", "parquet"): ["silver/orders.parquet", "silver/orders/"],
        ("*orders*", None): ["silver/orders.parquet", "silver/orders/"],
        (None, "delta"): ["bronze/events/"], (None, "iceberg"): ["bronze/ice/"],
        ("*.parquet", None): ["silver/customers.parquet", "silver/orders.parquet"],
        ("year=*", None): [], ("*nothing*", None): [], ("orders", "parquet"): ["silver/orders/"],
    }
    for (name, fmt), expected in cases.items():
        search = asyncio.run(find("s3://lake/", name=name, format=fmt, profile="lab", allow_http=True))
        assert paths(search) == expected, (name, fmt, paths(search))
        assert set(search) == SEARCH_KEYS and search["matches"] == [c for c in inventory["candidates"] if c["path"] in expected]  # unmodified candidates
        assert {k: search[k] for k in ("root", "status", "reason", "unvisited")} == {k: inventory[k] for k in ("root", "status", "reason", "unvisited")} and search["used"]["calls"] == inventory["used"]["calls"]
    assert len(lab.lists()) == 8 * (len(cases) + 1) and lab.gets() == []  # every find cost exactly one unfiltered listing pass: a filter never re-traverses
    bad: list[dict[str, Any]] = [{"format": "csv"}, {"name": ""}, {"format": "parquet", "profile": "lab", "auth": "aws-chain"}]
    for kwargs in bad:
        with pytest.raises(ValueError):
            asyncio.run(find("s3://lake/", allow_http=True, **kwargs))
    assert len(lab.lists()) == 8 * (len(cases) + 1)  # rejected before any request
    with pytest.raises(ValueError):  # a missing profile despite valid environment keys opens no store
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "envkey")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "envsecret")  # noqa: S106
        asyncio.run(find("s3://lake/", profile="missing", allow_http=True))
    assert len(lab.lists()) == 8 * (len(cases) + 1)

    # CLI: the default table, JSON and YAML carry the same matches and exit codes
    for args, code, count in ((["--format", "parquet", "--name", "*orders*"], 0, "2"), (["--name", "*nothing*"], 0, "0")):
        with pytest.raises(SystemExit) as exit_code:
            lake_discover.main(["find", "s3://lake/", "--profile", "lab", "--allow-http", *args])
        captured = capsys.readouterr()
        assert exit_code.value.code == code and captured.err == "" and f"{count} match(es); scan complete; 8 calls; 0 unvisited prefix(es)" in captured.out, captured.out + captured.err
    with pytest.raises(SystemExit) as exit_code:
        lake_discover.main(["find", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "parquet", "--name", "*orders*"])
    table = capsys.readouterr().out
    assert exit_code.value.code == 0 and [line.split()[0] for line in table.splitlines() if line.startswith("silver")] == ["silver/orders.parquet", "silver/orders/"]
    assert "hive " in table and "file " in table and "candidate" in table and "labsecret" not in table
    for flag in ("--output", "json"), ("--output", "yaml"):
        with pytest.raises(SystemExit):
            lake_discover.main(["find", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "parquet", "--name", "*orders*", *flag])
        document = json.loads(capsys.readouterr().out) if flag[1] == "json" else yaml.safe_load(capsys.readouterr().out)
        assert paths(document) == ["silver/orders.parquet", "silver/orders/"]


def test_colliding_targets_and_empty_search(lab, tmp_path, capsys):
    """Both targets are checked before any work; an empty search on a complete scan is exit 0."""
    lab, _ = lab
    local = tmp_path / "lake"
    for rel in ("year=2025/a.parquet", "year=2026/b.parquet"):
        (local / rel).parent.mkdir(parents=True)
        (local / rel).write_bytes(parquet("1.00"))
    (tmp_path / "exists.json").write_text("precious")
    same = tmp_path / "scan.json"
    for args in (
        ["--out", str(same), "--inventory-out", str(same)], ["--out", str(same), "--inventory-out", str(tmp_path / "." / "scan.json")],
        ["--out", str(tmp_path / "exists.json")], ["--inventory-out", str(tmp_path / "exists.json")], ["--inventory-out", "-"],
        ["--inventory-out", str(local / "inside.json")], ["--out", str(local / "inside.txt")],
    ):
        with pytest.raises(SystemExit) as exit_code:
            lake_discover.main(["find", str(local), *args])
        err = capsys.readouterr().err
        assert exit_code.value.code == 2 and not same.exists() and not (local / "inside.json").exists() and not (local / "inside.txt").exists(), (args, err)
    assert (tmp_path / "exists.json").read_text() == "precious"
    with pytest.raises(SystemExit) as exit_code:  # the root name is the name of "."
        lake_discover.main(["find", str(local), "--name", "lake", "--format", "parquet", "--output", "json", "--inventory-out", str(same)])
    captured = capsys.readouterr()
    search = json.loads(captured.out)
    assert exit_code.value.code == 0 and paths(search) == ["."] and search["matches"][0]["kind"] == "hive"
    saved = json.loads(same.read_text())
    assert saved["type"] == "inventory" and [c["path"] for c in saved["candidates"]] == ["."]  # unfiltered; the root is a hive hint, so the scan stops here
    finding = asyncio.run(inspect(str(local), saved, path=".", name="lake"))
    assert finding["status"] == "verified"
    with pytest.raises(SystemExit) as exit_code:
        lake_discover.main(["find", str(local), "--name", "pond", "--output", "json"])
    captured = capsys.readouterr()
    assert exit_code.value.code == 0 and json.loads(captured.out)["matches"] == [] and "0 match(es)" not in captured.out
