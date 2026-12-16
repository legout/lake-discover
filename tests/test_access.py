"""M6: direct credentials and shared option validation (A1, A3, A4) against a loopback S3 endpoint.

Dummy values only. The endpoint is the ground truth: it records which key id and region signed
each request and whether the signature was made with the dummy secret the test registered.
"""

import asyncio
import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from loops3 import LoopS3, parquet

import lake_discover
from lake_discover import inspect, scan
from lake_discover._store import plan_root

pytestmark = pytest.mark.network  # loopback servers and the console script: only under a proven sandbox

OBJECTS = {"finance/actual.parquet": parquet("10.00"), "sales/year=2025/a.parquet": parquet("20.00"), "sales/year=2026/b.parquet": parquet("30.00")}
SECRETS = {"argkey": "argsecret", "stdinkey": " stdinsecret ", "pykey": "pysecret"}  # the stdin secret keeps its spaces
EVERY_SECRET = ("argsecret", "argtok", "stdinsecret", "pysecret", "pytok", "envsecret", "envtok")


@pytest.fixture
def lake():
    s3 = LoopS3(OBJECTS, SECRETS)
    s3.start()
    yield s3
    s3.stop()


def connection(s3) -> dict:
    return {"store": "s3", "ref": None, "endpoint": s3.url}


def test_direct_credentials_from_arguments_stdin_and_python_sign_every_request(lake, tmp_path, capsys, monkeypatch):
    """Whatever the environment holds: the direct values sign every request, nothing is added and nothing is written."""
    for name, value in (("AWS_ACCESS_KEY_ID", "envkey"), ("AWS_SECRET_ACCESS_KEY", "envsecret"), ("AWS_SESSION_TOKEN", "envtok")):
        monkeypatch.setenv(name, value)
    seen = ""  # every document, every stderr line and every repr of the run

    # CLI arguments: scan, then inspect the saved inventory with the same values
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--endpoint-url", lake.url, "--allow-http", "--access-key-id", "argkey", "--secret-access-key", "argsecret", "--session-token", "argtok", "--format", "json"])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 0 and out.err == ""
    inv = json.loads(out.out)
    assert inv["status"] == "complete" and inv["connection"] == connection(lake) and len(lake.lists()) == 3
    assert lake.signed_with("argkey") and all(r["token"] == "argtok" for r in lake.requests)  # noqa: S105
    inv_file = tmp_path / "inventory.json"
    inv_file.write_text(json.dumps(inv))
    mark = len(lake.requests)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", "s3://lake/", str(inv_file), "--path", "sales/", "--name", "sales", "--endpoint-url", lake.url, "--allow-http", "--access-key-id", "argkey", "--secret-access-key", "argsecret", "--session-token", "argtok"])
    out = capsys.readouterr()
    seen += out.out + out.err
    finding = yaml.safe_load(out.out)
    assert code.value.code == 0 and finding["status"] == "verified" and finding["files"] == ["sales/year=2025/a.parquet", "sales/year=2026/b.parquet"]
    assert len(lake.gets()) == 6 and lake.signed_with("argkey", mark) and all(r["status"] == 206 for r in lake.requests[mark:] if r["range"])

    # CLI stdin: one line without its line ending, other characters kept (only a valid signature proves that), the rest ignored
    mark = len(lake.requests)
    monkeypatch.setattr(sys, "stdin", io.StringIO(" stdinsecret \nsecond line\n"))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--endpoint-url", lake.url, "--allow-http", "--access-key-id", "stdinkey", "--secret-access-key-stdin", "--format", "json"])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 0 and json.loads(out.out)["status"] == "complete"
    assert lake.signed_with("stdinkey", mark) and all(r["token"] is None for r in lake.requests[mark:])  # env AWS_SESSION_TOKEN is not added

    # Python keywords
    mark = len(lake.requests)
    direct: dict[str, Any] = {"access_key_id": "pykey", "secret_access_key": "pysecret", "session_token": "pytok"}
    inv = asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True, **direct))
    finding = asyncio.run(inspect("s3://lake/", inv, path="finance/actual.parquet", name="actual", endpoint_url=lake.url, allow_http=True, **direct))
    seen += json.dumps(inv) + json.dumps(finding)
    assert inv["status"] == "complete" and finding["status"] == "verified" and len(lake.gets()) == 9
    assert lake.signed_with("pykey", mark) and all(r["token"] == "pytok" for r in lake.requests[mark:])  # noqa: S105
    spec = plan_root("s3://lake/", endpoint_url=lake.url, allow_http=True, connection_ref=None, **direct)
    seen += repr(spec) + repr(spec.connection)
    assert set(spec.connection) == {"store", "ref", "endpoint"}
    for secret in EVERY_SECRET:
        assert secret not in seen, secret
    assert "envkey" not in seen


def test_mixed_incomplete_or_profile_only_options_fail_with_2_before_any_request(lake, tmp_path, capsys, monkeypatch):
    """Mixed or incomplete direct options are an invalid invocation: exit 2, no store, no request, no value echoed."""
    monkeypatch.setattr(sys, "stdin", io.StringIO("\n"))  # an empty line: no secret
    local = tmp_path / "lake"
    local.mkdir()
    s3 = ["--endpoint-url", lake.url, "--allow-http"]
    bad = [
        ["scan", "s3://lake/", *s3, "--access-key-id", "argkey"],  # no secret
        ["scan", "s3://lake/", *s3, "--secret-access-key", "argsecret"],  # no key id
        ["scan", "s3://lake/", *s3, "--session-token", "argtok"],  # a token alone
        ["scan", "s3://lake/", *s3, "--access-key-id", "argkey", "--secret-access-key", "argsecret", "--secret-access-key-stdin"],  # two secrets
        ["scan", "s3://lake/", *s3, "--access-key-id", "argkey", "--secret-access-key-stdin"],  # empty stdin
        ["scan", "s3://lake/", *s3, "--access-key-id", "", "--secret-access-key", "argsecret"],  # empty id
        ["scan", "s3://lake/", *s3, "--access-key-id", "argkey", "--secret-access-key", "argsecret", "--region", "eu west"],  # not a region
        ["scan", str(local), "--access-key-id", "argkey", "--secret-access-key", "argsecret"],  # credentials on a local root
        ["scan", str(local), "--region", "eu-west-1"],  # a region on a local root
    ]
    for args in bad:
        with pytest.raises(SystemExit) as code:
            lake_discover.main(args)
        err = capsys.readouterr().err
        assert code.value.code == 2 and "error:" in err and lake.requests == [], (args, err)
        assert all(secret not in err for secret in EVERY_SECRET), err
    bad_python: list[dict[str, Any]] = [
        {"access_key_id": "argkey"}, {"secret_access_key": "argsecret"}, {"session_token": "argtok"},
        {"access_key_id": "argkey", "secret_access_key": "argsecret", "region": "eu west"}, {"access_key_id": b"argkey", "secret_access_key": "argsecret"},
    ]
    for kwargs in bad_python:
        with pytest.raises(ValueError):
            asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True, **kwargs))
    local_bad: list[dict[str, Any]] = [{"access_key_id": "argkey", "secret_access_key": "argsecret"}, {"region": "eu-west-1"}]
    for kwargs in local_bad:
        with pytest.raises(ValueError):
            asyncio.run(scan(str(local), **kwargs))
        with pytest.raises(ValueError):
            asyncio.run(inspect(str(local), {"version": 1}, path="x", name="x", **kwargs))  # rejected before the document is read
    assert lake.requests == []

    # the profile variable alone activates nothing: without the two static keys the S3 root is still refused
    monkeypatch.setenv("AWS_PROFILE", "lab")
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", *s3])
    err = capsys.readouterr().err
    assert code.value.code == 2 and "AWS_ACCESS_KEY_ID" in err and lake.requests == []
    with pytest.raises(ValueError, match="AWS_ACCESS_KEY_ID"):
        asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "envkey")  # the unchanged v1 default: the two static environment keys
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
    inv = asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True))
    assert inv["status"] == "complete" and len(lake.lists()) == 3 and all(r["signed_by"] == "envkey" for r in lake.requests)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", *s3, "--format", "json"])
    assert code.value.code == 0 and json.loads(capsys.readouterr().out)["status"] == "complete"


def test_region_flag_beats_the_environment_and_reaches_the_signature_scope(lake, capsys, monkeypatch):
    """--region before AWS_REGION before the SDK default; a region is never written into the inventory."""
    for name, value in (("AWS_ACCESS_KEY_ID", "envkey"), ("AWS_SECRET_ACCESS_KEY", "envsecret")):
        monkeypatch.setenv(name, value)
    inv = asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True))
    assert {r["region"] for r in lake.requests} == {"us-east-1"}  # the AWS SDK default of the store
    mark = len(lake.requests)
    monkeypatch.setenv("AWS_REGION", "eu-north-1")
    asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True))
    assert {r["region"] for r in lake.requests[mark:]} == {"eu-north-1"}
    mark = len(lake.requests)
    inv = asyncio.run(scan("s3://lake/", endpoint_url=lake.url, allow_http=True, region="eu-west-1"))
    assert {r["region"] for r in lake.requests[mark:]} == {"eu-west-1"}
    mark = len(lake.requests)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--endpoint-url", lake.url, "--allow-http", "--region", "eu-west-1", "--format", "json"])
    out = capsys.readouterr()
    assert code.value.code == 0 and {r["region"] for r in lake.requests[mark:]} == {"eu-west-1"}
    assert inv["connection"] == connection(lake) and "eu-west-1" not in json.dumps(inv) + out.out  # only the public endpoint is recorded


def test_help_and_readme_warn_that_direct_arguments_are_visible(capsys):
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["--help"])
    assert code.value.code == 0
    help_text = capsys.readouterr().out
    assert "process list" in help_text and "history" in help_text and "--secret-access-key-stdin" in help_text
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text()  # the checkout, not the installed package
    assert "process list" in readme and "history" in readme
