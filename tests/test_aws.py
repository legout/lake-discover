"""M7: named AWS profiles and the SDK's default chain (A2, A4) against loopback endpoints only.

Dummy keys, temporary AWS files and a redirected HOME: the real ~/.aws is never read. Three
loopback endpoints are the ground truth: which one was contacted, with which key id, session
token and region; ``probe`` stands in for instance metadata, container credentials and STS so
that "another provider was not contacted" is an observation, not an assumption.
"""

import asyncio
import json
import sys
import textwrap
from typing import Any

import pytest
import yaml
from loops3 import LoopS3, parquet

import lake_discover
from lake_discover import inspect, scan
from lake_discover._store import plan_root

pytestmark = pytest.mark.network  # loopback servers and the console script: only under a proven sandbox

OBJECTS = {"finance/actual.parquet": parquet("10.00"), "sales/year=2025/a.parquet": parquet("20.00"), "sales/year=2026/b.parquet": parquet("30.00")}
KEYS = {  # access key id -> dummy secret
    "labkey": "labsecret", "globkey": "globsecret", "envkey": "envsecret", "rotkey": "rotsecret",
}
SECRETS = ("labsecret", "labtok", "globsecret", "envsecret", "envtok", "rotsecret", "SECRET-PROCESS-OUTPUT")


@pytest.fixture
def endpoints():
    servers = {name: LoopS3(dict(OBJECTS), KEYS) for name in ("a", "b", "probe")}
    servers["probe"].objects = {}  # stands in for instance metadata, container credentials and STS
    for server in servers.values():
        server.start()
    yield servers
    for s in servers.values():
        s.stop()


@pytest.fixture
def aws_home(tmp_path, monkeypatch, endpoints):
    """Temporary AWS files; HOME, IMDS, container and STS endpoints point into the test's own loopback."""
    a, b, probe = (endpoints[n].url for n in ("a", "b", "probe"))
    aws = tmp_path / "aws"
    aws.mkdir()
    script = tmp_path / "process.py"
    script.write_text(
        textwrap.dedent(
            """
            import datetime, json, pathlib, sys, time
            mode, state = sys.argv[1], pathlib.Path(sys.argv[2])
            if mode == "fail":
                sys.stderr.write("SECRET-PROCESS-OUTPUT\\n")
                sys.exit(1)
            if mode == "slow":
                time.sleep(2)
            log = state.with_name("log")
            count = sum(1 for _ in log.open()) if log.exists() else 0
            with log.open("a") as f:
                f.write(f"{count} {time.time()}\\n")
            expiry = (datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=1)).isoformat()
            print(json.dumps({"Version": 1, "AccessKeyId": "rotkey", "SecretAccessKey": "rotsecret", "SessionToken": f"tok{count}", "Expiration": expiry}))
            """
        )
    )
    state = tmp_path / "count"
    (aws / "config").write_text(
        textwrap.dedent(
            f"""
            [default]
            region = us-west-2

            [profile lab]
            region = eu-west-1
            endpoint_url = {b}
            s3 =
                endpoint_url = {a}

            [profile globalonly]
            region = sa-east-1
            endpoint_url = {b}

            [profile rotating]
            region = eu-west-1
            endpoint_url = {a}
            credential_process = {sys.executable} {script} token {state}

            [profile slow]
            endpoint_url = {a}
            credential_process = {sys.executable} {script} slow {state}

            [profile broken]
            endpoint_url = {a}
            credential_process = {sys.executable} {script} fail {state}

            [profile machine]
            role_arn = arn:aws:iam::111122223333:role/reader
            credential_source = Ec2InstanceMetadata
            endpoint_url = {a}

            [profile mfaref]
            role_arn = arn:aws:iam::111122223333:role/mfa
            source_profile = lab
            mfa_serial = arn:aws:iam::111122223333:mfa/user
            endpoint_url = {a}

            [profile empty]
            region = eu-west-1
            endpoint_url = {a}
            """
        )
    )
    (aws / "credentials").write_text(
        textwrap.dedent(
            """
            [lab]
            aws_access_key_id = labkey
            aws_secret_access_key = labsecret
            aws_session_token = labtok

            [globalonly]
            aws_access_key_id = globkey
            aws_secret_access_key = globsecret
            """
        )
    )
    for name, value in (
        ("HOME", str(tmp_path)), ("AWS_CONFIG_FILE", str(aws / "config")), ("AWS_SHARED_CREDENTIALS_FILE", str(aws / "credentials")),
        ("AWS_EC2_METADATA_DISABLED", "false"), ("AWS_EC2_METADATA_SERVICE_ENDPOINT", f"{probe}/latest"),
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"{probe}/credentials"), ("AWS_ENDPOINT_URL_STS", probe),
    ):
        monkeypatch.setenv(name, value)
    return aws




def test_named_profile_binds_exactly_its_chain_endpoint_and_region(endpoints, aws_home, tmp_path, capsys, monkeypatch):
    """Contradictory environment values everywhere: the named profile alone decides keys, endpoint and region."""
    a, b, probe = (endpoints[n] for n in ("a", "b", "probe"))
    contradictory = {"AWS_ACCESS_KEY_ID": "envkey", "AWS_SECRET_ACCESS_KEY": "envsecret", "AWS_SESSION_TOKEN": "envtok"}  # noqa: S106
    contradictory |= {"AWS_PROFILE": "globalonly", "AWS_REGION": "eu-north-1", "AWS_DEFAULT_REGION": "us-west-1", "AWS_ENDPOINT": b.url}
    for name, value in contradictory.items():
        monkeypatch.setenv(name, value)
    seen = ""

    with pytest.raises(SystemExit) as code:  # S3 service endpoint of the profile before its global one
        lake_discover.main(["scan", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "json"])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 0 and out.err == "", out.err
    inv = json.loads(out.out)
    assert inv["status"] == "complete" and inv["connection"] == {"store": "s3", "ref": None, "endpoint": a.url}
    assert len(a.lists()) == 3 and a.signed_with("labkey") and {r["token"] for r in a.requests} == {"labtok"} and {r["region"] for r in a.requests} == {"eu-west-1"}
    assert b.requests == [] and probe.requests == []  # not the global endpoint, not AWS_PROFILE, not the environment keys
    inv_file = tmp_path / "inventory.json"
    inv_file.write_text(json.dumps(inv))
    mark = len(a.requests)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", "s3://lake/", str(inv_file), "--path", "sales/", "--name", "sales", "--profile", "lab", "--allow-http"])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 0 and yaml.safe_load(out.out)["status"] == "verified" and len(a.gets()) == 6 and a.signed_with("labkey", mark)

    mark = len(b.requests)  # the explicit endpoint beats the profile's
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "json", "--endpoint-url", b.url])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 0 and json.loads(out.out)["connection"]["endpoint"] == b.url and len(b.requests) > mark and b.signed_with("labkey", mark)
    mark = len(b.requests)
    with pytest.raises(SystemExit) as code:  # a profile with only a global endpoint; --region beats the profile region
        lake_discover.main(["scan", "s3://lake/", "--profile", "globalonly", "--region", "sa-east-1", "--allow-http", "--format", "json"])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 0 and json.loads(out.out)["connection"]["endpoint"] == b.url
    assert b.signed_with("globkey", mark) and {r["region"] for r in b.requests[mark:]} == {"sa-east-1"}

    mark = len(a.requests)
    inv2 = asyncio.run(scan("s3://lake/", profile="lab", allow_http=True))  # Python: the same resolution
    finding = asyncio.run(inspect("s3://lake/", inv2, path="finance/actual.parquet", name="actual", profile="lab", allow_http=True))
    seen += json.dumps(inv2) + json.dumps(finding) + repr(plan_root("s3://lake/", endpoint_url=None, allow_http=True, connection_ref=None, profile="lab"))
    assert inv2["connection"]["endpoint"] == a.url and finding["status"] == "verified" and a.signed_with("labkey", mark)

    config = aws_home / "config"  # the profile's endpoint changed after the scan: inspect refuses before any access
    config.write_text(config.read_text().replace(f"endpoint_url = {a.url}", f"endpoint_url = {b.url}"))
    before = (len(a.requests), len(b.requests))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", "s3://lake/", str(inv_file), "--path", "sales/", "--name", "sales", "--profile", "lab", "--allow-http"])
    err = capsys.readouterr().err
    seen += err
    assert code.value.code == 2 and "does not match" in err and (len(a.requests), len(b.requests)) == before
    for secret in SECRETS:
        assert secret not in seen, secret


def test_broken_profile_never_falls_back_to_another_provider(endpoints, aws_home, tmp_path, capsys, monkeypatch):
    """A missing profile is exit 2; a broken one is an error result; no store, no request, no machine identity."""
    a, b, probe = (endpoints[n] for n in ("a", "b", "probe"))
    for name, value in (("AWS_ACCESS_KEY_ID", "envkey"), ("AWS_SECRET_ACCESS_KEY", "envsecret")):
        monkeypatch.setenv(name, value)  # valid environment keys must not rescue a missing profile
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--profile", "missing", "--allow-http", "--format", "json"])
    err = capsys.readouterr().err
    assert code.value.code == 2 and "profile" in err and a.requests == b.requests == probe.requests == []
    with pytest.raises(ValueError, match="profile"):
        asyncio.run(scan("s3://lake/", profile="missing", allow_http=True))
    assert a.requests == b.requests == probe.requests == []
    seen = err
    for profile, why in (("broken", "CredentialRetrievalError"), ("machine", "InvalidConfigError"), ("empty", "NoCredentials"), ("mfaref", "MfaRefused")):
        monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
        monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", profile, "--allow-http", "--format", "json"])
        out = capsys.readouterr()
        seen += out.out + out.err
        inv = json.loads(out.out)
        assert code.value.code == 3 and inv["status"] == "incomplete", (profile, out.err)
        assert inv["candidates"] == [{"path": ".", "kind": "unknown", "status": "error", "evidence": [f"listing failed; not an empty prefix: credentials could not be resolved ({why})"]}], (profile, inv["candidates"])
    assert a.requests == b.requests == [] and probe.requests == []  # no anonymous request, no instance metadata, no STS call
    # The default chain is the one mode that may: with an empty AWS_PROFILE it goes on to container and instance metadata.
    monkeypatch.setenv("AWS_PROFILE", "empty")
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--auth", "aws-chain", "--allow-http", "--format", "json"])
    out = capsys.readouterr()
    seen += out.out + out.err
    assert code.value.code == 3 and "credentials could not be resolved" in out.out and len(probe.requests) > 0 and a.requests == b.requests == []
    for secret in SECRETS:
        assert secret not in seen, secret


def test_default_chain_follows_the_sdk_order(endpoints, aws_home, capsys, monkeypatch):
    a, b, probe = (endpoints[n] for n in ("a", "b", "probe"))
    monkeypatch.setenv("AWS_PROFILE", "globalonly")  # only the profile: its keys and its endpoint
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--auth", "aws-chain", "--allow-http", "--format", "json"])
    out = capsys.readouterr()
    assert code.value.code == 0 and json.loads(out.out)["connection"]["endpoint"] == b.url and b.signed_with("globkey") and probe.requests == []
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "envkey")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
    mark = len(b.requests)
    with pytest.raises(SystemExit) as code:  # the SDK's documented order decides between environment keys and the profile
        lake_discover.main(["scan", "s3://lake/", "--auth", "aws-chain", "--allow-http", "--format", "json"])
    assert code.value.code == 0
    assert {r["signed_by"] for r in b.requests[mark:]} in ({"envkey"}, {"globkey"}) and b.signed_with(next(iter({r["signed_by"] for r in b.requests[mark:]})), mark)


def test_renewable_credentials_rotate_before_the_next_access_and_a_hanging_renewal_times_out(endpoints, aws_home, capsys):
    """Expiring credentials are renewed by the SDK before the next access; a renewal that hangs ends the access."""
    a = endpoints["a"]
    a.rules["!GET /lake?delimiter=/&list-type=2"] = ("delay", 1.5)  # the root listing outlives the first token
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--profile", "rotating", "--allow-http", "--format", "json"])
    out = capsys.readouterr()
    assert code.value.code == 0 and json.loads(out.out)["status"] == "complete", out.err
    produced = {f"tok{line.split()[0]}": float(line.split()[1]) for line in (aws_home.parent / "log").read_text().splitlines()}
    tokens = [r["token"] for r in a.requests]
    assert len(a.requests) == 3 and a.signed_with("rotkey") and len(set(tokens)) == 3, tokens  # every access renewed the one-second token
    assert all(0 <= r["at"] - produced[r["token"]] < 1.0 for r in a.requests), tokens  # and used one that had not expired
    assert "rotsecret" not in out.out + out.err
    a.rules.clear()
    a.requests.clear()
    with pytest.raises(SystemExit) as code:  # the renewal hangs: the per-call time limit ends it; nothing is sent with stale keys
        lake_discover.main(["scan", "s3://lake/", "--profile", "slow", "--allow-http", "--call-timeout", "0.3", "--format", "json"])
    out = capsys.readouterr()
    assert code.value.code == 3 and "timed out after 0.3s" in out.out and json.loads(out.out)["candidates"][0]["status"] == "error"
    assert a.requests == [] and "rotsecret" not in out.out + out.err


def test_missing_extra_is_reported_and_the_core_modes_still_work(endpoints, aws_home, capsys, monkeypatch):
    """Without the SDK: profile modes name the installation path and touch nothing; v1 and direct credentials work."""
    a = endpoints["a"]
    for module in ("boto3", "botocore", "botocore.session", "botocore.credentials"):
        monkeypatch.setitem(sys.modules, module, None)
    with pytest.raises(ImportError):
        import boto3  # noqa: F401, PLC0415  # the positive control: the SDK is really unavailable
    for args in (["--profile", "lab"], ["--auth", "aws-chain"]):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", *args, "--endpoint-url", a.url, "--allow-http", "--format", "json"])
        err = capsys.readouterr().err
        assert code.value.code == 1 and "--extra aws" in err and a.requests == []
    profile_modes: list[dict[str, Any]] = [{"profile": "lab"}, {"auth": "aws-chain"}]
    for kwargs in profile_modes:
        with pytest.raises(ImportError, match="--extra aws"):
            asyncio.run(scan("s3://lake/", endpoint_url=a.url, allow_http=True, **kwargs))
    assert a.requests == []
    for name, value in (("AWS_ACCESS_KEY_ID", "envkey"), ("AWS_SECRET_ACCESS_KEY", "envsecret")):  # noqa: S106
        monkeypatch.setenv(name, value)
    inv = asyncio.run(scan("s3://lake/", endpoint_url=a.url, allow_http=True))
    inv2 = asyncio.run(scan("s3://lake/", endpoint_url=a.url, allow_http=True, access_key_id="labkey", secret_access_key="labsecret"))  # noqa: S106
    assert inv["status"] == inv2["status"] == "complete" and a.signed_with("envkey", 0, 3) and a.signed_with("labkey", 3)


def test_mixed_modes_and_invalid_names_fail_before_any_request(endpoints, aws_home, tmp_path, capsys):
    a, b, probe = (endpoints[n] for n in ("a", "b", "probe"))
    s3 = ["s3://lake/", "--allow-http"]
    for args in (
        [*s3, "--profile", "lab", "--access-key-id", "labkey", "--secret-access-key", "labsecret"],
        [*s3, "--profile", "lab", "--auth", "aws-chain"], [*s3, "--auth", "bogus"], [*s3, "--profile", ""],
        [str(tmp_path), "--profile", "lab"], [str(tmp_path), "--auth", "aws-chain"],
    ):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", *args])
        err = capsys.readouterr().err
        assert code.value.code == 2 and "labsecret" not in err, (args, err)
    mixed: list[dict[str, Any]] = [
        {"profile": "lab", "access_key_id": "labkey", "secret_access_key": "labsecret"}, {"profile": "lab", "auth": "aws-chain"},
        {"auth": "bogus"}, {"profile": ""},
    ]
    for kwargs in mixed:
        with pytest.raises(ValueError):
            asyncio.run(scan("s3://lake/", allow_http=True, **kwargs))
    with pytest.raises(ValueError):
        asyncio.run(scan(str(tmp_path), profile="lab"))
    assert a.requests == b.requests == probe.requests == []
