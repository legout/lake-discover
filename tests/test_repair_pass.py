"""Repair pass after review: one focused failing check per finding, through the public surface.

Loopback endpoints, temporary AWS files, dummy keys, a redirected HOME. AWS_ENDPOINT_URL points at a dead
loopback port (conftest), so an endpoint that is not resolved explicitly is refused before any request.
"""

import asyncio
import io
import json
import logging
import re
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from loops3 import parquet

import lake_discover
from lake_discover import find, inspect, scan

pytestmark = pytest.mark.network  # loopback servers and the console script: only under a proven sandbox

MARKER = "SECRET123"
SIGNED = "part.parquet?X-Amz-Signature=SECRET123&X-Amz-Credential=KEY"  # a file name that is a signed query
UNSAFE = ("SECRET123", "SECRET456", "X-Amz-", "X-Amz_")


def test_ambiguous_option_values_never_reach_stderr(tmp_path, capsys):
    """argparse echoes an ambiguous option with its value; an option value never reaches stderr."""
    local = tmp_path / "lake"
    local.mkdir()
    for flag in (f"--secret={MARKER}", f"--secret-access-key-stdin={MARKER}", f"--access={MARKER}", f"--session={MARKER}", f"--region={MARKER}/x"):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", str(local), flag])
        captured = capsys.readouterr()
        assert code.value.code == 2 and MARKER not in captured.err and MARKER not in captured.out, (flag, captured.err)


def test_empty_explicit_endpoint_and_region_are_rejected_not_replaced_by_the_profile(sandbox, capsys, monkeypatch):
    """An explicit empty value is an error; it never silently turns into the profile's or the environment's choice."""
    servers, _ = sandbox
    empty: list[tuple[str, dict[str, Any]]] = [("--endpoint-url", {"endpoint_url": ""}), ("--region", {"region": ""})]
    for flag, kwargs in empty:
        with pytest.raises(ValueError):
            asyncio.run(scan("s3://lake/", profile="lab", allow_http=True, **kwargs))
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "json", flag, ""])
        assert code.value.code == 2, flag
    monkeypatch.delenv("AWS_ENDPOINT_URL")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "labkey")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "labsecret")  # noqa: S106
    plain: list[dict[str, Any]] = [{"endpoint_url": ""}, {"region": ""}]
    for kwargs in plain:
        with pytest.raises(ValueError):
            asyncio.run(scan("s3://lake/", allow_http=True, **kwargs))
    assert all(server.requests == [] for server in servers.values())  # no store was ever opened


def test_services_section_endpoint_is_resolved_before_global_and_explicit_wins(sandbox, tmp_path, capsys):
    """A profile's ``services = NAME`` section supplies ``s3.endpoint_url`` before any global endpoint."""
    servers, _ = sandbox
    a, b, probe = (servers[n] for n in ("a", "b", "probe"))
    seen = ""
    for profile, server, region in (("svc", a, "us-east-1"), ("svc-override", a, "us-east-1"), ("svc-global", b, "us-east-1")):
        mark = len(server.requests)  # service-specific before global, also inside the services section; a profile's global value does not beat the services' S3 value
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", profile, "--allow-http", "--format", "json", "--out", str(tmp_path / f"{profile}.json")])
        seen += capsys.readouterr().err
        inv = json.loads((tmp_path / f"{profile}.json").read_text())
        assert code.value.code == 0 and inv["connection"]["endpoint"] == server.url and inv["status"] == "complete", profile
        assert len(server.requests) > mark and server.signed_with("labkey", mark) and {r["region"] for r in server.requests[mark:]} == {region}
    assert a.requests and b.requests and probe.requests == []
    mark = len(b.requests)
    with pytest.raises(SystemExit) as code:  # the explicit endpoint and region beat the services section
        lake_discover.main(["scan", "s3://lake/", "--profile", "svc", "--endpoint-url", b.url, "--region", "eu-west-1", "--allow-http", "--format", "json"])
    captured = capsys.readouterr()
    seen += captured.out + captured.err
    assert code.value.code == 0 and json.loads(captured.out)["connection"]["endpoint"] == b.url and b.signed_with("labkey", mark)
    assert {r["region"] for r in b.requests[mark:]} == {"eu-west-1"}
    assert asyncio.run(scan("s3://lake/", profile="svc", allow_http=True))["connection"]["endpoint"] == a.url  # Python resolves the same way
    config = tmp_path / "aws" / "config"
    config.write_text(config.read_text().replace(f"[services shared]\ns3 =\n    endpoint_url = {a.url}", f"[services shared]\ns3 =\n    endpoint_url = {b.url}", 1))  # the services section moved
    before = (len(a.requests), len(b.requests))
    with pytest.raises(SystemExit) as code:  # inspect resolves again and refuses the changed endpoint before any access
        lake_discover.main(["inspect", "s3://lake/", str(tmp_path / "svc.json"), "--profile", "svc", "--allow-http", "--path", "finance/actual.parquet", "--name", "actual"])
    err = capsys.readouterr().err
    assert code.value.code == 2 and "does not match" in err and (len(a.requests), len(b.requests)) == before
    assert "labsecret" not in seen + err


def test_invalid_sdk_setting_is_a_safe_configuration_error(sandbox, capsys, monkeypatch):
    """An unreadable AWS setting is an invalid invocation with a safe message, never the SDK's raw text."""
    servers, _ = sandbox
    for args, profile in ((["--profile", "badcfg"], None), (["--auth", "aws-chain"], "badcfg")):  # the chain reads the setting of its active profile
        if profile:
            monkeypatch.setenv("AWS_PROFILE", profile)
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", *args, "--endpoint-url", servers["a"].url, "--allow-http", "--format", "json"])
        err = capsys.readouterr().err
        assert code.value.code == 2 and "'abc'" not in err and "invalid literal" not in err and "AWS configuration" in err, (args, err)
    with pytest.raises(ValueError, match="AWS configuration"):
        asyncio.run(scan("s3://lake/", profile="badcfg", endpoint_url=servers["a"].url, allow_http=True))
    assert all(server.requests == [] for server in servers.values())


def test_renewal_failure_logs_carry_no_sdk_text(sandbox, capsys):
    """botocore logs a failed renewal with the raw exception and traceback: with any handlers, only a class name remains."""
    servers, tmp_path = sandbox
    servers["a"].rules["!GET /lake?delimiter=/&list-type=2"] = ("delay", 1.5)  # the first one-second credential expires before the next listing
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)  # what an application or a test runner does
    handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))
    root, botocore_credentials = logging.getLogger(), logging.getLogger("botocore.credentials")
    before = (root.level, root.manager.disable, botocore_credentials.level, botocore_credentials.handlers[:], root.handlers[:])
    root.addHandler(handler)
    try:
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", "renew", "--allow-http", "--format", "json"])
    finally:
        root.removeHandler(handler)
    captured = capsys.readouterr()
    log = stream.getvalue()
    assert code.value.code == 3 and json.loads(captured.out)["status"] == "incomplete"
    assert "Traceback" not in log and "SECRET-PROCESS-OUTPUT" not in log and "rotsecret" not in log and str(tmp_path / "process.py") not in log, log[:700]
    assert "botocore.credentials" in log and "CredentialRetrievalError" in log, log  # the failure is still reported, by class name only
    assert "Traceback" not in captured.err and "SECRET-PROCESS-OUTPUT" not in captured.err
    assert (root.level, root.manager.disable, botocore_credentials.level, botocore_credentials.handlers[:], root.handlers[:]) == before  # nothing suppressed globally


def test_signed_query_names_never_reach_inventories_and_mark_coverage_incomplete(sandbox, tmp_path, capsys):
    """A signed query in a child name is not persisted anywhere; the prefix is incomplete and no unsafe subset is selectable."""
    servers, _ = sandbox
    a = servers["a"]
    a.objects |= {
        f"silver/{SIGNED}": parquet("1.00"),
        "silver/hive/year=2025?X-Amz-Signature=SECRET123/a.parquet": parquet("1.00"),
        "silver/X-Amz-Credential=SECRET456/b.parquet": parquet("1.00"),
        "silver/hive/year=2026/c.parquet": parquet("1.00"),
        "silver/ok.parquet": parquet("1.00"),
    }
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "s3://lake/", "--profile", "lab", "--allow-http", "--format", "json", "--out", str(tmp_path / "inv.json")])
    captured = capsys.readouterr()
    inv = json.loads((tmp_path / "inv.json").read_text())
    assert code.value.code == 3 and inv["status"] == "incomplete" and "SECRET" not in captured.out + captured.err
    silver = next(c for c in inv["candidates"] if c["path"] == "silver/")
    assert silver["status"] == "incomplete" and silver["children"] == 4 and "not safely representable" in " ".join(silver["evidence"])  # 2 kept, 2 withheld
    hive = next(c for c in inv["candidates"] if c["path"] == "silver/hive/")
    assert hive["status"] == "incomplete" and hive["partition_keys"] == ["year"]  # the unsafe key never becomes a partition key
    seen = captured.out
    for args, expected in ((["--name", "*orders*", "--format", "parquet"], []), (["--name", "ok*"], ["silver/ok.parquet"]), (["--name", "*Signature*"], []), (["--name", "*Credential*"], [])):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["find", "s3://lake/", "--profile", "lab", "--allow-http", "--output", "json", *args])
        captured = capsys.readouterr()
        seen += captured.out
        assert code.value.code == 3 and [c["path"] for c in json.loads(captured.out)["matches"]] == expected, args
    with pytest.raises(SystemExit):
        lake_discover.main(["find", "s3://lake/", "--profile", "lab", "--allow-http"])
    seen += capsys.readouterr().out  # the default table
    mark = len(a.requests)
    for path in ("silver/hive/", "silver/"):  # affected hints are incomplete: never selectable, never a subset of them
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["inspect", "s3://lake/", str(tmp_path / "inv.json"), "--profile", "lab", "--allow-http", "--path", path, "--name", "x"])
        captured = capsys.readouterr()
        seen += captured.out + captured.err
        assert code.value.code == 2 and len(a.requests) == mark
    with pytest.raises(ValueError):
        asyncio.run(inspect("s3://lake/", inv, path=f"silver/{SIGNED}", name="x", profile="lab", allow_http=True))
    assert all("SECRET" not in c["path"] and "SECRET" not in " ".join(c["evidence"]) for c in inv["candidates"])
    assert all(text not in seen for text in UNSAFE), seen


def test_blocked_inspect_progress_shows_status_and_counters_only(tmp_path, capsys):
    """A blocked finding keeps its reason in the document; progress shows only the status and counters."""
    root = tmp_path / "lake"
    for rel, column in (("sales/year=2025/a.parquet", "amount"), ("sales/year=2026/payroll.parquet", "total")):  # a schema conflict in the last file
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist([{column: "x"}]), target)
    (tmp_path / "inv.json").write_text(json.dumps(asyncio.run(scan(str(root)))))
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["inspect", str(root), str(tmp_path / "inv.json"), "--path", "sales/", "--name", "sales", "--progress", "--format", "json"])
    captured = capsys.readouterr()
    finding = json.loads(captured.out)
    assert code.value.code == 3 and finding["status"] == "blocked" and "payroll.parquet" in finding["reason"]  # the document keeps the name
    lines = captured.err.splitlines()
    assert lines[0] == "inspect: start (file)" and re.fullmatch(r"inspect: blocked; \d+ calls; [0-9.]+ s; 0 file\(s\); \d+ bytes", lines[-1]), lines[-1]
    assert "payroll" not in captured.err and finding["reason"] not in captured.err and "schema conflict" not in captured.err
    assert [line.split(";")[0] for line in lines if line.startswith("footers: ")] == ["footers: 0 of 2 file(s)", "footers: 1 of 2 file(s)", "footers: 2 of 2 file(s)"]  # counters only


def test_find_validates_both_filters_before_any_scan(sandbox, capsys):
    servers, _ = sandbox
    bad: list[dict[str, Any]] = [{"format": []}, {"format": ""}, {"format": "csv"}, {"name": ""}, {"name": 5}, {"name": "ok*", "format": ["parquet"]}]
    for kwargs in bad:
        with pytest.raises(ValueError):
            asyncio.run(find("s3://lake/", profile="lab", allow_http=True, **kwargs))
    for args in (["--format", "csv"], ["--format", ""], ["--name", ""], ["--name", ""] * 2):
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["find", "s3://lake/", "--profile", "lab", "--allow-http", *args])
        assert code.value.code == 2 and capsys.readouterr().out == ""
    assert all(server.requests == [] for server in servers.values())  # zero calls, also for an empty name
