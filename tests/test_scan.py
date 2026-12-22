"""Named scan scenarios on obstore's MemoryStore (no network) and the real CLI on temporary local roots."""

import asyncio
import json
import math
from typing import Any

import pytest
import yaml
from obstore.exceptions import GenericError
from obstore.store import MemoryStore

import lake_discover
from lake_discover import inventory
from lake_discover.inventory import scan, scan_store

COMMIT = "00000000000000000000.json"
CONNECTION = {"store": "file", "ref": None, "endpoint": None}


def build(*keys: str) -> MemoryStore:
    store = MemoryStore()
    for key in keys:
        store.put(key, b"")
    return store


def run(store, *, prefix="root/", **budget):
    return asyncio.run(scan_store(store, prefix, root="/lake", connection=CONNECTION, **budget))


def entry(inventory, path):
    return next(e for e in inventory["candidates"] if e["path"] == path)


def kinds(inv):
    return {c["path"]: c["kind"] for c in inv["candidates"]}


def make_root(tmp_path, *relpaths):
    for rel in relpaths:
        p = tmp_path / "lake" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.touch()
    return tmp_path / "lake"


def test_late_delta_marker_is_found_behind_many_children():
    keys = [f"root/late/{i:04d}/part.parquet" for i in range(1100)] + [f"root/late/_delta_log/{COMMIT}"]
    inv = run(build(*keys))
    e = entry(inv, "late/")
    assert (e["kind"], e["status"]) == ("delta", "candidate")
    assert COMMIT in " ".join(e["evidence"])
    assert inv["used"]["calls"] == 3  # root, late, _delta_log
    assert not [c for c in inv["candidates"] if c["kind"] == "file"]  # a table releases no raw files


def test_both_markers_together_block_and_release_no_files():
    inv = run(
        build(
            "root/both/_delta_log/00000000000000000000.json",
            "root/both/metadata/v1.metadata.json",
            "root/both/part=1/part-00000.parquet",
        )
    )
    e = entry(inv, "both/")
    assert (e["kind"], e["status"]) == ("conflict", "blocked")
    assert "_delta_log/ and metadata/" in e["evidence"][0]
    assert [c["path"] for c in inv["candidates"]] == [".", "both/"]  # nothing below the conflict is listed
    assert inv["status"] == "complete" and inv["unvisited"] == []


def test_damaged_delta_log_is_blocked_without_raw_file_fallback():
    inv = run(
        build(
            "root/damaged/_delta_log/00000000000000000000.json.tmp",
            "root/damaged/_delta_log/00_commit.crc",
            "root/damaged/part=1/part-00000.parquet",
        )
    )
    e = entry(inv, "damaged/")
    assert (e["kind"], e["status"]) == ("delta-marker", "blocked")
    assert [c["path"] for c in inv["candidates"]] == [".", "damaged/"]
    assert inv["status"] == "complete"  # the listing is complete; the candidate is blocked


def test_iceberg_marker_needs_metadata_json():
    inv = run(
        build(
            "root/ice/metadata/00001-abc.metadata.json",
            "root/ice/data/id=1/f.parquet",
            "root/ice-empty/metadata/version-hint.text",
            "root/ice-direct/00001-abc.metadata.json",
            "root/ice-direct/part.parquet",
        )
    )
    assert (entry(inv, "ice/")["kind"], entry(inv, "ice/")["status"]) == ("iceberg", "candidate")
    assert (entry(inv, "ice-empty/")["kind"], entry(inv, "ice-empty/")["status"]) == ("iceberg-marker", "uncertain")
    assert entry(inv, "ice-direct/")["kind"] == "iceberg" and entry(inv, "ice-direct/")["children"] == 2
    assert inv["used"]["calls"] == 6  # root, ice, ice/metadata, ice-empty, ice-empty/metadata, ice-direct; the direct hit needs none


def test_forbidden_prefix_is_denied_not_empty_and_leaks_no_backend_text():
    text = (
        "Generic S3 error: Error performing list request: Error performing GET http://x/lake?list-type=2"
        "&prefix=root%2Flocked%2F&X-Amz-Security-Token=SECRET-TOKEN-123 in 1ms - Server returned non-2xx "
        "status code: 403 Forbidden: <Error><Code>AccessDenied</Code><Token>SECRET-TOKEN-123</Token></Error>"
    )

    class Forbidden:
        def __init__(self, inner):
            self.inner = inner

        async def list_with_delimiter_async(self, prefix=None):
            if prefix == "root/locked/":
                raise GenericError(text)
            return await self.inner.list_with_delimiter_async(prefix)

    inv = run(Forbidden(build("root/locked/part=1/f.parquet", "root/files/a.csv")))
    e = entry(inv, "locked/")
    assert (e["status"], e["http_status"], e["kind"]) == ("denied", 403, "unknown")
    assert "children" not in e and e["evidence"] == ["listing failed; not an empty prefix: access denied (HTTP 403)"]
    assert "SECRET" not in json.dumps(inv)
    assert inv["status"] == "incomplete" and "'denied': 1" in inv["reason"]
    assert entry(inv, "files/")["kind"] == "file-group"  # the independent sibling was still checked


def test_marker_confirmation_failure_keeps_the_marker_kind():
    text = "Generic S3 error: ... Server returned non-2xx status code: 403 Forbidden"

    class Forbidden:
        def __init__(self, inner):
            self.inner = inner

        async def list_with_delimiter_async(self, prefix=None):
            if prefix == "root/d/_delta_log/":
                raise GenericError(text)
            return await self.inner.list_with_delimiter_async(prefix)

    e = entry(run(Forbidden(build("root/d/_delta_log/00000000000000000000.json"))), "d/")
    assert (e["kind"], e["status"], e["http_status"]) == ("delta", "denied", 403)
    assert "_delta_log/ could not be listed: access denied (HTTP 403)" in e["evidence"]


def test_budget_stop_is_explicitly_incomplete():
    inv = run(build(*[f"root/d{i}/f.csv" for i in range(5)]), max_calls=3)
    assert inv["used"]["calls"] == 3
    assert inv["status"] == "incomplete" and "call budget 3 exhausted" in inv["reason"]
    assert inv["unvisited"] == ["d2/", "d3/", "d4/"]  # path order decides what a tight budget reaches


def test_one_call_for_two_subdirectories_leaves_exactly_both_unvisited():
    inv = run(build("root/a/f.parquet", "root/b/f.parquet"), max_calls=1)
    assert inv["used"]["calls"] == 1 and inv["status"] == "incomplete"
    assert inv["unvisited"] == ["a/", "b/"]
    complete = run(build("root/a/f.parquet", "root/b/f.parquet"), max_calls=3)
    assert (complete["used"]["calls"], complete["status"], complete["reason"], complete["unvisited"]) == (
        3, "complete", None, [],
    )  # work that finishes exactly at the limit is not incomplete


def test_budget_end_before_marker_confirmation_lists_the_marker_as_unvisited():
    inv = run(build(f"root/d/_delta_log/{COMMIT}"), max_calls=2)  # root and d/ are listed; the marker would be the third
    e = entry(inv, "d/")
    assert (e["kind"], e["status"]) == ("delta", "incomplete")
    assert e["evidence"][-1] == "budget exhausted before _delta_log/ could be inspected"
    assert inv["unvisited"] == ["d/_delta_log/"] and inv["status"] == "incomplete" and inv["used"]["calls"] == 2


def test_slow_listing_times_out_and_the_rest_continues():
    class Slow:
        def __init__(self, inner):
            self.inner = inner

        async def list_with_delimiter_async(self, prefix=None):
            if prefix == "root/slow/":
                await asyncio.sleep(1)
            return await self.inner.list_with_delimiter_async(prefix)

    inv = run(Slow(build("root/slow/f.parquet", "root/files/a.csv")), call_timeout_s=0.05)
    e = entry(inv, "slow/")
    assert e["status"] == "error" and "timed out after 0.05s" in e["evidence"][0]
    assert entry(inv, "files/")["kind"] == "file-group"
    assert inv["status"] == "incomplete" and "'error': 1" in inv["reason"]


def test_empty_listing_is_uncertain_and_never_called_missing():
    inv = run(build())
    e = entry(inv, ".")
    assert (e["kind"], e["status"], e["children"]) == ("empty", "uncertain", 0)
    assert "cannot tell" in e["evidence"][0]
    assert inv["status"] == "complete"


def test_children_are_classified_separately_and_never_merged():
    inv = run(
        build(
            "root/mixed/part-00000.parquet",
            "root/mixed/notes.txt",
            "root/mixed/year=2024/month=01/f.parquet",
            "root/mixed/year=2024/month=02/f.parquet",
            "root/mixed/extra/readme.md",
            "root/a/copy.parquet",
            "root/b/copy.parquet",  # identical names in two places: two candidates
            "root/hive/year=2023/month=01/f.parquet",
            "root/hive/year=2024/f.parquet",
            "root/inconsistent/year=2023/f.parquet",
            "root/inconsistent/month=01/f.parquet",
            "root/nums/2023/01/f.parquet",
            "root/nums/2024/f.parquet",
            "root/single/year=2023/f.parquet",
        )
    )
    k = kinds(inv)
    assert k["mixed/"] == "mixed" and k["mixed/part-00000.parquet"] == k["mixed/notes.txt"] == "file"
    assert entry(inv, "mixed/notes.txt")["format"] == "unknown" and entry(inv, "mixed/notes.txt")["evidence"] == [".txt"]
    assert k["mixed/year=2024/"] == "hive" and k["mixed/extra/"] == "file-group"
    assert k["a/"] == k["b/"] == "file-group" and k["a/copy.parquet"] == k["b/copy.parquet"] == "file"
    assert k["hive/"] == "hive" and "keys ['year']" in " ".join(entry(inv, "hive/")["evidence"])
    assert entry(inv, "hive/")["partition_keys"] == ["year"]
    assert k["inconsistent/"] == "mixed" and k["nums/"] == "numeric"
    assert k["single/"] == "hive" and entry(inv, "single/")["status"] == "uncertain"  # one child: still a hive hint
    assert "hive/year=2023/" not in k and "nums/2023/" not in k  # dataset roots are not expanded
    assert "inconsistent/year=2023/" in k  # mixed hints are traversed
    assert inv["status"] == "complete" and inv["unvisited"] == []


def test_depth_budget_marks_the_deepest_container_incomplete():
    inv = run(build("root/a/b/c/deep.parquet"), max_depth=1)
    e = entry(inv, "a/")  # depth 1 is listed but not expanded
    assert e["status"] == "incomplete" and "depth budget 1 reached" in " ".join(e["evidence"])
    assert inv["unvisited"] == ["a/b/"]
    deep_marker = run(build(f"root/d/_delta_log/{COMMIT}"), max_depth=1)  # _delta_log/ lies one level deeper than allowed
    assert deep_marker["unvisited"] == ["d/_delta_log/"]
    assert entry(deep_marker, "d/")["status"] == "incomplete" and "depth budget 1 reached before _delta_log/" in " ".join(entry(deep_marker, "d/")["evidence"])


def test_invalid_budgets_are_rejected_before_any_request():
    class Exploding:
        async def list_with_delimiter_async(self, prefix=None):
            raise AssertionError("no request may start")

    bad_limits: list[dict[str, Any]] = [
        {"concurrency": 0}, {"concurrency": -1}, {"max_calls": 0}, {"max_calls": True},
        {"deadline_s": math.nan}, {"deadline_s": math.inf}, {"deadline_s": 0}, {"call_timeout_s": -1}, {"max_depth": -1},
    ]
    for bad in bad_limits:
        with pytest.raises(ValueError):
            run(Exploding(), **bad)


def test_cli_json_and_yaml_are_the_same_inventory_and_match_the_s3_example(tmp_path, capsys):
    root = make_root(tmp_path, "actual.parquet", "budget.parquet")
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root), "--format", "json"])
    assert code.value.code == 0
    as_json = json.loads(capsys.readouterr().out)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root)])
    captured = capsys.readouterr()
    assert code.value.code == 0 and captured.err == ""  # stdout carries the document, stderr nothing
    as_yaml = yaml.safe_load(captured.out)
    def without_times(doc):  # time values vary between runs
        return doc | {"generated": "", "used": doc["used"] | {"elapsed_s": 0}}

    assert without_times(as_json) == without_times(as_yaml)
    assert {k: as_json[k] for k in ("version", "type", "root", "connection", "status", "reason", "listing_only", "unvisited")} == {
        "version": 1, "type": "inventory", "root": str(root),
        "connection": {"store": "file", "ref": None, "endpoint": None},
        "status": "complete", "reason": None, "listing_only": True, "unvisited": [],
    }
    assert as_json["budget"] == {"max_calls": 1000, "max_depth": 25, "deadline_s": 120.0, "call_timeout_s": 30.0, "concurrency": 8}
    assert as_json["used"]["calls"] == 1 and set(as_json["used"]) == {"calls", "elapsed_s"}
    assert as_json["candidates"] == [
        {"path": ".", "kind": "file-group", "status": "candidate", "children": 2, "format": "parquet", "name_families": [], "evidence": ["files: 2; whether they belong together is not visible from names"]},
        {"path": "actual.parquet", "kind": "file", "format": "parquet", "status": "candidate", "evidence": [".parquet"]},
        {"path": "budget.parquet", "kind": "file", "format": "parquet", "status": "candidate", "evidence": [".parquet"]},
    ]
    inventory.validate_inventory(as_json)  # the artifact we write is a valid input for inspect


def test_cli_writes_a_new_file_and_exits_3_for_an_incomplete_inventory(tmp_path, capsys):
    root = make_root(tmp_path, "a/f.parquet", "b/f.parquet")
    out = tmp_path / "inv.json"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root), "--format", "json", "--out", str(out), "--max-calls", "1"])
    assert code.value.code == 3 and capsys.readouterr().out == ""
    inv = json.loads(out.read_text())
    assert inv["status"] == "incomplete" and inv["unvisited"] == ["a/", "b/"]


def test_cli_refuses_to_overwrite_and_keeps_the_existing_bytes(tmp_path, capsys):
    root = make_root(tmp_path, "actual.parquet")
    out = tmp_path / "inventory.yaml"
    out.write_bytes(b"precious bytes\n")
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root), "--out", str(out)])
    assert code.value.code == 2 and "never overwritten" in capsys.readouterr().err
    assert out.read_bytes() == b"precious bytes\n"
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(root), "--out", str(root / "inside.yaml")])
    assert code.value.code == 2 and "outside the local source" in capsys.readouterr().err
    assert not (root / "inside.yaml").exists()


def test_cli_exit_code_3_and_stderr_for_a_simulated_403(tmp_path, capsys, monkeypatch):
    text = "Generic S3 error: ... status code: 403 Forbidden: <Error><Code>AccessDenied</Code><Token>SECRET-TOKEN</Token>"

    class Forbidden:
        async def list_with_delimiter_async(self, prefix=None):
            raise GenericError(text)

    spec = inventory.plan_root(str(tmp_path), endpoint_url=None, allow_http=False, connection_ref=None)
    spec.open = lambda: Forbidden()
    monkeypatch.setattr(inventory, "plan_root", lambda *a, **k: spec)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(tmp_path)])
    captured = capsys.readouterr()
    assert code.value.code == 3
    inv = yaml.safe_load(captured.out)
    assert inv["status"] == "incomplete" and inv["candidates"][0]["http_status"] == 403
    assert "SECRET" not in captured.out + captured.err and "SECRET" not in inv["reason"]


def test_symlink_to_outside_is_not_listed_and_marks_the_area_incomplete(tmp_path):
    root = make_root(tmp_path, "finance/actual.parquet")
    (tmp_path / "outside").mkdir()
    (tmp_path / "outside" / "secret.parquet").touch()
    (root / "finance" / "link.parquet").symlink_to(tmp_path / "outside" / "secret.parquet")
    (root / "finance" / "linkdir").symlink_to(tmp_path / "outside", target_is_directory=True)
    inv = asyncio.run(scan(str(root)))
    e = entry(inv, "finance/")
    assert [c["path"] for c in inv["candidates"]] == [".", "finance/", "finance/actual.parquet"]
    assert e["status"] == "incomplete" and e["children"] == 3
    assert "2 child name(s) not safely representable or symlink(s) not followed" in e["evidence"][-1]
    assert inv["status"] == "incomplete" and inv["unvisited"] == []


def test_same_lake_from_another_working_directory_has_the_same_root_and_paths(tmp_path, monkeypatch):
    make_root(tmp_path, "finance/actual.parquet")
    monkeypatch.chdir(tmp_path)
    relative = asyncio.run(scan("lake/finance"))
    monkeypatch.chdir("/")
    absolute = asyncio.run(scan(str(tmp_path / "lake" / "finance")))
    assert relative["root"] == absolute["root"] == str(tmp_path / "lake" / "finance")
    assert [c["path"] for c in relative["candidates"]] == [".", "actual.parquet"]


@pytest.mark.parametrize(
    "root",
    [
        "https://host/lake?X-Amz-Signature=abc123",
        "gs://bucket/prefix",
        "s3://bucket/prefix?X-Amz-Signature=abc123",
        "s3://user:pw@bucket/prefix",
        "file:///tmp/lake?x=1",
    ],
)
def test_unsafe_roots_are_rejected_without_echoing_the_input(root):
    with pytest.raises(ValueError) as info:
        asyncio.run(scan(root))
    assert "abc123" not in str(info.value) and "user:pw" not in str(info.value)


def test_endpoint_rules_and_silent_environment_overrides(monkeypatch):
    for var in ("AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_S3_EXPRESS"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "lakedummy")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "lakedummy123")  # S3 roots need explicit credentials in the environment
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    for bad in ("http://minio.example:9000", "https://user:pw@host", "https://host/path", "https://host?x=1", "ftp://host"):
        with pytest.raises(ValueError) as info:
            inventory.plan_root("s3://bucket/prefix", endpoint_url=bad, allow_http=True, connection_ref=None)
        assert "user:pw" not in str(info.value)
    spec = inventory.plan_root("s3://bucket/prefix", endpoint_url="https://S3.Example.COM:443/", allow_http=False, connection_ref="lake")
    assert spec.connection == {"store": "s3", "ref": "lake", "endpoint": "https://s3.example.com:443"} and spec.prefix == "prefix/"
    spec = inventory.plan_root("s3a://bucket", endpoint_url="http://127.0.0.1:9000", allow_http=True, connection_ref=None)
    assert spec.connection == {"store": "s3", "ref": None, "endpoint": "http://127.0.0.1:9000"} and spec.root == "s3://bucket/" and spec.prefix is None
    with pytest.raises(ValueError):  # http only for loopback with explicit allow_http
        inventory.plan_root("s3://bucket", endpoint_url="http://127.0.0.1:9000", allow_http=False, connection_ref=None)
    with pytest.raises(ValueError) as info:
        inventory.plan_root("s3://bucket", endpoint_url="http://example.com:9000", allow_http=True, connection_ref=None)
    assert "loopback" in str(info.value)
    with pytest.raises(ValueError) as info:
        inventory.plan_root("s3://bucket", endpoint_url=None, allow_http=False, connection_ref="bad name!")
    assert "connection reference" in str(info.value)
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:1")  # beats even an explicit endpoint
    with pytest.raises(ValueError, match="AWS_ENDPOINT_URL_S3"):
        inventory.plan_root("s3://bucket", endpoint_url="https://s3.example.com", allow_http=False, connection_ref=None)
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3")
    monkeypatch.setenv("AWS_ENDPOINT", "http://127.0.0.1:1")  # only applies without an explicit endpoint
    inventory.plan_root("s3://bucket", endpoint_url="https://s3.example.com", allow_http=False, connection_ref=None)
    with pytest.raises(ValueError, match="AWS_ENDPOINT"):
        inventory.plan_root("s3://bucket", endpoint_url=None, allow_http=False, connection_ref=None)


def test_v0_inventories_are_rejected_with_a_rescan_hint():
    with pytest.raises(ValueError, match="scan again"):
        inventory.validate_inventory({"version": 0})
    inv = asyncio.run(scan("/nonexistent-local-root-for-test"))
    assert inv["status"] == "incomplete" and entry(inv, ".")["status"] == "not-found"
    inventory.validate_inventory(inv)
