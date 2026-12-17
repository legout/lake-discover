"""M14 · Azure Blob / ADLS Gen2 through Blob (C1, C2), against a synthetic loopback endpoint only.

The fake ``azure.identity`` hands out synthetic bearer tokens; the loopback server records every request, so the
address, the token handover, paging, exact ranges, 403 and the absence of writes are observed, not assumed.
Network cases run only under a proven sandbox (tests/sandbox.sh). Live Azure compatibility is not shown here.
"""

import asyncio
import io
import json
import sys
import types
from datetime import UTC, datetime, timedelta

import pytest
import yaml
from loopaz import LoopAzure
from loops3 import parquet

import lake_discover
from lake_discover import export_ossie, find, inspect, scan

pytestmark = pytest.mark.network

TOKEN = "SYNTHETIC-BEARER-"  # noqa: S105
OBJECTS = {
    "cont/lake/sales/year=2025/a.parquet": parquet("20.00"), "cont/lake/sales/year=2026/b.parquet": parquet("30.00"),
    "cont/lake/finance/actual.parquet": parquet("10.00"), "cont/lake/readme.txt": b"hello", "cont/lake2/outside.parquet": parquet("1.00"),
    "cont/lake/locked/x.parquet": parquet("2.00"), "other/lake/elsewhere.parquet": parquet("3.00"),
}


def inject_loopback(monkeypatch, server, *, lifetime=3600, delay=None):
    """The only way a test reaches the loopback: the product refuses endpoints, so the store is rebuilt here, with the
    product's own credential hook and a synthetic one-off expiry. Production code never sees this endpoint."""
    from obstore.store import AzureStore

    from lake_discover._store import RootSpec

    def open_store(self):
        return AzureStore(self.bucket, prefix=self.prefix, config={"account_name": self.account, "endpoint": f"{server.url}/{self.account}", "allow_http": True}, credential_provider=self.credentials)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(RootSpec, "open", open_store)


@pytest.fixture
def fake_sdk(monkeypatch):
    """A synthetic azure.identity (no real SDK, no real token) issuing numbered bearer tokens; yields the list of issued tokens."""
    issued: list[str] = []

    class Credential:
        def get_token(self, scope, **kwargs):
            assert scope == "https://storage.azure.com/.default"
            issued.append(f"{TOKEN}{len(issued)}")
            return types.SimpleNamespace(token=issued[-1], expires_on=int((datetime.now(UTC) + timedelta(hours=1)).timestamp()))

    identity = types.ModuleType("azure.identity")
    setattr(identity, "DefaultAzureCredential", Credential)  # noqa: B010
    package = types.ModuleType("azure")
    setattr(package, "identity", identity)  # noqa: B010
    monkeypatch.setitem(sys.modules, "azure", package)
    monkeypatch.setitem(sys.modules, "azure.identity", identity)
    return issued


@pytest.fixture
def azure(monkeypatch, fake_sdk):
    server = LoopAzure(dict(OBJECTS), page=2)
    server.start()
    inject_loopback(monkeypatch, server)
    yield server, fake_sdk
    server.stop()


def options(server, **extra):
    return {"account": "acct", "auth": "azure-default", **extra}


def run_scan(server, root="az://cont/lake/", **extra):
    return asyncio.run(scan(root, **options(server, **extra)))  # type: ignore[arg-type]


def test_listing_address_token_pages_prefix_boundary_and_no_writes(azure):
    server, issued = azure
    inv = run_scan(server)
    assert inv["root"] == "az://acct/cont/lake/" and inv["connection"] == {"store": "az", "ref": None, "endpoint": None}
    paths = {c["path"]: c for c in inv["candidates"]}
    assert paths["sales/"]["kind"] == "hive" and "finance/" in paths and "locked/" in paths and "readme.txt" in paths
    assert not any("outside" in p or "elsewhere" in p or "lake2" in p for p in paths), paths  # the prefix is a boundary: lake2/ and another container stay out
    root_lists = [r for r in server.lists() if r["query"].get("prefix") == "lake/"]
    assert len(root_lists) >= 2 and [r["query"].get("marker") for r in root_lists[:2]] == [None, "2"], root_lists  # a second page really was requested
    assert all(r["path"].startswith("/acct/cont") for r in server.requests) and not any("lake/lake" in r["query"].get("prefix", "") for r in server.requests)  # account, container, no double prefix
    assert all(r["method"] == "GET" for r in server.requests)  # nothing but reads
    assert server.requests and all(r["authorization"] == f"Bearer {issued[0]}" for r in server.requests)
    assert TOKEN not in json.dumps(inv) and "FAKE" not in json.dumps(inv)


def test_a_new_call_gets_a_new_token(azure):
    server, issued = azure
    run_scan(server)
    mark = len(server.requests)
    run_scan(server)
    assert len(issued) == 2 and {r["authorization"] for r in server.requests[mark:]} == {f"Bearer {issued[1]}"}


def test_denied_listing_is_flagged_and_the_scan_is_incomplete(azure):
    server, _ = azure
    server.deny.append("prefix=lake%2Flocked%2F")
    inv = run_scan(server)
    locked = next(c for c in inv["candidates"] if c["path"] == "locked/")
    assert locked["status"] == "denied" and inv["status"] == "incomplete" and "AuthorizationFailure" not in json.dumps(inv)


def test_find_through_the_python_api_and_cli_exit_code(azure, tmp_path, capsys):
    server, _ = azure
    search = asyncio.run(find("az://cont/lake/", name="*actual*", **options(server)))
    assert search["type"] == "search" and search["status"] == "complete" and [m["path"] for m in search["matches"]] == ["finance/actual.parquet"]
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", "az://cont/lake/", "--account", "acct", "--auth", "azure-default", "--format", "json"])
    out = capsys.readouterr().out
    assert code.value.code == 0 and json.loads(out)["root"] == "az://acct/cont/lake/" and TOKEN not in out


def test_inspect_reads_three_exact_ranges_nothing_else_and_the_finding_exports_offline(azure):
    server, _ = azure
    inv = run_scan(server)
    mark = len(server.requests)
    finding = asyncio.run(inspect("az://cont/lake/", inv, path="finance/actual.parquet", name="actual", **options(server)))
    assert finding["status"] == "verified" and finding["root"] == "az://acct/cont/lake/" and finding["connection"]["store"] == "az"
    size = len(OBJECTS["cont/lake/finance/actual.parquet"])
    sent = server.requests[mark:]
    blob_reads = [r for r in sent if r["query"].get("comp") != "list"]
    assert [r["path"] for r in blob_reads] == ["/acct/cont/lake/finance/actual.parquet"] * 3 and all(r["method"] == "GET" for r in sent), sent
    first = blob_reads[0]["range"]
    assert first == "bytes=0-3" and blob_reads[1]["range"] == f"bytes={size - 8}-{size - 1}", [r["range"] for r in blob_reads]  # magic, trailer
    data = OBJECTS["cont/lake/finance/actual.parquet"]
    footer_length = int.from_bytes(data[-8:-4], "little")  # the Parquet trailer: 4 bytes little-endian footer length, then PAR1
    assert data[-4:] == b"PAR1" and 0 < footer_length <= size - 12
    assert blob_reads[2]["range"] == f"bytes={size - 8 - footer_length}-{size - 9}", (blob_reads[2]["range"], size, footer_length)  # exactly the footer, right before the trailer
    lists = [(r["query"]["prefix"], r["query"].get("marker")) for r in sent if r["query"].get("comp") == "list"]
    assert len(lists) + len(blob_reads) == len(sent) and {prefix for prefix, _ in lists} == {"lake/", "lake/finance/"}, lists  # the re-listing walks the selection path only; nothing else is read
    before = len(server.requests)
    server.stop()  # the export contacts nothing
    model = export_ossie([yaml.safe_load(io.StringIO(yaml.safe_dump(finding)))], model="m")
    assert model["datasets"][0]["name"] == "actual" and len(server.requests) == before and server.stops == 1


def test_a_token_expiring_within_one_store_is_refreshed_before_the_next_request(azure, monkeypatch):
    """The same store, a one-second token: the second request after its expiry carries a newly issued token."""
    server, issued = azure

    class Short:
        def get_token(self, scope, **kwargs):
            issued.append(f"{TOKEN}{len(issued)}")
            return types.SimpleNamespace(token=issued[-1], expires_on=int(datetime.now(UTC).timestamp()) + 1)

    monkeypatch.setattr(sys.modules["azure.identity"], "DefaultAzureCredential", Short)
    from lake_discover._store import plan_root

    store = plan_root("az://cont/lake/", account="acct", auth="azure-default", endpoint_url=None, allow_http=False, connection_ref=None).open()

    async def two_lists():
        await store.list_with_delimiter_async("")
        await asyncio.sleep(1.5)
        await store.list_with_delimiter_async("")

    asyncio.run(two_lists())
    tokens = [r["authorization"] for r in server.requests]
    assert len(issued) >= 2 and tokens[0] == f"Bearer {issued[0]}" and tokens[-1] == f"Bearer {issued[-1]}" != tokens[0], (issued, tokens)


def test_default_addressing_is_the_account_blob_origin_and_endpoints_are_refused(fake_sdk):
    """Only the synthetic SDK is patched (autouse AWS/Azure env isolation stays): no loopback seam, so the store is the product's own."""
    server = LoopAzure({})  # a live loopback listener that must never be contacted
    server.start()
    try:
        from lake_discover._store import plan_root

        spec = plan_root("az://cont/lake/", account="acct", auth="azure-default", endpoint_url=None, allow_http=False, connection_ref=None)
        store = spec.open()
        assert store.config["account_name"] == "acct" and store.config["container_name"] == "cont" and "endpoint" not in store.config, store.config
        assert spec.connection["endpoint"] is None and fake_sdk == []  # no token was fetched merely by planning and opening
        for extra in ({"endpoint_url": server.url}, {"endpoint_url": server.url, "allow_http": True}, {"endpoint_url": "https://evil.example"}, {"allow_http": True}, {"endpoint_url": ""}):
            with pytest.raises(ValueError, match="endpoint override"):
                plan_root("az://cont/lake/", account="acct", auth="azure-default", connection_ref=None, **{"endpoint_url": None, "allow_http": False, **extra})
        assert server.requests == [] and fake_sdk == []
    finally:
        server.stop()


def test_a_saved_inventory_with_an_azure_endpoint_is_rejected_offline(azure):
    server, _ = azure
    inv = run_scan(server)
    from lake_discover.inventory import validate_inventory

    validate_inventory(inv)
    inv["connection"]["endpoint"] = "https://evil.example"
    with pytest.raises(ValueError, match="no endpoint"):
        validate_inventory(inv)


@pytest.mark.parametrize(
    "kwargs, message",
    (
        ({"auth": None}, "--auth azure-default"),
        ({"account": None}, "--account"),
        ({"account": "Bad_Name"}, "account"),
        ({"auth": "aws-chain"}, "azure-default"),
        ({"profile": "lab"}, "only --account"),
        ({"region": "eu-west-1"}, "only --account"),
        ({"access_key_id": "k", "secret_access_key": "s"}, "only --account"),
    ),
)
def test_invalid_azure_options_fail_before_any_request(azure, kwargs, message):
    server, issued = azure
    opts = {k: v for k, v in options(server).items() if kwargs.get(k, ...) is not None} | {k: v for k, v in kwargs.items() if v is not None}
    with pytest.raises(ValueError, match=message):
        asyncio.run(scan("az://cont/lake/", **opts))  # type: ignore[arg-type]
    assert server.requests == [] and issued == []


def test_account_and_azure_auth_are_refused_for_other_stores(azure, tmp_path):
    server, _ = azure
    (tmp_path / "d").mkdir()
    for root, extra in ((str(tmp_path / "d"), {"account": "acct"}), (str(tmp_path / "d"), {"auth": "azure-default"}), ("s3://lake/", {"account": "acct"})):
        with pytest.raises(ValueError):
            asyncio.run(scan(root, **extra))  # type: ignore[arg-type]
    assert server.requests == []


@pytest.mark.parametrize("name", ("AZURE_STORAGE_ENDPOINT", "AZURE_SKIP_SIGNATURE", "AZURE_STORAGE_SAS_TOKEN", "AZURE_STORAGE_ACCOUNT_KEY"))
def test_environment_that_would_redirect_or_replace_the_credential_is_refused(azure, monkeypatch, name):
    server, issued = azure
    monkeypatch.setenv(name, "http://127.0.0.1:9" if "ENDPOINT" in name else "true")
    with pytest.raises(ValueError, match=name):
        run_scan(server)
    assert server.requests == [] and issued == []


def test_a_missing_extra_is_import_error_with_install_hint_before_any_request(azure, monkeypatch):
    server, _ = azure
    monkeypatch.setitem(sys.modules, "azure.identity", None)
    with pytest.raises(ImportError, match="lake-discover\\[azure\\]"):
        run_scan(server)
    assert server.requests == []


def test_a_failing_credential_is_an_error_status_never_anonymous(azure, monkeypatch):
    server, _ = azure

    class Broken:
        def get_token(self, *a, **k):
            raise RuntimeError("SECRET-TENANT-DETAIL")

    monkeypatch.setattr(sys.modules["azure.identity"], "DefaultAzureCredential", Broken)
    inv = run_scan(server)
    assert inv["status"] == "incomplete" and "SECRET-TENANT-DETAIL" not in json.dumps(inv) and server.requests == []


def test_a_saved_azure_inventory_must_match_the_account_on_inspect(azure):
    server, _ = azure
    inv = run_scan(server)
    with pytest.raises(ValueError):
        asyncio.run(inspect("az://cont/lake/", inv, path="finance/actual.parquet", name="actual", **options(server, account="other")))
