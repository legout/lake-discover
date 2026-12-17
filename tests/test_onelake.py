"""M15 · Microsoft Fabric OneLake through its Blob endpoint (C1, C2), synthetic evidence only.

Roots are ``onelake://workspace-id/item-id/Files[/prefix]``. The product pins the library's Fabric origin
(https://onelake.blob.fabric.microsoft.com) and offers no endpoint option, so the loopback server is injected by the
test seam only, with a synthetic ``azure.identity``. Network cases run only under tests/sandbox.sh. Live OneLake
compatibility is not shown by any of this.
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
from lake_discover._store import RootSpec, plan_root

pytestmark = pytest.mark.network

WS, ITEM, OTHER_ITEM, OTHER_WS = "11111111-2222-3333-4444-555555555555", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee", "99999999-2222-3333-4444-555555555555"
ROOT = f"onelake://{WS}/{ITEM}/Files/lake/"
TOKEN = "SYNTHETIC-BEARER-"  # noqa: S105
OBJECTS = {
    f"{WS}/{ITEM}/Files/lake/sales/year=2025/a.parquet": parquet("20.00"), f"{WS}/{ITEM}/Files/lake/sales/year=2026/b.parquet": parquet("30.00"),
    f"{WS}/{ITEM}/Files/lake/finance/actual.parquet": parquet("10.00"), f"{WS}/{ITEM}/Files/lake/readme.txt": b"hello",
    f"{WS}/{ITEM}/Files/lake2/outside.parquet": parquet("1.00"), f"{WS}/{ITEM}/Files/lake/locked/x.parquet": parquet("2.00"),
    f"{WS}/{ITEM}/Tables/lake/tables.parquet": parquet("4.00"), f"{WS}/{OTHER_ITEM}/Files/lake/otheritem.parquet": parquet("5.00"),
    f"{OTHER_WS}/{ITEM}/Files/lake/otherws.parquet": parquet("6.00"),
}
OPTIONS = {"auth": "azure-default"}


@pytest.fixture
def fake_sdk(monkeypatch):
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
def onelake(monkeypatch, fake_sdk):
    """The loopback server behind the test-only seam: the real store construction with the endpoint swapped to loopback."""
    server = LoopAzure(dict(OBJECTS), page=2)
    server.start()
    from obstore.store import AzureStore

    def open_store(self):
        config = {"account_name": "onelake", "endpoint": f"{server.url}/onelake", "allow_http": True}
        return AzureStore(self.bucket, prefix=self.prefix, config=config, credential_provider=self.credentials)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(RootSpec, "open", open_store)
    yield server, fake_sdk
    server.stop()


def run_scan(root=ROOT, **extra):
    return asyncio.run(scan(root, **{**OPTIONS, **extra}))  # type: ignore[arg-type]


def test_real_store_addresses_the_pinned_fabric_origin_with_workspace_container_and_item_files_prefix(fake_sdk):
    """The product's own store (no seam): Fabric Blob origin by the library, workspace as container, ITEM/Files/prefix as prefix; the token goes nowhere else."""
    spec = plan_root(ROOT, endpoint_url=None, allow_http=False, connection_ref=None, auth="azure-default")
    store = spec.open()
    assert store.config == {"account_name": "onelake", "container_name": WS, "use_fabric_endpoint": "true"}, store.config
    assert store.prefix == f"{ITEM}/Files/lake" and spec.connection == {"store": "onelake", "ref": None, "endpoint": None} and fake_sdk == []


def test_library_resolves_the_request_uri_on_the_microsoft_origin_without_sending_it(fake_sdk):
    """Under the sandbox the request cannot leave: the retry error carries the URI obstore built, which is the evidence for the address."""
    from obstore.store import AzureStore

    store = AzureStore(WS, prefix=f"{ITEM}/Files/lake/", config={"account_name": "onelake", "use_fabric_endpoint": True}, credential_provider=lambda: {"token": "x", "expires_at": datetime.now(UTC) + timedelta(hours=1)}, retry_config={"max_retries": 0, "retry_timeout": timedelta(seconds=2)})  # type: ignore[arg-type]
    with pytest.raises(Exception) as caught:
        asyncio.run(store.list_with_delimiter_async(""))
    text = str(caught.value)
    assert f"https://onelake.blob.fabric.microsoft.com/{WS}?restype=container&comp=list&prefix={ITEM}%2FFiles%2Flake%2F&delimiter=%2F" in text, text


@pytest.mark.parametrize("name", ("AZURE_STORAGE_ENDPOINT", "AZURE_ENDPOINT", "AZURE_STORAGE_ACCOUNT_KEY", "AZURE_SKIP_SIGNATURE", "AZURE_STORAGE_SAS_TOKEN"))
def test_environment_redirection_is_refused_before_credential_resolution(fake_sdk, monkeypatch, name):
    monkeypatch.setenv(name, "http://127.0.0.1:9" if "ENDPOINT" in name else "true")
    with pytest.raises(ValueError, match=name):
        run_scan()
    assert fake_sdk == []


def test_listing_pages_prefix_isolation_token_and_get_only(onelake):
    server, issued = onelake
    inv = run_scan()
    assert inv["root"] == ROOT and inv["connection"] == {"store": "onelake", "ref": None, "endpoint": None}
    paths = {c["path"]: c for c in inv["candidates"]}
    assert paths["sales/"]["kind"] == "hive" and "finance/" in paths and "locked/" in paths and "readme.txt" in paths
    assert not any(word in p for p in paths for word in ("outside", "tables", "otheritem", "otherws")), paths  # lake2/, Tables/, another item, another workspace stay out
    root_lists = [r for r in server.lists() if r["query"].get("prefix") == f"{ITEM}/Files/lake/"]
    assert [r["query"].get("marker") for r in root_lists[:2]] == [None, "2"], root_lists  # a second page was requested
    assert all(r["path"].startswith(f"/onelake/{WS}") for r in server.requests), [r["path"] for r in server.requests]  # only this workspace, no other container
    assert all(r["query"].get("prefix", f"{ITEM}/Files/").startswith(f"{ITEM}/Files/lake/") for r in server.lists())  # only this item's Files prefix, never doubled
    assert all(r["method"] == "GET" for r in server.requests) and {r["authorization"] for r in server.requests} == {f"Bearer {issued[0]}"}
    assert TOKEN not in json.dumps(inv)


def test_denied_prefix_is_flagged_and_incomplete(onelake):
    server, _ = onelake
    server.deny.append(f"prefix={ITEM}%2FFiles%2Flake%2Flocked%2F")
    inv = run_scan()
    locked = next(c for c in inv["candidates"] if c["path"] == "locked/")
    assert locked["status"] == "denied" and locked["http_status"] == 403 and inv["status"] == "incomplete" and "AuthorizationFailure" not in json.dumps(inv)


def test_find_and_cli_exit_code(onelake, capsys):
    server, _ = onelake
    search = asyncio.run(find(ROOT, name="*actual*", **OPTIONS))  # type: ignore[arg-type]
    assert search["type"] == "search" and search["status"] == "complete" and [m["path"] for m in search["matches"]] == ["finance/actual.parquet"]
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", ROOT, "--auth", "azure-default", "--format", "json"])
    out = capsys.readouterr().out
    assert code.value.code == 0 and json.loads(out)["root"] == ROOT and TOKEN not in out


def test_inspect_reads_three_exact_ranges_nothing_else_and_exports_offline(onelake):
    server, _ = onelake
    inv = run_scan()
    mark = len(server.requests)
    finding = asyncio.run(inspect(ROOT, inv, path="finance/actual.parquet", name="actual", **OPTIONS))  # type: ignore[arg-type]
    assert finding["status"] == "verified" and finding["root"] == ROOT and finding["connection"]["store"] == "onelake"
    data = OBJECTS[f"{WS}/{ITEM}/Files/lake/finance/actual.parquet"]
    size = len(data)
    sent = server.requests[mark:]
    reads = [r for r in sent if r["query"].get("comp") != "list"]
    assert [r["path"] for r in reads] == [f"/onelake/{WS}/{ITEM}/Files/lake/finance/actual.parquet"] * 3 and all(r["method"] == "GET" for r in sent), sent
    footer_length = int.from_bytes(data[-8:-4], "little")  # the trailer: footer length (little-endian), then PAR1
    assert data[-4:] == b"PAR1" and 0 < footer_length <= size - 12
    assert [r["range"] for r in reads] == ["bytes=0-3", f"bytes={size - 8}-{size - 1}", f"bytes={size - 8 - footer_length}-{size - 9}"], [r["range"] for r in reads]
    lists = {r["query"]["prefix"] for r in sent if r["query"].get("comp") == "list"}
    assert len(reads) + sum(1 for r in sent if r["query"].get("comp") == "list") == len(sent) and lists == {f"{ITEM}/Files/lake/", f"{ITEM}/Files/lake/finance/"}, lists
    before = len(server.requests)
    server.stop()
    model = export_ossie([yaml.safe_load(io.StringIO(yaml.safe_dump(finding)))], model="m")
    assert model["datasets"][0]["name"] == "actual" and len(server.requests) == before and server.stops == 1


def test_a_token_expiring_within_one_store_is_refreshed(onelake, monkeypatch):
    server, issued = onelake

    class Short:
        def get_token(self, scope, **kwargs):
            issued.append(f"{TOKEN}{len(issued)}")
            return types.SimpleNamespace(token=issued[-1], expires_on=int(datetime.now(UTC).timestamp()) + 1)

    monkeypatch.setattr(sys.modules["azure.identity"], "DefaultAzureCredential", Short)
    store = plan_root(ROOT, endpoint_url=None, allow_http=False, connection_ref=None, auth="azure-default").open()

    async def two_lists():
        await store.list_with_delimiter_async("")
        await asyncio.sleep(1.5)
        await store.list_with_delimiter_async("")

    asyncio.run(two_lists())
    tokens = [r["authorization"] for r in server.requests]
    assert len(issued) >= 2 and tokens[0] == f"Bearer {issued[0]}" and tokens[-1] == f"Bearer {issued[-1]}" != tokens[0], (issued, tokens)


@pytest.mark.parametrize(
    "root, kwargs, message",
    (
        (ROOT, {"auth": None}, "--auth azure-default"),
        (ROOT, {"auth": "aws-chain"}, "azure-default"),
        (ROOT, {"account": "acct"}, "--account"),
        (ROOT, {"profile": "lab"}, "only --auth"),
        (ROOT, {"region": "eu-west-1"}, "only --auth"),
        (ROOT, {"access_key_id": "k", "secret_access_key": "s"}, "only --auth"),
        (ROOT, {"endpoint_url": "http://127.0.0.1:9"}, "endpoint override"),
        (ROOT, {"endpoint_url": "https://evil.example"}, "endpoint override"),
        (ROOT, {"allow_http": True}, "endpoint override"),
        (ROOT, {"endpoint_url": ""}, "endpoint override"),
        (f"onelake://Sales/{ITEM}/Files/", {}, "GUIDs"),
        (f"onelake://{WS}/Lakehouse/Files/", {}, "GUIDs"),
        (f"onelake://{WS}/{ITEM[:-1]}g/Files/", {}, "GUIDs"),  # not hex
        (f"onelake://{WS}x/{ITEM}/Files/", {}, "GUIDs"),
        (f"onelake://{WS}/{ITEM}/files/", {}, "Files area"),  # the literal Files is case-sensitive
        (f"onelake://{WS}/{ITEM}/FILES/", {}, "Files area"),
        (f"onelake://{WS}/{ITEM}/Tables/x", {}, "Files area"),
        (f"onelake://{WS}/{ITEM}", {}, "Files area"),
        (f"onelake://{WS}/{ITEM}/Files/../x", {}, "relative path"),
        (f"onelake://{WS}/{ITEM}/Files/a?sig=1", {}, "query"),
    ),
)
def test_invalid_onelake_options_and_roots_fail_before_any_request_or_token(onelake, root, kwargs, message):
    server, issued = onelake
    with pytest.raises(ValueError, match=message):
        asyncio.run(scan(root, **{**OPTIONS, **kwargs}))  # type: ignore[arg-type]
    assert server.requests == [] and issued == []


def test_account_and_azure_auth_do_not_leak_to_other_roots(onelake, tmp_path):
    (tmp_path / "d").mkdir()
    for root, extra in ((str(tmp_path / "d"), {"auth": "azure-default"}), ("s3://lake/", {"auth": "azure-default"}), ("az://cont/lake/", {"auth": "azure-default"})):
        with pytest.raises(ValueError):
            asyncio.run(scan(root, **extra))  # type: ignore[arg-type]
    assert onelake[0].requests == []


def test_a_missing_extra_is_an_import_error_with_install_hint_before_any_request(onelake, monkeypatch):
    server, _ = onelake
    monkeypatch.setitem(sys.modules, "azure.identity", None)
    with pytest.raises(ImportError, match="lake-discover\\[azure\\]"):
        run_scan()
    assert server.requests == []


def test_a_failing_credential_is_an_error_status_never_anonymous(onelake, monkeypatch):
    server, _ = onelake

    class Broken:
        def get_token(self, *a, **k):
            raise RuntimeError("SECRET-TENANT-DETAIL")

    monkeypatch.setattr(sys.modules["azure.identity"], "DefaultAzureCredential", Broken)
    inv = run_scan()
    assert inv["status"] == "incomplete" and "SECRET-TENANT-DETAIL" not in json.dumps(inv) and server.requests == []


def test_saved_documents_are_strict_about_onelake(onelake):
    from lake_discover.inventory import validate_inventory

    inv = run_scan()
    validate_inventory(inv)
    for mutate, message in (
        (lambda d: d["connection"].update(endpoint="https://evil.example"), "no endpoint"),
        (lambda d: d.update(root=f"onelake://{WS}/{ITEM}/Files/lake"), "canonical"),
        (lambda d: d.update(root=f"az://acct/{WS}/{ITEM}/Files/lake/"), "canonical"),
        (lambda d: d.update(root=f"onelake://Sales/{ITEM}/Files/lake/"), "canonical"),
        (lambda d: d.update(root=f"onelake://{WS}/{ITEM.upper()}/Files/lake/"), "canonical"),  # saved documents hold the lowercase form only
    ):
        broken = json.loads(json.dumps(inv))
        mutate(broken)
        with pytest.raises(ValueError, match=message):
            validate_inventory(broken)


def test_inspect_rejects_an_inventory_of_another_item(onelake):
    server, _ = onelake
    inv = run_scan()
    with pytest.raises(ValueError):
        asyncio.run(inspect(f"onelake://{WS}/{OTHER_ITEM}/Files/lake/", inv, path="finance/actual.parquet", name="actual", **OPTIONS))  # type: ignore[arg-type]


@pytest.mark.parametrize("swap", (str.lower, str.upper, lambda text: "".join(c.upper() if i % 2 else c for i, c in enumerate(text))), ids=("lower", "upper", "mixed"))
def test_guids_are_accepted_in_any_hex_case_and_stored_lowercase(onelake, swap, capsys):
    """C1 requires ids, not lowercase-only input: both ids may be typed in any case, documents and requests carry the lowercase form."""
    server, _ = onelake
    typed = f"onelake://{swap(WS)}/{swap(ITEM)}/Files/lake/"
    inv = asyncio.run(scan(typed, **OPTIONS))  # type: ignore[arg-type]
    assert inv["root"] == ROOT and "sales/" in {c["path"] for c in inv["candidates"]}, inv["root"]
    assert all(r["path"].startswith(f"/onelake/{WS}") for r in server.requests) and server.lists()[0]["query"]["prefix"] == f"{ITEM}/Files/lake/"
    finding = asyncio.run(inspect(typed, inv, path="finance/actual.parquet", name="actual", **OPTIONS))  # type: ignore[arg-type]
    assert finding["status"] == "verified" and finding["root"] == ROOT
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["find", typed, "--auth", "azure-default", "--name", "*actual*", "--output", "json"])
    assert code.value.code == 0 and json.loads(capsys.readouterr().out)["root"] == ROOT


def test_only_the_ids_are_folded_files_and_the_prefix_stay_case_sensitive(onelake):
    server, _ = onelake
    server.objects[f"{WS}/{ITEM}/Files/Lake/CaseSensitive.parquet"] = parquet("7.00")
    inv = asyncio.run(scan(f"onelake://{WS.upper()}/{ITEM.upper()}/Files/Lake/", **OPTIONS))  # type: ignore[arg-type]
    assert inv["root"] == f"onelake://{WS}/{ITEM}/Files/Lake/" and [c["path"] for c in inv["candidates"] if c["kind"] == "file"] == ["CaseSensitive.parquet"]
    assert {r["query"]["prefix"] for r in server.lists()} == {f"{ITEM}/Files/Lake/"}  # not folded to lake/
