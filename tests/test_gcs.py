"""M16 · Google Cloud Storage (C1, C2), synthetic evidence only.

Roots are ``gs://bucket[/prefix]`` with ``--auth gcp-adc``. The product pins the library's Google origin and offers no
endpoint option, so the loopback server is injected by the test seam only, behind a synthetic ``google.auth``. Network
cases run only under tests/sandbox.sh. Live Google Cloud Storage compatibility is not shown by any of this.
"""

import asyncio
import io
import json
import sys
import types
from datetime import UTC, datetime, timedelta

import pytest
import yaml
from loopgcs import LoopGcs
from loops3 import parquet

import lake_discover
from lake_discover import export_ossie, find, inspect, scan
from lake_discover._store import RootSpec, plan_root

pytestmark = pytest.mark.network

ROOT = "gs://bkt/lake/"
TOKEN = "SYNTHETIC-BEARER-"  # noqa: S105
OBJECTS = {
    "bkt/lake/sales/year=2025/a.parquet": parquet("20.00"), "bkt/lake/sales/year=2026/b.parquet": parquet("30.00"),
    "bkt/lake/finance/actual.parquet": parquet("10.00"), "bkt/lake/readme.txt": b"hello", "bkt/lake2/outside.parquet": parquet("1.00"),
    "bkt/lake/locked/x.parquet": parquet("2.00"), "other/lake/elsewhere.parquet": parquet("3.00"), "bkt/Lake/Case.parquet": parquet("7.00"),
}
OPTIONS = {"auth": "gcp-adc"}


@pytest.fixture
def fake_sdk(monkeypatch):
    """A synthetic google.auth: ADC credentials whose refresh() issues numbered tokens with a naive UTC expiry, as the real library does."""
    issued: list[str] = []
    lifetime = {"seconds": 3600}

    class Credentials:
        token: str | None = None
        expiry: datetime | None = None

        def refresh(self, request):
            assert request is not None
            issued.append(f"{TOKEN}{len(issued)}")
            self.token, self.expiry = issued[-1], datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=lifetime["seconds"])

    def default(scopes=None, **kwargs):
        assert scopes == ["https://www.googleapis.com/auth/devstorage.read_only"]  # read-only scope, nothing wider
        return Credentials(), "synthetic-project"

    google, auth, transport, requests = (types.ModuleType(n) for n in ("google", "google.auth", "google.auth.transport", "google.auth.transport.requests"))
    setattr(auth, "default", default)  # noqa: B010
    setattr(requests, "Request", lambda: object())  # noqa: B010
    setattr(google, "auth", auth)  # noqa: B010
    setattr(auth, "transport", transport)  # noqa: B010
    setattr(transport, "requests", requests)  # noqa: B010
    for name, module in (("google", google), ("google.auth", auth), ("google.auth.transport", transport), ("google.auth.transport.requests", requests)):
        monkeypatch.setitem(sys.modules, name, module)
    return types.SimpleNamespace(issued=issued, lifetime=lifetime)


@pytest.fixture
def gcs(monkeypatch, fake_sdk):
    """The loopback server behind the test-only seam: the real store construction with the base URL swapped to loopback."""
    server = LoopGcs(dict(OBJECTS), page=2)
    server.start()
    from obstore.store import GCSStore

    def open_store(self):
        return GCSStore(self.bucket, prefix=self.prefix, config={"base_url": server.url}, credential_provider=self.credentials)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(RootSpec, "open", open_store)
    yield server, fake_sdk.issued
    server.stop()


def run_scan(root=ROOT, **extra):
    return asyncio.run(scan(root, **{**OPTIONS, **extra}))  # type: ignore[arg-type]


def test_real_store_addresses_the_pinned_google_origin_and_bucket(fake_sdk):
    spec = plan_root(ROOT, endpoint_url=None, allow_http=False, connection_ref=None, auth="gcp-adc")
    store = spec.open()
    assert store.config == {"bucket": "bkt"} and store.prefix == "lake" and spec.connection == {"store": "gs", "ref": None, "endpoint": None}, store.config
    assert fake_sdk.issued == []  # planning and opening fetch no token


def test_library_resolves_the_request_uri_on_the_google_origin_without_sending_it(fake_sdk):
    """Under the sandbox the request cannot leave: the retry error carries the URI obstore built, which is the evidence for the address."""
    from obstore.store import GCSStore

    store = GCSStore("bkt", prefix="lake/", credential_provider=lambda: {"token": "x", "expires_at": datetime.now(UTC) + timedelta(hours=1)}, retry_config={"max_retries": 0, "retry_timeout": timedelta(seconds=2)})  # type: ignore[arg-type]
    with pytest.raises(Exception) as caught:
        asyncio.run(store.list_with_delimiter_async(""))
    assert "https://storage.googleapis.com/bkt?list-type=2&delimiter=%2F&prefix=lake%2F" in str(caught.value), str(caught.value)


@pytest.mark.parametrize("name", ("GOOGLE_BASE_URL", "GOOGLE_BEARER_TOKEN", "GOOGLE_SKIP_SIGNATURE", "GOOGLE_SERVICE_ACCOUNT_KEY", "GOOGLE_BUCKET"))
def test_environment_redirection_is_refused_before_credential_resolution(fake_sdk, monkeypatch, name):
    monkeypatch.setenv(name, "http://127.0.0.1:9" if "URL" in name else "true")
    with pytest.raises(ValueError, match=name):
        run_scan()
    assert fake_sdk.issued == []


def test_listing_pages_prefix_isolation_token_and_get_only(gcs):
    server, issued = gcs
    inv = run_scan()
    assert inv["root"] == ROOT and inv["connection"] == {"store": "gs", "ref": None, "endpoint": None}
    paths = {c["path"]: c for c in inv["candidates"]}
    assert paths["sales/"]["kind"] == "hive" and "finance/" in paths and "locked/" in paths and "readme.txt" in paths
    assert not any(word in p for p in paths for word in ("outside", "elsewhere", "Case")), paths  # lake2/, another bucket and Lake/ stay out
    root_lists = [r for r in server.lists() if r["query"].get("prefix") == "lake/"]
    assert [r["query"].get("continuation-token") for r in root_lists[:2]] == [None, "2"], root_lists  # a second page was requested
    assert all(r["path"].startswith("/bkt") for r in server.requests) and all(r["query"].get("prefix", "lake/").startswith("lake/") for r in server.lists())
    assert all(r["method"] == "GET" for r in server.requests) and {r["authorization"] for r in server.requests} == {f"Bearer {issued[0]}"}
    assert TOKEN not in json.dumps(inv)


def test_denied_prefix_is_flagged_and_incomplete(gcs):
    server, _ = gcs
    server.deny.append("prefix=lake%2Flocked%2F")
    inv = run_scan()
    locked = next(c for c in inv["candidates"] if c["path"] == "locked/")
    assert locked["status"] == "denied" and locked["http_status"] == 403 and inv["status"] == "incomplete" and "AccessDenied" not in json.dumps(inv)


def test_find_and_cli_exit_code(gcs, capsys):
    search = asyncio.run(find(ROOT, name="*actual*", **OPTIONS))  # type: ignore[arg-type]
    assert search["type"] == "search" and search["status"] == "complete" and [m["path"] for m in search["matches"]] == ["finance/actual.parquet"]
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", ROOT, "--auth", "gcp-adc", "--format", "json"])
    out = capsys.readouterr().out
    assert code.value.code == 0 and json.loads(out)["root"] == ROOT and TOKEN not in out


def test_bucket_and_prefix_case_are_kept(gcs):
    server, _ = gcs
    inv = run_scan("gs://bkt/Lake/")
    assert inv["root"] == "gs://bkt/Lake/" and [c["path"] for c in inv["candidates"] if c["kind"] == "file"] == ["Case.parquet"]
    assert {r["query"]["prefix"] for r in server.lists()} == {"Lake/"}


def test_inspect_reads_three_exact_ranges_nothing_else_and_exports_offline(gcs):
    server, _ = gcs
    inv = run_scan()
    mark = len(server.requests)
    finding = asyncio.run(inspect(ROOT, inv, path="finance/actual.parquet", name="actual", **OPTIONS))  # type: ignore[arg-type]
    assert finding["status"] == "verified" and finding["root"] == ROOT and finding["connection"]["store"] == "gs"
    data = OBJECTS["bkt/lake/finance/actual.parquet"]
    size = len(data)
    sent = server.requests[mark:]
    reads = [r for r in sent if r["query"].get("list-type") != "2"]
    assert [r["path"] for r in reads] == ["/bkt/lake/finance/actual.parquet"] * 3 and all(r["method"] == "GET" for r in sent), sent
    footer_length = int.from_bytes(data[-8:-4], "little")  # the trailer: footer length (little-endian), then PAR1
    assert data[-4:] == b"PAR1" and 0 < footer_length <= size - 12
    assert [r["range"] for r in reads] == ["bytes=0-3", f"bytes={size - 8}-{size - 1}", f"bytes={size - 8 - footer_length}-{size - 9}"], [r["range"] for r in reads]
    lists = {r["query"]["prefix"] for r in sent if r["query"].get("list-type") == "2"}
    assert len(reads) + sum(1 for r in sent if r["query"].get("list-type") == "2") == len(sent) and lists == {"lake/", "lake/finance/"}, lists
    before = len(server.requests)
    server.stop()
    model = export_ossie([yaml.safe_load(io.StringIO(yaml.safe_dump(finding)))], model="m")
    assert model["datasets"][0]["name"] == "actual" and len(server.requests) == before and server.stops == 1


def test_a_token_expiring_within_one_store_is_refreshed(gcs, fake_sdk):
    server, issued = gcs
    fake_sdk.lifetime["seconds"] = 1
    store = plan_root(ROOT, endpoint_url=None, allow_http=False, connection_ref=None, auth="gcp-adc").open()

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
        (ROOT, {"auth": None}, "--auth gcp-adc"),
        (ROOT, {"auth": "azure-default"}, "gcp-adc"),
        (ROOT, {"auth": "aws-chain"}, "gcp-adc"),
        (ROOT, {"account": "acct"}, "--account"),
        (ROOT, {"profile": "lab"}, "only --auth"),
        (ROOT, {"region": "eu-west-1"}, "only --auth"),
        (ROOT, {"access_key_id": "k", "secret_access_key": "s"}, "only --auth"),
        (ROOT, {"endpoint_url": "http://127.0.0.1:9"}, "endpoint override"),
        (ROOT, {"endpoint_url": "https://evil.example"}, "endpoint override"),
        (ROOT, {"allow_http": True}, "endpoint override"),
        (ROOT, {"endpoint_url": ""}, "endpoint override"),
        ("gs://Bad_Bucket/x/", {}, "bucket name"),
        ("gs://a/x/", {}, "bucket name"),
        ("gs:///x/", {}, "bucket name"),
        ("gs://bkt/lake/../x", {}, "relative path"),
        ("gs://bkt/lake/a?sig=1", {}, "query"),
        ("gs://bkt/lake/a#frag", {}, "query"),
    ),
)
def test_invalid_gs_options_and_roots_fail_before_any_request_or_token(gcs, root, kwargs, message):
    server, issued = gcs
    with pytest.raises(ValueError, match=message):
        asyncio.run(scan(root, **{**OPTIONS, **kwargs}))  # type: ignore[arg-type]
    assert server.requests == [] and issued == []


def test_gcp_adc_does_not_leak_to_other_providers(gcs, tmp_path):
    (tmp_path / "d").mkdir()
    for root, extra in ((str(tmp_path / "d"), {"auth": "gcp-adc"}), ("s3://lake/", {"auth": "gcp-adc"}), ("az://cont/lake/", {"auth": "gcp-adc", "account": "acct"}), (f"onelake://{'1' * 8}-{'2' * 4}-{'3' * 4}-{'4' * 4}-{'5' * 12}/{'a' * 8}-{'b' * 4}-{'c' * 4}-{'d' * 4}-{'e' * 12}/Files/", {"auth": "gcp-adc"})):
        with pytest.raises(ValueError):
            asyncio.run(scan(root, **extra))  # type: ignore[arg-type]
    assert gcs[0].requests == []


def test_a_missing_extra_is_an_import_error_with_install_hint_before_any_request(gcs, monkeypatch):
    server, _ = gcs
    monkeypatch.setitem(sys.modules, "google.auth", None)
    with pytest.raises(ImportError, match="lake-discover\\[gcs\\]"):
        run_scan()
    assert server.requests == []


def test_a_failing_credential_is_an_error_status_never_anonymous(gcs, monkeypatch):
    server, _ = gcs

    def broken(request):
        raise RuntimeError("SECRET-PROJECT-DETAIL")

    monkeypatch.setattr(sys.modules["google.auth"], "default", lambda scopes=None, **kw: (types.SimpleNamespace(refresh=broken), "p"))
    inv = run_scan()
    assert inv["status"] == "incomplete" and "SECRET-PROJECT-DETAIL" not in json.dumps(inv) and server.requests == []


def test_saved_documents_are_strict_about_gs(gcs):
    from lake_discover.inventory import validate_inventory

    inv = run_scan()
    validate_inventory(inv)
    for mutate, message in (
        (lambda d: d["connection"].update(endpoint="https://evil.example"), "no endpoint"),
        (lambda d: d.update(root="gs://bkt/lake"), "canonical"),
        (lambda d: d.update(root="gs://BKT/lake/"), "canonical"),
        (lambda d: d.update(root="s3://bkt/lake/"), "canonical"),
        (lambda d: d["connection"].update(store="s3"), "canonical"),
    ):
        broken = json.loads(json.dumps(inv))
        mutate(broken)
        with pytest.raises(ValueError, match=message):
            validate_inventory(broken)


def test_inspect_rejects_an_inventory_of_another_bucket(gcs):
    inv = run_scan()
    with pytest.raises(ValueError):
        asyncio.run(inspect("gs://other/lake/", inv, path="finance/actual.parquet", name="actual", **OPTIONS))  # type: ignore[arg-type]
