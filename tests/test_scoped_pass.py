"""Scoped repair pass: parser diagnostics, a dangling services reference, marker directories with dropped
children, and SDK log redaction limited to our own credential operation.

Offline cases use MemoryStore or a local root. Network cases (loopback) run only under a proven sandbox.
The fake STS client runs botocore's real parser over a synthetic AssumeRole response, so the parser's
DEBUG body log really happens without any network.
"""

import asyncio
import json
import logging
import textwrap

import pytest
from obstore.store import MemoryStore

import lake_discover
from lake_discover import inventory, scan

COMMIT = "00000000000000000000.json"
SIGNED = "part?X-Amz-Signature=SECRET123"
FAKE_KEY, FAKE_SECRET, FAKE_TOKEN = "FAKEASSUMEKEY", "SECRET-ASSUME-ROLE", "SESSION-TOKEN-FAKE"
ASSUME_ROLE_XML = f"""<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>{FAKE_KEY}</AccessKeyId>
      <SecretAccessKey>{FAKE_SECRET}</SecretAccessKey>
      <SessionToken>{FAKE_TOKEN}</SessionToken>
      <Expiration>2126-12-16T23:00:00Z</Expiration>
    </Credentials>
    <AssumedRoleUser><Arn>arn:aws:sts::111122223333:assumed-role/reader/session</Arn><AssumedRoleId>AROAEXAMPLE:session</AssumedRoleId></AssumedRoleUser>
  </AssumeRoleResult>
  <ResponseMetadata><RequestId>abc-123</RequestId></ResponseMetadata>
</AssumeRoleResponse>""".encode()


@pytest.mark.parametrize(
    "args, fragments",
    (
        (["--secret=ZQ'XW"], ("ZQ", "XW")),
        (["--secret-access-key-stdin=ZQ'XW"], ("ZQ", "XW")),
        (["--max-calls", "ZQ'XW"], ("ZQ", "XW")),
        (["--format", "ya'ml"], ("ya'ml",)),
    ),
)
def test_parser_diagnostics_never_show_a_value_or_its_fragments(tmp_path, capsys, args, fragments):
    """argparse quotes values; a value with an apostrophe ends the quoting early, so the quoted-value rule alone leaks its start."""
    local = tmp_path / "lake"
    local.mkdir()
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(local), *args])
    err = capsys.readouterr().err
    assert code.value.code == 2, err
    assert "ZQ'XW" not in err and "ya'ml" not in err and not any(fragment in err for fragment in fragments), err


@pytest.mark.parametrize(
    "marker, real, kind",
    (("_delta_log/", COMMIT, "delta"), ("_delta_log/", None, "delta-marker"), ("metadata/", "v1.metadata.json", "iceberg"), ("metadata/", None, "iceberg-marker")),
)
def test_marker_directory_with_a_dropped_signed_child_keeps_the_parent_incomplete(tmp_path, capsys, marker, real, kind):
    """A signed name inside a marker directory is dropped; that must leave the confirmation incomplete, never candidate, blocked or uncertain."""
    local = tmp_path / "lake" / "late"
    (local / marker).mkdir(parents=True)
    (local / marker / SIGNED).touch()
    if real:
        (local / marker / real).touch()
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(tmp_path / "lake"), "--format", "json"])
    out = capsys.readouterr().out
    inv = json.loads(out)
    late = next(c for c in inv["candidates"] if c["path"] == "late/")
    assert code.value.code == 3 and inv["status"] == "incomplete" and "SECRET123" not in out, late
    assert late["kind"] == kind and late["status"] == "incomplete" and "not safely representable" in " ".join(late["evidence"]), late
    store = MemoryStore()  # the store-level view agrees
    store.put(f"root/late/{marker}{SIGNED}", b"")
    if real:
        store.put(f"root/late/{marker}{real}", b"")
    inv2 = asyncio.run(inventory.scan_store(store, "root/", root="/lake", connection={"store": "file", "ref": None, "endpoint": None}))
    late2 = next(c for c in inv2["candidates"] if c["path"] == "late/")
    assert inv2["status"] == "incomplete" and late2["status"] == "incomplete" and late2["kind"] == kind, late2


@pytest.fixture
def role_sandbox(sandbox, monkeypatch):
    """A role profile whose STS client is a fake that parses a synthetic AssumeRole response with botocore's real parser."""
    servers, work = sandbox
    a = servers["a"]
    a.secrets[FAKE_KEY] = FAKE_SECRET
    config = work / "aws" / "config"
    config.write_text(
        config.read_text()
        + textwrap.dedent(
            f"""

            [profile static]
            endpoint_url = {a.url}

            [profile role]
            role_arn = arn:aws:iam::111122223333:role/reader
            source_profile = static
            endpoint_url = {a.url}

            [profile dangling]
            services = no-such-section
            endpoint_url = {a.url}
            """
        )
    )
    (work / "aws" / "credentials").write_text((work / "aws" / "credentials").read_text() + "\n[static]\naws_access_key_id = labkey\naws_secret_access_key = labsecret\n")
    botocore_credentials = pytest.importorskip("botocore.credentials")
    import botocore.parsers
    import botocore.session

    shape = botocore.session.get_session().get_service_model("sts").operation_model("AssumeRole").output_shape
    parser = botocore.parsers.create_parser("query")

    def assume_role(**kwargs):  # the real parser, hence its DEBUG body log, over a synthetic response
        return parser.parse({"body": ASSUME_ROLE_XML, "headers": {"x-amzn-requestid": "abc-123"}, "status_code": 200}, shape)

    class FakeSts:
        def assume_role(self, **kwargs):
            return assume_role(**kwargs)

    monkeypatch.setattr(botocore_credentials, "_get_client_creator", lambda session, region_name: lambda service_name, **kwargs: FakeSts())
    return servers, work, parser, shape, assume_role


class Capture(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def text(self) -> str:
        return "\n".join(f"{r.name} {r.levelname} {r.getMessage()}" for r in self.records)


@pytest.mark.network
def test_dangling_services_reference_fails_closed_before_any_request(role_sandbox, capsys, monkeypatch):
    """A profile that names a services section which does not exist is an invalid configuration, never a regional endpoint."""
    servers, work, *_ = role_sandbox
    monkeypatch.delenv("AWS_ENDPOINT_URL")  # only the sandbox stands between an unresolved endpoint and the outside
    for extra in ([], ["--endpoint-url", servers["a"].url]):
        with pytest.raises(ValueError, match="services"):
            asyncio.run(scan("s3://lake/", profile="dangling", allow_http=True, **({"endpoint_url": servers["a"].url} if extra else {})))
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", "dangling", "--allow-http", "--format", "json", *extra])
        captured = capsys.readouterr()
        assert code.value.code == 2 and captured.out == "" and "services" in captured.err, (extra, captured.err)
    assert all(server.requests == [] for server in servers.values())


@pytest.mark.network
def test_sdk_log_redaction_is_scoped_to_our_operation_and_covers_parsed_responses(role_sandbox, capsys):
    """During our credential operation botocore's records keep no body, token or error text; afterwards they pass untouched."""
    servers, work, parser, shape, assume_role = role_sandbox
    a = servers["a"]
    capture = Capture()
    root = logging.getLogger()
    root.addHandler(capture)
    previous = root.level
    root.setLevel(logging.DEBUG)  # the parser's DEBUG body record really happens
    try:
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", "role", "--allow-http", "--format", "json"])
        assert code.value.code == 0 and json.loads(capsys.readouterr().out)["status"] == "complete" and a.signed_with(FAKE_KEY)
        during = capture.text()
        capture.records.clear()
        assume_role()  # an unrelated operation of the same SDK, afterwards: the same record is left as it is
        logging.getLogger("botocore.credentials").warning("unrelated %s", "PLAIN-TEXT-UNRELATED")
        after = capture.text()
    finally:
        root.removeHandler(capture)
        root.setLevel(previous)
    assert "SECRET-ASSUME-ROLE" not in during and "SESSION-TOKEN-FAKE" not in during, during[-600:]
    assert "Response body" in during and "details withheld" in during, during  # the parser's DEBUG body log was redacted
    assert "SECRET-ASSUME-ROLE" in after and "Response body" in after and "PLAIN-TEXT-UNRELATED" in after, after  # nothing altered outside our operation
    assert logging.getLogger("botocore.parsers").level == logging.NOTSET and logging.getLogger("botocore.credentials").level == logging.NOTSET


SRC_KEY, SRC_SECRET, SRC_TOKEN = "ASIASOURCEKEYID123", "SRC-SECRET-KEY-VALUE", "SRC-SESSION-TOKEN-VALUE"


@pytest.mark.network
def test_sdk_signing_and_request_logs_of_assume_role_are_redacted_only_during_our_operation(sandbox, monkeypatch, capsys):
    """Real signing of a real STS request (fake transport): botocore.auth/endpoint DEBUG records name the temporary source key and token."""
    servers, work = sandbox
    a = servers["a"]
    a.secrets[FAKE_KEY] = FAKE_SECRET
    config = work / "aws" / "config"
    config.write_text(
        config.read_text()
        + f"\n[profile static]\nregion = eu-west-1\nendpoint_url = {a.url}\n\n[profile role]\nregion = eu-west-1\nrole_arn = arn:aws:iam::111122223333:role/reader\nsource_profile = static\nendpoint_url = {a.url}\n"
    )
    creds = work / "aws" / "credentials"
    creds.write_text(creds.read_text() + f"\n[static]\naws_access_key_id = {SRC_KEY}\naws_secret_access_key = {SRC_SECRET}\naws_session_token = {SRC_TOKEN}\n")
    import botocore.awsrequest
    import botocore.httpsession

    sent: list[str] = []

    def send(self, request):  # the real client signed `request` already; only the transport is fake
        sent.append(request.headers.get("Authorization", b"").decode() if isinstance(request.headers.get("Authorization"), bytes) else str(request.headers.get("Authorization")))
        return botocore.awsrequest.AWSResponse(request.url, 200, {}, type("Raw", (), {"stream": lambda self, *a, **k: iter([ASSUME_ROLE_XML]), "read": lambda self, *a, **k: ASSUME_ROLE_XML})())

    monkeypatch.setattr(botocore.httpsession.URLLib3Session, "send", send)
    capture = Capture()
    root = logging.getLogger()
    root.addHandler(capture)
    previous = root.level
    root.setLevel(logging.DEBUG)
    try:
        with pytest.raises(SystemExit) as code:
            lake_discover.main(["scan", "s3://lake/", "--profile", "role", "--allow-http", "--format", "json"])
        scan_out = capsys.readouterr().out
        assert code.value.code == 0 and sent and SRC_KEY in sent[0], (sent, scan_out[-900:])  # the request really was signed with the source key
        during = capture.text()
        capture.records.clear()
        logging.getLogger("botocore.auth").debug("Signature:\n%s", "PLAIN-SIGNATURE-UNRELATED")
        logging.getLogger("botocore.endpoint").debug("Sending http request: %s", "PLAIN-UNRELATED " + SRC_TOKEN)
        after = capture.text()
    finally:
        root.removeHandler(capture)
        root.setLevel(previous)
    for secret in (SRC_KEY, SRC_SECRET, SRC_TOKEN, FAKE_SECRET, FAKE_TOKEN):
        assert secret not in during, (secret, during[-800:])
    assert "PLAIN-SIGNATURE-UNRELATED" in after and SRC_TOKEN in after, after  # unrelated logging passes untouched afterwards
    for name in ("botocore.auth", "botocore.endpoint", "botocore.parsers", "botocore.credentials"):
        assert not logging.getLogger(name).filters, name


@pytest.mark.parametrize("marker, tmp_kind", (("_delta_log/", "delta-marker"), ("metadata/", "iceberg-marker")))
def test_dropped_signed_sibling_beside_a_weak_marker_keeps_the_parent_incomplete(tmp_path, capsys, marker, tmp_kind):
    """The signed sibling is dropped at the parent's listing; the marker confirmation must not overwrite incomplete with blocked/uncertain."""
    local = tmp_path / "lake" / "late"
    (local / marker).mkdir(parents=True)
    (local / marker / "tmp").touch()  # weak marker: no commit / metadata file
    (local / SIGNED).touch()
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["scan", str(tmp_path / "lake"), "--format", "json"])
    out = capsys.readouterr().out
    inv = json.loads(out)
    late = next(c for c in inv["candidates"] if c["path"] == "late/")
    assert code.value.code == 3 and inv["status"] == "incomplete" and "SECRET123" not in out, late
    assert late["kind"] == tmp_kind and late["status"] == "incomplete" and "not safely representable" in " ".join(late["evidence"]), late


@pytest.mark.parametrize("marker, kind", (("_delta_log/", "delta"), ("metadata/", "iceberg")))
def test_denied_marker_listing_beside_a_dropped_signed_sibling_stays_denied(marker, kind):
    """A 403 on the marker LIST is the more specific fact: denied with HTTP 403 (never overwritten by incomplete); the scan is incomplete anyway."""
    from obstore.exceptions import BaseError

    store = MemoryStore()
    store.put(f"root/late/{marker}tmp", b"")
    store.put(f"root/late/{SIGNED}", b"")

    class Denying:
        async def list_with_delimiter_async(self, prefix):
            if prefix == f"root/late/{marker}":
                raise BaseError("Generic S3 error: Client error, status: 403, body: SECRET123")
            return await store.list_with_delimiter_async(prefix)

    inv = asyncio.run(inventory.scan_store(Denying(), "root/", root="/lake", connection={"store": "file", "ref": None, "endpoint": None}))
    late = next(c for c in inv["candidates"] if c["path"] == "late/")
    assert late["kind"] == kind and late["status"] == "denied" and late["http_status"] == 403, late
    assert inv["status"] == "incomplete" and "SECRET123" not in json.dumps(inv), inv
