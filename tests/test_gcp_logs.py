"""google-auth logs structured DEBUG extras (request headers with a source bearer, JWT assertions in bodies): during our
credential operation none of that may reach any handler, and nothing outside it may be altered.

Runs the real google-auth with a stub HTTP transport (no network, no sockets); skipped when the optional extra is absent.
"""

import datetime
import json
import logging
import threading

import pytest

pytest.importorskip("google.auth")  # pyright: ignore
pytest.importorskip("cryptography")
import requests  # noqa: E402
from google.auth import credentials as gcred  # noqa: E402  # pyright: ignore[reportMissingImports]
from google.auth import impersonated_credentials  # noqa: E402  # pyright: ignore[reportMissingImports]
from google.auth.transport.requests import Request  # noqa: E402  # pyright: ignore[reportMissingImports]
from google.oauth2 import service_account  # noqa: E402  # pyright: ignore[reportMissingImports]
from requests.adapters import BaseAdapter  # noqa: E402

from lake_discover._gcp import AdcCredentials  # noqa: E402

SOURCE_BEARER, ACCESS = "SOURCE-BEARER-MARKER", "ISSUED-ACCESS-TOKEN"  # noqa: S105
STANDARD = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {"message", "asctime", "taskName"}


class Stub(BaseAdapter):
    """Answers every HTTPS request with a synthetic token response; records the requests it was given."""

    def __init__(self):
        super().__init__()
        self.sent: list[tuple[str | None, bytes | str | None]] = []

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        self.sent.append((request.url, request.body))
        response = requests.Response()
        url = request.url or ""
        response.status_code, response.url = 200, url
        body = {"accessToken": ACCESS, "expireTime": "2126-01-01T00:00:00Z"} if "iamcredentials" in url else {"access_token": ACCESS, "expires_in": 3600, "token_type": "Bearer"}
        response._content = json.dumps(body).encode()
        response.headers["Content-Type"] = "application/json"
        return response

    def close(self):
        pass


class SourceCredentials(gcred.Credentials):
    def __init__(self):
        super().__init__()
        self.token = SOURCE_BEARER
        self.expiry = datetime.datetime.now(datetime.UTC).replace(tzinfo=None) + datetime.timedelta(hours=1)

    def refresh(self, request):
        pass

    def apply(self, headers, token=None):
        headers["authorization"] = f"Bearer {self.token}"


class Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record):
        self.records.append(record)

    def everything(self) -> str:
        """Message and every extra attribute of every record, as text."""
        parts = []
        for r in self.records:
            parts.append(r.getMessage())
            parts.extend(repr(v) for k, v in r.__dict__.items() if k not in STANDARD)
        return "\n".join(parts)

    def extras(self) -> list[str]:
        return [k for r in self.records for k in r.__dict__ if k not in STANDARD]


@pytest.fixture
def sdk_logs():
    capture, logger = Capture(), logging.getLogger("google")
    level = logger.level
    logger.addHandler(capture)
    logger.setLevel(logging.DEBUG)
    yield capture
    logger.removeHandler(capture)
    logger.setLevel(level)


def service_account_credentials():
    from cryptography.hazmat.primitives import serialization  # pyright: ignore[reportMissingImports]
    from cryptography.hazmat.primitives.asymmetric import rsa  # pyright: ignore[reportMissingImports]

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    info = {"type": "service_account", "client_email": "sa@p.iam.gserviceaccount.com", "private_key": pem, "private_key_id": "kid", "token_uri": "https://oauth2.googleapis.com/token", "project_id": "p"}
    return service_account.Credentials.from_service_account_info(info, scopes=["https://www.googleapis.com/auth/devstorage.read_only"])


def make_hook(credentials, adapter):
    session = requests.Session()
    session.mount("https://", adapter)
    return AdcCredentials(lambda scopes=None, **kw: (credentials, "p"), lambda: Request(session=session))


def impersonated():
    return impersonated_credentials.Credentials(source_credentials=SourceCredentials(), target_principal="sa@p.iam.gserviceaccount.com", target_scopes=["https://www.googleapis.com/auth/devstorage.read_only"])


@pytest.mark.parametrize("make", (impersonated, service_account_credentials), ids=("impersonated-source-bearer", "service-account-jwt-assertion"))
def test_no_extra_or_secret_reaches_a_handler_during_our_operation_and_the_factory_is_restored(sdk_logs, make):
    original = (logging.Logger.handle, threading.Thread.start)
    adapter = Stub()
    credential = make_hook(make(), adapter)()
    assert credential["token"] == ACCESS and adapter.sent  # the real SDK really ran its refresh through the stub
    assert [r for r in sdk_logs.records if r.name.startswith("google")] == []  # every owned google.* record is suppressed, not masked
    text = sdk_logs.everything()
    assert SOURCE_BEARER not in text and ACCESS not in text and "assertion" not in text.lower(), text[:400]
    assert (logging.Logger.handle, threading.Thread.start) == original


def test_preformatted_exception_text_with_a_bearer_marker_cannot_escape_an_owned_operation(sdk_logs):
    """Text that was formatted before logging (exc_text, an f-string message) cannot be masked reliably: owned records are dropped."""
    def broken(scopes=None, **kw):
        error = RuntimeError("Bearer SECRET-BEARER-MARKER")
        logging.getLogger("google.auth._default").error(f"Background refresh failed due to: {error}", exc_info=True)
        record = logging.getLogger("google.auth.transport.requests").makeRecord("google.auth.transport.requests", logging.ERROR, __file__, 1, "x", (), None)
        record.exc_text = "Traceback ... Bearer SECRET-BEARER-MARKER"
        logging.getLogger("google.auth.transport.requests").handle(record)
        raise error

    hook = AdcCredentials(broken, lambda: None)
    with pytest.raises(RuntimeError):
        hook()
    assert hook.error == "RuntimeError" and sdk_logs.records == [] and "SECRET-BEARER-MARKER" not in sdk_logs.everything()


def test_unrelated_records_and_later_google_records_are_untouched(sdk_logs):
    """Scope: only our operation. Before and after it, google.* extras pass as the SDK made them; other loggers always do."""
    adapter = Stub()
    credentials = impersonated()
    session = requests.Session()
    session.mount("https://", adapter)
    other = logging.getLogger("unrelated.library")
    other.addHandler(sdk_logs)
    other.setLevel(logging.DEBUG)
    try:
        before = len(sdk_logs.records)
        hook = AdcCredentials(lambda scopes=None, **kw: (credentials, "p"), lambda: Request(session=session))
        hook()
        other.debug("hello %s", "world", extra={"payload": "KEPT"})
        assert sdk_logs.records[-1].payload == "KEPT"  # type: ignore[attr-defined]
        mark = len(sdk_logs.records)
        credentials.refresh(Request(session=session))  # the SDK used outside our operation: unaltered, extras present
        later = [r for r in sdk_logs.records[mark:] if r.name.startswith("google")]
        assert later and any("httpRequest" in r.__dict__ for r in later) and before == 0
    finally:
        other.removeHandler(sdk_logs)


def test_a_concurrent_unrelated_google_record_is_untouched_while_our_operation_is_paused(sdk_logs):
    """Deterministic overlap: our discovery is held inside the operation while another thread logs a parameterized google.*
    record with a structured extra and an exception; its message, fields and traceback must arrive as made, ours must not."""
    entered, release = threading.Event(), threading.Event()
    log = logging.getLogger("google.cloud.unrelated")

    def default(scopes=None, **kw):
        log.debug("ours %s", "ARG", extra={"httpRequest": {"headers": {"authorization": "Bearer OWN-MARKER"}}})  # sanitized: in our context
        entered.set()
        assert release.wait(10)
        return SourceCredentials(), "p"

    hook = AdcCredentials(default, lambda: None)
    worker = threading.Thread(target=lambda: hook(), name="ours")
    worker.start()
    try:
        assert entered.wait(10)  # our operation is active and paused
        before = len(sdk_logs.records)
        try:
            raise ValueError("OTHER-FAILURE")
        except ValueError:
            log.error("operation %s failed", "other", extra={"payload": "OTHER-PAYLOAD"}, exc_info=True)
        other = sdk_logs.records[before]
        assert other.getMessage() == "operation other failed" and other.payload == "OTHER-PAYLOAD"  # type: ignore[attr-defined]
        assert other.exc_info and other.exc_info[0] is ValueError and "OTHER-FAILURE" in logging.Formatter().format(other)
        assert not any(r.msg.startswith("ours") for r in sdk_logs.records) and "OWN-MARKER" not in sdk_logs.everything()  # ours: suppressed
    finally:
        release.set()
        worker.join(10)


def test_overlapping_operations_and_exceptions_restore_the_hook_only_after_the_last_one(sdk_logs):
    original = (logging.Logger.handle, threading.Thread.start)
    first_in, release = threading.Event(), threading.Event()

    def slow(scopes=None, **kw):
        first_in.set()
        assert release.wait(10)
        return SourceCredentials(), "p"

    def failing(scopes=None, **kw):
        raise RuntimeError("SECRET-DETAIL")

    holder = AdcCredentials(slow, lambda: None)
    worker = threading.Thread(target=lambda: holder())
    worker.start()
    try:
        assert first_in.wait(10)
        assert (logging.Logger.handle, threading.Thread.start) != original
        with pytest.raises(RuntimeError):
            AdcCredentials(failing, lambda: None)()  # an overlapping operation that fails
        assert (logging.Logger.handle, threading.Thread.start) != original  # the first is still running: the hook stays
    finally:
        release.set()
        worker.join(10)
    assert (logging.Logger.handle, threading.Thread.start) == original


def test_an_independent_real_sdk_refresh_thread_is_untouched_during_our_paused_operation(sdk_logs):
    """The real google.auth RefreshThread started by someone else keeps its record and structured extra while ours is paused."""
    from google.auth._refresh_worker import RefreshThread  # pyright: ignore[reportMissingImports]

    entered, release = threading.Event(), threading.Event()

    class Failing(SourceCredentials):
        def refresh(self, request):
            logging.getLogger("google.auth._refresh_worker").warning("independent %s", "refresh", extra={"payload": "INDEPENDENT"})
            raise RuntimeError("INDEPENDENT-FAILURE")

    def default(scopes=None, **kw):
        entered.set()
        assert release.wait(10)
        return SourceCredentials(), "p"

    hook = AdcCredentials(default, lambda: None)
    ours = threading.Thread(target=lambda: hook())
    ours.start()
    try:
        assert entered.wait(10)
        independent = RefreshThread(cred=Failing(), request=object())  # started outside our context, while our operation is active
        independent.start()
        independent.join(10)
        kept = [r.getMessage() for r in sdk_logs.records if r.name == "google.auth._refresh_worker"]
        assert "independent refresh" in kept and any("Background refresh failed due to: INDEPENDENT-FAILURE" in m for m in kept), kept
        assert next(r for r in sdk_logs.records if r.msg == "independent %s").payload == "INDEPENDENT"  # type: ignore[attr-defined]
    finally:
        release.set()
        ours.join(10)


def test_background_work_started_by_our_operation_is_owned_and_restored(sdk_logs):
    """Reachable owned path: a thread our own refresh starts logs a bearer marker; it is dropped, and the hooks are restored after it ends."""
    original = (logging.Logger.handle, threading.Thread.start)
    inner_done = threading.Event()
    gate = threading.Event()

    def background():
        assert gate.wait(10)
        logging.getLogger("google.auth._refresh_worker").error(f"Background refresh failed due to: {RuntimeError('Bearer OWNED-BACKGROUND-MARKER')}")
        inner_done.set()

    def refresh(request):
        threading.Thread(target=background).start()  # started inside our operation: owned until it ends

    credentials = SourceCredentials()
    credentials.refresh = refresh  # type: ignore[method-assign]
    hook = AdcCredentials(lambda scopes=None, **kw: (credentials, "p"), lambda: None)
    hook()  # the operation itself ends first; the owned thread is still blocked on the gate
    assert (logging.Logger.handle, threading.Thread.start) != original  # still held by the background thread
    gate.set()
    assert inner_done.wait(10)
    for _ in range(100):
        if (logging.Logger.handle, threading.Thread.start) == original:
            break
        threading.Event().wait(0.05)
    assert (logging.Logger.handle, threading.Thread.start) == original and "OWNED-BACKGROUND-MARKER" not in sdk_logs.everything()
