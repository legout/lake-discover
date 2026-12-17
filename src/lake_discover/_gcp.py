"""The optional Google bridge for ``gs://`` roots (C1): ``--auth gcp-adc`` only.

Imported when a gs:// root is planned. google-auth's application default credentials supply a read-only bearer
token and nothing else: every byte moves through obstore. Nothing here logs or returns SDK text; a failure is
reported by its exception class.
"""

from __future__ import annotations

import contextvars
import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from obstore.store import GCSCredential

EXTRA = 'Google Cloud Storage access needs the optional extra: uv sync --extra gcs (or pip install "lake-discover[gcs]")'
SCOPES = ("https://www.googleapis.com/auth/devstorage.read_only",)


_ours: contextvars.ContextVar[bool] = contextvars.ContextVar("lake_discover_gcp_operation", default=False)
_holds = 0
_lock = threading.Lock()
_originals: dict[str, Any] = {}


def _hold() -> None:
    """One more owner of the hooks: an operation, or a background thread our operation started."""
    global _holds
    with _lock:
        _holds += 1
        if _holds == 1:
            _originals["handle"], _originals["start"] = logging.Logger.handle, threading.Thread.start
            handle, start = _originals["handle"], _originals["start"]

            def quiet_handle(self: logging.Logger, record: logging.LogRecord) -> None:
                # Scoped suppression, not string masking: google-auth logs structured extras (request headers with a source
                # bearer, JWT assertions in bodies) and preformatted exception text; nothing of it can be told apart reliably,
                # so an owned google.* record is dropped. Records of any other context or logger pass as made.
                if _ours.get() and (record.name == "google" or record.name.startswith("google.")):
                    return
                handle(self, record)

            def owned_start(self: threading.Thread) -> None:
                if not _ours.get():  # not started by our operation: untouched, including the SDK's own refresh threads
                    return start(self)
                _hold()  # background work our operation started stays owned until it ends
                run = self.run

                def owned_run() -> None:
                    token = _ours.set(True)
                    try:
                        run()
                    finally:
                        _ours.reset(token)
                        _release()

                self.run = owned_run  # type: ignore[method-assign]
                try:
                    start(self)
                except BaseException:
                    _release()
                    raise

            logging.Logger.handle = quiet_handle  # type: ignore[method-assign]
            threading.Thread.start = owned_start  # type: ignore[method-assign]


def _release() -> None:
    global _holds
    with _lock:
        _holds -= 1
        if _holds == 0:
            logging.Logger.handle = _originals["handle"]  # type: ignore[method-assign]
            threading.Thread.start = _originals["start"]  # type: ignore[method-assign]


@contextmanager
def _safe_sdk_logs() -> Iterator[None]:
    """Drop ``google.*`` records made by our own credential operation (discovery, refresh, and background threads that
    operation starts) and nothing else; hooks are installed while any owner is alive and restored with the last one, also
    on exceptions. Concurrent records of other threads, tasks or clients, including the SDK's own unrelated refresh
    threads, are never touched."""
    _hold()
    token = _ours.set(True)
    try:
        yield
    finally:
        _ours.reset(token)
        _release()


class AdcCredentials:
    """obstore's credential hook in front of google-auth's application default credentials.

    The credentials are found on first use and refreshed when obstore asks again after expiry. A failure ends that
    access with an error and never continues anonymously or with another credential.
    """

    def __init__(self, default: Any, request: Any):
        self.default, self.request, self.credentials, self.error = default, request, None, None
        self._lock = threading.Lock()

    def __call__(self) -> GCSCredential:
        self.error = None
        try:
            with self._lock, _safe_sdk_logs():
                if self.credentials is None:
                    self.credentials, _ = self.default(scopes=list(SCOPES))
                self.credentials.refresh(self.request())
                expiry = self.credentials.expiry
                return {"token": self.credentials.token, "expires_at": expiry.replace(tzinfo=UTC) if expiry is not None and expiry.tzinfo is None else expiry}
        except Exception as e:  # SDK text may name files, projects or tokens: the class name only
            self.error = type(e).__name__
            raise


def resolve(auth: str | None) -> AdcCredentials:
    if auth != "gcp-adc":
        raise ValueError("--auth must be gcp-adc for a gs:// root")
    try:
        import google.auth  # pyright: ignore[reportMissingImports]  # optional extra
        from google.auth.transport.requests import Request  # pyright: ignore[reportMissingImports]
    except ImportError:
        raise ImportError(EXTRA) from None
    return AdcCredentials(google.auth.default, Request)
