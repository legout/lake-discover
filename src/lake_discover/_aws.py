"""The optional AWS SDK bridge for S3: one named profile or the SDK's default chain (spec A2, A4).

Imported only when ``--profile`` or ``--auth aws-chain`` is requested; the core never needs it.
The SDK is used for configuration and authentication only: every byte moves through obstore.
Nothing here logs or returns profile contents; a failure is reported by its exception class.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from obstore.store import S3Credential

EXTRA = 'AWS profiles and the default chain need the optional extra: uv sync --extra aws (or pip install "lake-discover[aws]")'
# The providers that read the named profile and its configured chain; everything else in the SDK's
# default chain (environment, old boto files, container, instance metadata) is dropped for a profile.
PROFILE_PROVIDERS = (
    "assume-role", "assume-role-with-web-identity", "sso", "shared-credentials-file", "login", "custom-process", "config-file",
)


class NoCredentials(Exception):
    """The chosen chain produced no credentials."""


class MfaRefused(Exception):
    """A role wants an MFA token: lake-discover never prompts."""


def _sdk() -> tuple[Any, Any, Any]:
    try:
        import botocore.credentials
        import botocore.exceptions
        import botocore.session
    except ImportError:
        raise ImportError(EXTRA) from None
    return botocore.credentials, botocore.exceptions, botocore.session


class SdkCredentials:
    """obstore's credential hook in front of the SDK.

    The chain runs once, on first use, inside the time limit of that storage call and is not counted
    as a storage call. Before every later access the SDK refreshes when it deems necessary. A failure
    ends that access with an error; nothing continues anonymously or with another provider.
    """

    def __init__(self, load: Callable[[], Any]):
        self.load, self.credentials, self.error = load, None, None
        self._lock = threading.Lock()

    def __call__(self) -> S3Credential:
        self.error = None
        try:
            with self._lock, _safe_sdk_logs():
                self.credentials = self.credentials or self.load()
                if self.credentials is None:
                    raise NoCredentials
                frozen = self.credentials.get_frozen_credentials()
        except Exception as e:  # SDK text may name files, roles or outputs: the class name only
            self.error = type(e).__name__
            raise
        # already passed: the store asks again before the next request and the SDK decides about a refresh
        return {
            "access_key_id": frozen.access_key, "secret_access_key": frozen.secret_key, "token": frozen.token,
            "expires_at": datetime.now(UTC) - timedelta(seconds=1),
        }


def resolve(profile: str | None, auth: str | None) -> tuple[SdkCredentials, str | None, str | None]:
    """(credential hook, S3 endpoint of the profile or None, region of the profile or None)."""
    botocore_credentials, botocore_exceptions, botocore_session = _sdk()
    session = botocore_session.Session() if auth is not None else botocore_session.Session(profile=profile)
    try:
        resolver = botocore_credentials.create_credential_resolver(session)  # reads the profile: nothing else is looked at
        full = session.full_config
        profiles: dict[str, Any] = full.get("profiles") or {}
        section: dict[str, Any] = profiles.get(session.profile or "default") or {}
        name = section.get("services")  # AWS standard: [services NAME], used by a profile's ``services = NAME``
        table: dict[str, Any] = full.get("services") or {}
        services: dict[str, Any] = (table.get(name) or {}) if isinstance(name, str) else {}
    except botocore_exceptions.ProfileNotFound:
        raise ValueError(
            "the AWS profile was not found in the AWS configuration files; "
            "lake-discover never falls back to another profile or the environment"
        ) from None
    except Exception as e:  # the SDK's text may quote the file: an unreadable setting is a configuration error
        raise ValueError(f"the AWS configuration could not be read or is invalid ({type(e).__name__})") from None
    if isinstance(name, str) and not isinstance(table.get(name), dict):  # fail closed: never a regional endpoint instead
        raise ValueError("the AWS profile names a services section that does not exist in the AWS configuration")
    for provider in resolver.providers:
        if provider.METHOD == "assume-role":
            provider._prompter = provider._mfa_prompter = _refuse  # no interactive MFA prompt, in either mode; the name varies by SDK version
            if auth is None:
                provider._credential_sourcer = None  # a named profile never takes the machine identity
    if auth is None:
        resolver.providers = [p for p in resolver.providers if p.METHOD in PROFILE_PROVIDERS]
    # AWS standard order: the profile's own s3.endpoint_url, then the one of its ``services = NAME`` section,
    # then any global endpoint_url; an explicit --endpoint-url was applied by the caller before this
    endpoint = (
        _nested(section, "s3").get("endpoint_url") or _nested(services, "s3").get("endpoint_url")
        or section.get("endpoint_url") or services.get("endpoint_url")
    )
    return SdkCredentials(resolver.load_credentials), endpoint, section.get("region")


def _nested(mapping: dict[str, Any], key: str) -> dict[str, Any]:
    value = mapping.get(key)
    return value if isinstance(value, dict) else {}


class _SafeSdkRecords(logging.Filter):
    """botocore's refresh warnings carry the raw exception, its traceback and process output: keep the class name only.

    The filter sits on the SDK's credential and parser loggers only during our credential operation.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        args, info = record.args or (), record.exc_info
        if not args and not info:
            return True  # a static message of the SDK: nothing of the environment in it
        error = info[1] if info else next((a for a in args if isinstance(a, BaseException)), None)
        template = str(record.msg).split("%", 1)[0].strip().rstrip(":,")
        record.msg = template + " (details withheld" + (f": {type(error).__name__}" if error is not None else "") + ")"
        record.args, record.exc_info, record.exc_text = (), None, None
        return True


# the credential chain, the response parser, and the signing / prepared-request records of an AssumeRole call
_SDK_LOGGERS = ("botocore.credentials", "botocore.parsers", "botocore.auth", "botocore.endpoint")
_active = 0
_active_lock = threading.Lock()
_FILTER = _SafeSdkRecords()


@contextmanager
def _safe_sdk_logs() -> Iterator[None]:
    """Sanitize botocore's records only while our own credential operation runs; the loggers are left as found."""
    global _active
    with _active_lock:
        _active += 1
        if _active == 1:
            for name in _SDK_LOGGERS:
                logging.getLogger(name).addFilter(_FILTER)
    try:
        yield
    finally:
        with _active_lock:
            _active -= 1
            if _active == 0:
                for name in _SDK_LOGGERS:
                    logging.getLogger(name).removeFilter(_FILTER)


def _refuse(prompt: str) -> str:
    raise MfaRefused
