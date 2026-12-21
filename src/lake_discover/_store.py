"""Roots, stores and the shared storage budget (spec P2, P3; error classes S4).

Only ``list_with_delimiter_async`` and ``get_range_async`` are used, each through
:class:`Budget`. No object body beyond requested ranges, no HEAD, no writes.
"""

from __future__ import annotations

import asyncio
import ipaddress
import math
import os
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from obstore.exceptions import (
    BaseError,
    NotFoundError,
    PermissionDeniedError,
    UnauthenticatedError,
)

if TYPE_CHECKING:
    from obstore.store import S3Credential

from lake_discover import (  # stdlib only: the SDKs themselves are imported on demand
    _aws,
    _azure,
    _gcp,
)

REF_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")  # public connection reference, never a secret
NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")  # Ossie identifiers: model, dataset, column
PLAIN_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.=@+-]{0,127}$")  # a plain listing or log name; anything else is withheld from reasons
BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
HTTP_STATUS = re.compile(r"status(?: code)?: (\d{3})")  # obstore puts S3 status codes only in the error text
CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]")
ENCODED_SEPARATOR = re.compile(r"%(?:2f|5c)", re.I)  # never decoded here, so it cannot name a path
# a signed query in a name (presigned URLs, SAS tokens): never shown or persisted, the prefix is incomplete instead
SIGNED_NAME = re.compile(
    r"^(?:X-Amz-|X-Goog-|AWSAccessKeyId=|GoogleAccessId=)"  # a signed-URL parameter as the whole name
    r"|[?&](?:X-Amz-[A-Za-z-]+|X-Goog-[A-Za-z-]+|AWSAccessKeyId|GoogleAccessId|Signature|sig|Expires|Token|Credential"
    r"|Key-Pair-Id|Policy|sv|se|sp|sr|st|sks|ske|spr)=",  # or one inside a query string
    re.I,
)


def unbindable_name(name: object) -> str | None:
    """Why a column name cannot enter a finding (spec 0005 N1), or None: any text of at most 1024 characters
    without control characters and without a signature is kept as written."""
    if not isinstance(name, str) or not name:
        return "is not non-empty text"
    if len(name) > 1024 or CONTROL.search(name):
        return "has more than 1024 characters or carries control characters"
    if SIGNED_NAME.search(name):
        return "carries a signature and is withheld"
    return None


CREDENTIAL_ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
REGION = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")  # a region name such as eu-west-1: never a URL, a path or a secret
# object_store reads these from the environment; AWS_ENDPOINT_URL_S3 even beats an explicit endpoint.
ENDPOINT_ENV = ("AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_S3_EXPRESS")
ENDPOINT_ENV_ALWAYS = ("AWS_ENDPOINT_URL_S3",)
ACCOUNT = re.compile(r"^[a-z0-9]{3,24}$")  # Azure storage account name: public, never a secret
GUID = re.compile(r"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$")  # Fabric workspace and item ids as typed (any ASCII hex case), never display names
CANONICAL_GUID = re.compile(GUID.pattern.replace("A-Fa-f", "a-f"))  # the stored and documented form
GCS_BUCKET = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")  # Google bucket name: 3-63, lowercase letters, digits, dots, dashes, underscores
# object_store reads these for Google: each could redirect the endpoint or replace the chosen credential. The ones
# google-auth itself documents for ADC (GOOGLE_APPLICATION_CREDENTIALS) are the credential's own business and stay allowed.
GOOGLE_ENV = (
    "GOOGLE_BASE_URL", "GOOGLE_BEARER_TOKEN", "GOOGLE_SKIP_SIGNATURE", "GOOGLE_SERVICE_ACCOUNT", "GOOGLE_SERVICE_ACCOUNT_PATH",
    "GOOGLE_SERVICE_ACCOUNT_KEY", "GOOGLE_BUCKET", "GOOGLE_BUCKET_NAME",
)
CONTAINER = re.compile(r"^[a-z0-9](?:[a-z0-9]|-(?=[a-z0-9])){2,62}$")  # Azure container name: 3-63, no double or edge hyphens
# object_store reads these for Azure: any of them could redirect the endpoint, replace the chosen credential
# or switch to anonymous access (AZURE_SKIP_SIGNATURE), so a run that sees one is refused before any request.
AZURE_ENV = (
    "AZURE_STORAGE_ENDPOINT", "AZURE_ENDPOINT", "AZURE_STORAGE_USE_EMULATOR", "AZURE_SKIP_SIGNATURE",
    "AZURE_STORAGE_ACCESS_KEY", "AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_MASTER_KEY", "AZURE_STORAGE_SAS_KEY",
    "AZURE_STORAGE_SAS_TOKEN", "AZURE_STORAGE_TOKEN", "AZURE_FABRIC_SESSION_TOKEN", "AZURE_FABRIC_CLUSTER_IDENTIFIER",
    "AZURE_FABRIC_TOKEN_SERVICE_URL", "AZURE_FABRIC_WORKLOAD_HOST", "AZURE_USE_AZURE_CLI",
)
FLAGGED = ("incomplete", "denied", "not-found", "error")
LIMITS = ("max_calls", "max_depth", "deadline_s", "call_timeout_s", "concurrency")
DEFAULT_MAX_METADATA_BYTES = 64 * 1024 * 1024  # the cumulative metadata budget of one inspection or catalog search


class BudgetExhausted(Exception):
    """The call or time budget is used up before the operation starts."""


class OperationFailed(Exception):
    """A storage operation failed; ``status`` is the S4 status and ``message`` a safe error class."""

    def __init__(self, status: str, http_status: int | None, message: str):
        super().__init__(message)
        self.status, self.http_status, self.message = status, http_status, message


class StaticCredentials:
    """obstore's credential hook for fixed keys: exactly this triple, nothing from the environment."""

    def __init__(self, triple: tuple[str, str, str | None] | None):
        self.triple = triple or ("", "", None)

    def __call__(self) -> S3Credential:
        key, secret, token = self.triple
        return {"access_key_id": key, "secret_access_key": secret, "token": token, "expires_at": None}


def safe_segment(name: str) -> bool:
    """A name obstore can address and YAML/JSON can show: no separators, encoded separators, dots-only parts,
    control characters or signed query parameters."""
    return (
        bool(name)
        and name not in (".", "..")
        and "/" not in name
        and not CONTROL.search(name)
        and not ENCODED_SEPARATOR.search(name)
        and not SIGNED_NAME.search(name)
    )


def safe_path(path: str, *, directory: bool) -> bool:
    """A relative path below the root without ambiguous or absolute segments."""
    if path == "." and directory:
        return True
    if path.endswith("/"):
        if not directory:
            return False
        path = path[:-1]
    elif directory:
        return False
    return bool(path) and all(safe_segment(s) for s in path.split("/"))


def validate_budget(**limits: Any) -> None:
    """Check the shared limits before any I/O; raises ValueError."""
    for key in ("max_calls", "max_depth", "concurrency"):
        if type(limits[key]) is not int or limits[key] < (0 if key == "max_depth" else 1):
            raise ValueError(f"{key} must be an integer {'>= 0' if key == 'max_depth' else '>= 1'}")
    for key in ("deadline_s", "call_timeout_s"):
        value = limits[key]
        if type(value) not in (int, float) or not value > 0 or value != value or value in (float("inf"),):
            raise ValueError(f"{key} must be a finite number > 0")
    if "max_footer_bytes" in limits and (
        type(limits["max_footer_bytes"]) is not int or limits["max_footer_bytes"] < 1
    ):
        raise ValueError("max_footer_bytes must be an integer >= 1")


def _is_loopback(host: str) -> bool:
    try:
        return host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def parse_endpoint(url: str, allow_http: bool) -> str:
    """S3 endpoint as a pure origin: HTTPS, or HTTP for loopback with explicit allow_http."""
    try:
        parts = urlsplit(url)
        host, port = parts.hostname, parts.port  # urllib echoes an invalid port or IPv6 literal: never pass that on
    except ValueError:
        raise ValueError("endpoint must be an http(s) origin") from None
    if parts.scheme not in ("http", "https") or not host:
        raise ValueError("endpoint must be an http(s) origin")
    if parts.username or parts.password or parts.query or parts.fragment or parts.path not in ("", "/"):
        raise ValueError("endpoint must be a bare origin without user info, path, query or fragment")
    host = host.lower()
    if parts.scheme == "http" and not (allow_http and _is_loopback(host)):
        raise ValueError("plain http endpoints are only allowed for loopback with --allow-http")
    netloc = f"[{host}]" if ":" in host else host
    return f"{parts.scheme}://{netloc}" + (f":{port}" if port else "")


@dataclass
class RootSpec:
    """A validated root: what the caller asked for, before anything is opened."""

    store: str  # file | s3 | az | onelake | gs
    root: str  # canonical root string for artifacts
    prefix: str | None  # store prefix with trailing slash, None for a bucket root
    local: Path | None
    connection: dict[str, Any]
    bucket: str = ""  # S3 or Google bucket, Azure container or OneLake workspace id
    credentials: Any = field(default=None, repr=False)  # S3 only: the store's credential hook, never serialized or shown
    region: str | None = None  # S3 only, never serialized
    account: str = ""  # Azure only: public, part of the canonical root

    def open(self) -> Any:
        if self.store == "s3":
            from obstore.store import S3Store

            endpoint = self.connection["endpoint"]
            kwargs: dict[str, Any] = {"endpoint_url": endpoint} if endpoint else {}
            if endpoint and endpoint.startswith("http://"):
                kwargs["allow_http"] = True  # only reachable after our own loopback + --allow-http gate
            if self.region:
                kwargs["region"] = self.region
            # static keys as keyword arguments are merged with AWS_SESSION_TOKEN from the environment by the
            # store; the credential hook is the only seam that hands over exactly the approved credentials
            return S3Store(self.bucket, prefix=self.prefix, credential_provider=self.credentials, **kwargs)
        if self.store == "az":
            from obstore.store import AzureStore

            # no endpoint, no allow_http: the bearer token goes only to https://ACCOUNT.blob.core.windows.net
            return AzureStore(self.bucket, prefix=self.prefix, account_name=self.account, credential_provider=self.credentials)
        if self.store == "onelake":
            from obstore.store import AzureStore

            # the workspace is the container, ``ITEM/Files/PREFIX`` the store prefix; the Fabric origin is pinned by the
            # library (https://onelake.blob.fabric.microsoft.com), with no endpoint option and no allow_http
            config: Any = {"account_name": "onelake", "use_fabric_endpoint": True}
            return AzureStore(self.bucket, prefix=self.prefix, config=config, credential_provider=self.credentials)
        if self.store == "gs":
            from obstore.store import GCSStore

            # no base_url: the bearer token goes only to the library's Google origin (https://storage.googleapis.com)
            return GCSStore(self.bucket, prefix=self.prefix, credential_provider=self.credentials)
        from obstore.store import LocalStore

        return LocalStore(prefix=str(self.local))


def _split_root(root: str) -> tuple[str, str]:
    """(scheme, rest): ``file`` roots are reduced to a bare path; other schemes and URL decorations are rejected."""
    scheme, sep, rest = root.partition("://")
    if scheme in ("s3", "s3a", "az", "onelake", "gs") and sep:
        return scheme, rest
    if scheme == "file" and sep:
        try:
            parts = urlsplit(root)
            netloc, query, fragment, path = parts.netloc, parts.query, parts.fragment, parts.path
        except ValueError:
            raise ValueError("file:// roots must be local paths") from None
        if netloc not in ("", "localhost") or query or fragment:
            raise ValueError("file:// roots must be local paths without user info, query or fragment")
        return "file", path
    if sep:
        raise ValueError("root must be a local directory, file:///… , s3://bucket[/prefix], az://container[/prefix], onelake://workspace-id/item-id/Files[/prefix] or gs://bucket[/prefix]")
    return "file", root


def _s3_root(rest: str) -> tuple[str, str, str | None]:
    if "?" in rest or "#" in rest or "@" in rest:
        raise ValueError("S3 roots must not contain user info, query or fragment")
    bucket, _, prefix = rest.partition("/")
    if not BUCKET.fullmatch(bucket):
        raise ValueError("S3 root must be s3://bucket[/prefix] with a valid bucket name")
    prefix = prefix.rstrip("/")
    if prefix and not all(safe_segment(s) for s in prefix.split("/")):
        raise ValueError("S3 prefix must be relative path segments without dots-only parts, encoded separators or signed query names")
    return "s3", f"s3://{bucket}/" + (prefix + "/" if prefix else ""), prefix + "/" if prefix else None


def _az_prefix(prefix: str) -> str:
    prefix = prefix.rstrip("/")
    if prefix and not all(safe_segment(s) for s in prefix.split("/")):
        raise ValueError("Azure prefix must be relative path segments without dots-only parts, encoded separators or signed query names")
    return prefix + "/" if prefix else ""


def _az_root(rest: str, account: str) -> tuple[str, str, str | None]:
    """Runtime form ``az://container[/prefix]`` with its account: (store, canonical ``az://account/container/prefix/``, prefix)."""
    if "?" in rest or "#" in rest or "@" in rest:
        raise ValueError("Azure roots must not contain user info, query or fragment")
    if type(account) is not str or not ACCOUNT.fullmatch(account):
        raise ValueError("--account must be an Azure storage account name: 3-24 lowercase letters and digits")
    container, _, prefix = rest.partition("/")
    if not CONTAINER.fullmatch(container):
        raise ValueError("Azure root must be az://container[/prefix] with a valid container name")
    prefix = _az_prefix(prefix)
    return "az", f"az://{account}/{container}/{prefix}", prefix or None


def _gs_root(rest: str) -> tuple[str, str, str | None]:
    """``gs://bucket[/prefix]`` (runtime and document form alike) -> (store, canonical ``gs://bucket/prefix/``, store prefix)."""
    if "?" in rest or "#" in rest or "@" in rest:
        raise ValueError("Google roots must not contain user info, query or fragment")
    bucket, _, prefix = rest.partition("/")
    if not GCS_BUCKET.fullmatch(bucket) or ".." in bucket:
        raise ValueError("Google root must be gs://bucket[/prefix] with a valid bucket name")
    prefix = _az_prefix(prefix)
    return "gs", f"gs://{bucket}/{prefix}", prefix or None


def _onelake_root(rest: str, *, canonical: bool = False) -> tuple[str, str, str | None]:
    """``onelake://workspace-id/item-id/Files[/prefix]`` (ids, never display names) -> (store, canonical root, store prefix ``item/Files/prefix/``).

    At run time both ids may be given in any ASCII hex case and are stored lowercase; ``Files`` and the prefix keep their
    case. Saved documents (``canonical=True``) must already hold the lowercase form.
    """
    if "?" in rest or "#" in rest or "@" in rest:
        raise ValueError("OneLake roots must not contain user info, query or fragment")
    workspace, _, tail = rest.partition("/")
    item, _, tail = tail.partition("/")
    area, _, prefix = tail.partition("/")
    if not (CANONICAL_GUID if canonical else GUID).fullmatch(workspace) or not (CANONICAL_GUID if canonical else GUID).fullmatch(item):
        raise ValueError("OneLake root must be onelake://workspace-id/item-id/Files[/prefix] with workspace and item GUIDs, not display names")
    workspace, item = workspace.lower(), item.lower()
    if area != "Files":
        raise ValueError("OneLake root must name the Files area: onelake://workspace-id/item-id/Files[/prefix]")
    prefix = _az_prefix(prefix)
    return "onelake", f"onelake://{workspace}/{item}/Files/{prefix}", f"{item}/Files/{prefix}"


def _az_document_root(rest: str) -> tuple[str, str, str | None]:
    """Canonical document form ``az://account/container/prefix/``."""
    account, _, tail = rest.partition("/")
    if not ACCOUNT.fullmatch(account) or not tail:
        raise ValueError("Azure root must be az://account/container[/prefix]")
    return _az_root(tail, account)


def parse_root(root: str) -> tuple[str, str, str | None]:
    """Lexical, strict and without filesystem access, for saved documents: (store, canonical label, S3 prefix).

    A local root must be an absolute, lexically canonical path: ``..``, trailing slashes, encoded
    separators and control characters are rejected on the raw text. Whether a path contains symbolic
    links is a runtime question answered by ``plan_root``.
    """
    scheme, rest = _split_root(root)
    if scheme == "az":
        return _az_document_root(rest)
    if scheme == "onelake":
        return _onelake_root(rest, canonical=True)
    if scheme == "gs":
        return _gs_root(rest)
    if scheme != "file":
        return _s3_root(rest)
    if rest == "/":
        return "file", "/", None
    if not os.path.isabs(rest) or not all(safe_segment(s) for s in rest[1:].split("/")) or os.path.normpath(rest) != rest:
        raise ValueError("a local root must be an absolute, canonical path without dots-only parts, encoded separators or signed query names")
    return "file", rest, None


def _local_root(absolute: str, *, what: str = "root") -> Path:
    """The runtime local root (or, with ``what="catalog"``, a local catalog file): every component of the
    path as given is checked for symbolic links left to right, before any normalization, so ``link/../sales``
    cannot hide a link; redundant and trailing separators are accepted. The stored path is the lexically
    canonical one."""
    thing = "directory" if what == "root" else "file"
    prefix = "/"
    for part in absolute.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            prefix = prefix.rsplit("/", 1)[0] or "/"  # every component before was proven not to be a link
            continue
        if not safe_segment(part):  # encoded separators and control characters, on the raw text
            raise ValueError(f"a local {what} must not contain encoded separators, control characters or signed query names")
        prefix = os.path.join(prefix, part)
        if os.path.islink(prefix):
            raise ValueError(f"a local {what} must not contain symbolic links; pass the real {thing} instead")
    local = Path(os.path.normpath(absolute))
    if local.resolve() != local:
        raise ValueError(f"a local {what} must not contain symbolic links; pass the real {thing} instead")
    return local


def _static(access_key_id: str | None, secret_access_key: str | None, session_token: str | None) -> tuple[str, str, str | None]:
    """v1 default or direct mode (A1): the direct triple when any of it is given, otherwise exactly the two
    static environment keys with an optional token. AWS_PROFILE activates nothing here."""
    values = {"access_key_id": access_key_id, "secret_access_key": secret_access_key, "session_token": session_token}
    if any(value is not None for value in values.values()):
        for name in ("access_key_id", "secret_access_key"):
            if type(values[name]) is not str or not values[name]:
                raise ValueError(
                    f"direct credentials need a non-empty {name}: --access-key-id with exactly one of "
                    "--secret-access-key, --secret-access-key-stdin"
                )
        if session_token is not None and (type(session_token) is not str or not session_token):
            raise ValueError("--session-token must be a non-empty string")
        return access_key_id, secret_access_key, session_token  # type: ignore[return-value]  # checked above
    key, secret, token = (os.environ.get(var) or None for var in CREDENTIAL_ENV)
    if key is None or secret is None:
        missing = CREDENTIAL_ENV[0] if key is None else CREDENTIAL_ENV[1]
        raise ValueError(
            f"an S3 root needs {missing} in the environment; lake-discover has no other credential source"
        )
    return key, secret, token


def s3_access(
    *,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None,
    region: str | None,
    profile: str | None,
    auth: str | None,
) -> tuple[Any, str | None, str | None]:
    """The credential hook of the one chosen mode with the endpoint and region it contributes (A1, A2, A4).

    Exactly one of: the direct triple, ``--profile NAME``, ``--auth aws-chain``; without any of them the
    unchanged v1 default (the two static environment keys). Mixed or incomplete options are an error
    before any store exists; the profile modes need the optional extra ``aws`` and raise ImportError.
    ``--endpoint-url`` beats the profile's endpoint (S3 service before global) and ``--region`` beats
    the profile's region; the rest is left to the store (AWS_REGION, then the SDK default).
    """
    for flag, value in (("--endpoint-url", endpoint_url), ("--region", region)):
        if value == "":
            raise ValueError(f"{flag} must not be empty: omit it to use the profile's value")  # never a silent fallback
    modes = [
        name
        for name, given in (
            ("direct credentials", (access_key_id, secret_access_key, session_token)),
            ("--profile", (profile,)),
            ("--auth", (auth,)),
        )
        if any(value is not None for value in given)
    ]
    if len(modes) > 1:
        raise ValueError(f"choose exactly one credential mode, not {' and '.join(modes)}")
    if modes != ["--profile"] and modes != ["--auth"]:  # no mode (v1 default) or the direct triple
        return StaticCredentials(_static(access_key_id, secret_access_key, session_token)), endpoint_url, region
    for name, value in (("--profile", profile), ("--auth", auth)):
        if value is not None and (type(value) is not str or not value):
            raise ValueError(f"{name} needs a non-empty name")
    if auth is not None and auth != "aws-chain":
        raise ValueError("--auth must be aws-chain")
    hook, profile_endpoint, profile_region = _aws.resolve(profile, auth)  # the SDK itself is imported there, on demand
    return hook, endpoint_url or profile_endpoint, region or profile_region


def region_name(region: str | None) -> str | None:
    if region is not None and (type(region) is not str or not REGION.fullmatch(region)):
        raise ValueError("--region must be a region name such as eu-west-1")
    return region


def plan_root(
    root: str,
    *,
    endpoint_url: str | None,
    allow_http: bool,
    connection_ref: str | None,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
) -> RootSpec:
    """Validate one root and its connection parameters at run time; nothing is opened (P2).

    A relative local root is taken against the working directory and may end with a slash; a
    symbolic link anywhere on the way, also one followed by ``..``, is rejected. Credential, profile
    and region options are only allowed for S3 roots; ``account`` and ``auth="azure-default"`` only for
    ``az://`` roots, which take no other credential and never fall back to S3 or the environment.
    """
    if connection_ref is not None and not REF_NAME.fullmatch(connection_ref):
        raise ValueError("connection reference must match [A-Za-z_][A-Za-z0-9_-]*; it is only recorded, never resolved")
    scheme, rest = _split_root(root)
    local: Path | None = None
    if scheme == "file":
        prefix, store = None, "file"
        local = _local_root(rest if os.path.isabs(rest) else os.path.join(os.getcwd(), rest))
        label = str(local)
    elif scheme == "gs":
        store, label, prefix = _gs_root(rest)
    elif scheme == "onelake":
        store, label, prefix = _onelake_root(rest)
    elif scheme == "az":
        if account is None:
            raise ValueError("an az:// root needs --account NAME")
        store, label, prefix = _az_root(rest, account)
    else:
        store, label, prefix = _s3_root(rest)
    if account is not None and store != "az":
        raise ValueError("--account is only allowed for az:// roots")
    if store in ("az", "onelake"):
        scheme_name, origin = ("az://", "https://ACCOUNT.blob.core.windows.net") if store == "az" else ("onelake://", "https://onelake.blob.fabric.microsoft.com")
        if auth != "azure-default":
            raise ValueError(f"an {scheme_name} root needs --auth azure-default")
        if any(value is not None for value in (access_key_id, secret_access_key, session_token, profile, region)):
            raise ValueError(f"an {scheme_name} root takes only {'--account and ' if store == 'az' else ''}--auth azure-default")
        if endpoint_url is not None or allow_http:  # the bearer token is bound to the provider's own Blob origin
            raise ValueError(f"an {scheme_name} root has no endpoint override: the token goes only to {origin}")
        if present := [v for v in AZURE_ENV if v in os.environ]:
            raise ValueError(f"environment variable {present[0]} would change the Azure endpoint or credential; unset it")
        creds = _azure.resolve(auth)  # the SDK is imported there: a missing extra raises ImportError before any request
        endpoint = None
        bucket, region = label.split("/", 4)[3 if store == "az" else 2], None
    elif store == "gs":
        if auth != "gcp-adc":
            raise ValueError("a gs:// root needs --auth gcp-adc")
        if any(value is not None for value in (access_key_id, secret_access_key, session_token, profile, region)):
            raise ValueError("a gs:// root takes only --auth gcp-adc")
        if endpoint_url is not None or allow_http:  # the bearer token is bound to the Google origin
            raise ValueError("a gs:// root has no endpoint override: the token goes only to https://storage.googleapis.com")
        if present := [v for v in GOOGLE_ENV if v in os.environ]:
            raise ValueError(f"environment variable {present[0]} would change the Google endpoint or credential; unset it")
        creds = _gcp.resolve(auth)  # the SDK is imported there: a missing extra raises ImportError before any request
        endpoint = None
        bucket, region = label.split("/", 3)[2], None
    elif store == "s3":
        hook, endpoint_url, region = s3_access(
            endpoint_url=endpoint_url, access_key_id=access_key_id, secret_access_key=secret_access_key,
            session_token=session_token, region=region, profile=profile, auth=auth,
        )
        endpoint = parse_endpoint(endpoint_url, allow_http) if endpoint_url is not None else None
        unset = list(ENDPOINT_ENV_ALWAYS) + (list(ENDPOINT_ENV) if endpoint is None else [])
        if set := [v for v in unset if v in os.environ]:
            raise ValueError(
                f"environment variable {set[0]} would override the S3 endpoint; "
                "unset it and pass --endpoint-url instead"
            )
        bucket = label.split("/", 3)[2]
        creds, region = hook, region_name(region)
    else:
        if endpoint_url is not None:
            raise ValueError("--endpoint-url is only allowed for S3 roots")
        if region is not None:
            raise ValueError("--region is only allowed for S3 roots")
        if any(value is not None for value in (access_key_id, secret_access_key, session_token)):
            raise ValueError("credential options are only allowed for S3 roots")
        if profile is not None or auth is not None:
            raise ValueError("--profile and --auth are only allowed for S3 roots")
        bucket, endpoint, creds, region = "", None, None, None
    return RootSpec(store, label, prefix, local, {"store": store, "ref": connection_ref, "endpoint": endpoint}, bucket, creds, region, account or "")


class Budget:
    """Counts started storage operations and bounds each one by the per-call timeout and the deadline (P3)."""

    def __init__(self, max_calls: int, deadline_s: float, call_timeout_s: float):
        self.max_calls, self.deadline_s, self.call_timeout_s = max_calls, deadline_s, call_timeout_s
        self.calls, self.range_bytes, self.t0 = 0, 0, time.monotonic()
        self.stop: str | None = None

    @property
    def elapsed_s(self) -> float:
        return round(time.monotonic() - self.t0, 3)

    def used(self) -> dict[str, Any]:
        return {"calls": self.calls, "elapsed_s": self.elapsed_s}

    async def run(self, op: Callable[..., Awaitable[Any]], *args: Any, charge: int = 0) -> Any:
        """One admitted storage operation; ``charge`` (requested range length) counts only once admitted."""
        if self.calls >= self.max_calls:
            raise BudgetExhausted(f"call budget {self.max_calls} exhausted")
        remaining = self.deadline_s - (time.monotonic() - self.t0)
        if remaining <= 0:
            raise BudgetExhausted(f"deadline {self.deadline_s:g}s exhausted")
        self.calls += 1
        self.range_bytes += charge
        limit = min(self.call_timeout_s, remaining)
        try:
            async with asyncio.timeout(limit):  # the body is read inside: the timeout covers it
                return await op(*args)
        except PermissionDeniedError as e:
            raise OperationFailed("denied", None, "access denied") from e
        except TimeoutError as e:
            raise OperationFailed("error", None, f"timed out after {limit:g}s") from e
        except NotFoundError as e:
            raise OperationFailed("not-found", None, "not found") from e
        except FileNotFoundError as e:  # obstore's local store raises the built-in one for a vanished object
            raise OperationFailed("not-found", None, "not found") from e
        except PermissionError as e:
            raise OperationFailed("denied", None, "access denied") from e
        except UnauthenticatedError as e:  # the credential hook failed or the server rejected the keys: nothing was sent
            why = getattr(getattr(args[0], "credential_provider", None), "error", None)  # a class name, never the SDK text
            raise OperationFailed("error", None, f"credentials could not be resolved ({why})" if why else "credentials were rejected") from e
        except BaseError as e:
            m = HTTP_STATUS.search(str(e))
            code = int(m.group(1)) if m else None
            status = {403: "denied", 404: "not-found"}.get(code or 0, "error")
            what = {"denied": "access denied", "not-found": "not found"}.get(status, "storage error")
            raise OperationFailed(status, code, what + (f" (HTTP {code})" if code else "")) from e
        except OSError as e:  # other local I/O failures: a directory, a vanished parent
            raise OperationFailed("error", None, f"storage error ({type(e).__name__})") from e


async def lsd(store: Any, prefix: str) -> tuple[list[dict[str, Any]], list[str]]:
    """One delimiter listing: ([object entries with name/size/identity], 'dir/' names) relative to prefix."""
    res = await store.list_with_delimiter_async(prefix)
    objs = [
        {
            "name": o["path"][len(prefix) :],
            "size": o["size"],
            "e_tag": o.get("e_tag"),
            "last_modified": o.get("last_modified"),
            "version": o.get("version"),
        }
        for o in res["objects"]
    ]
    dirs = [d[len(prefix) :].rstrip("/") + "/" for d in res["common_prefixes"]]
    return objs, dirs


def decimal_capacity(physical: str) -> int | None:
    """Largest DECIMAL precision a physical type can carry: 10**p must fit the signed width.

    INT32 and INT64 hold 9 and 18 digits, FIXED_LEN_BYTE_ARRAY(n) as many as 8n-1 bits allow
    (6 bytes: 14, 16 bytes: 38, 32 bytes: 76), BYTE_ARRAY is variable and has no cap.
    """
    base, _, arg = physical.partition("(")
    bits = {"INT32": 32, "INT64": 64}.get(base)
    if base == "FIXED_LEN_BYTE_ARRAY" and arg.rstrip(")").isdigit() and 1 <= int(arg.rstrip(")")) <= 2**16:
        bits = 8 * int(arg.rstrip(")"))
    if base == "BYTE_ARRAY":
        return None
    return math.floor((bits - 1) * math.log10(2)) if bits else 0


async def ranged(store: Any, path: str, start: int, end: int) -> tuple[bytes, dict[str, Any], tuple[int, int]]:
    """A ranged GET with its response identity: (body, object meta as answered, byte range as answered)."""
    result = await store.get_async(path, options={"range": (start, end)})
    return bytes(await result.bytes_async()), dict(result.meta), tuple(result.range)


async def pooled(concurrency: int, items: list[Any], work: Callable[[Any], Awaitable[Any]]) -> list[Any]:
    """``work`` over path-ordered ``items`` with at most ``concurrency`` tasks alive at once (P3).

    Workers pull the next item only when free, so admission follows path order and the number of
    scheduled tasks is bounded by ``concurrency``, never by the width of a listing. ``work``
    returns its own errors as values; only bugs escape (as a group, unwrapped by the caller).
    """
    todo = iter(enumerate(items))
    results: dict[int, Any] = {}

    async def worker() -> None:
        for index, item in todo:  # next() is atomic: no await between pulling an item and its admission
            results[index] = await work(item)

    async with asyncio.TaskGroup() as tg:
        for _ in range(min(concurrency, len(items))):
            tg.create_task(worker())
    return [results[i] for i in range(len(items))]


def representable(
    objs: list[dict[str, Any]], dirs: list[str], prefix: str, local: Path | None
) -> tuple[list[dict[str, Any]], list[str], int]:
    """Drop children that cannot be shown safely or, locally, are symlinks (never followed)."""
    before = len(objs) + len(dirs)
    seen: set[str] = set()

    def keep(name: str) -> bool:
        if not safe_segment(name) or name in seen:
            return False  # two keys must not merge into one relative path
        seen.add(name)
        return local is None or not (local / prefix / name).is_symlink()

    objs, dirs = [o for o in objs if keep(o["name"])], [d for d in dirs if keep(d[:-1])]
    return objs, dirs, before - len(objs) - len(dirs)
