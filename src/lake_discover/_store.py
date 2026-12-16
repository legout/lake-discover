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
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from obstore.exceptions import BaseError, NotFoundError, PermissionDeniedError

REF_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")  # public connection reference, never a secret
NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")  # Ossie identifiers: model, dataset, column
BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
HTTP_STATUS = re.compile(r"status(?: code)?: (\d{3})")  # obstore puts S3 status codes only in the error text
CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]")
ENCODED_SEPARATOR = re.compile(r"%(?:2f|5c)", re.I)  # never decoded here, so it cannot name a path
CREDENTIAL_ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
# object_store reads these from the environment; AWS_ENDPOINT_URL_S3 even beats an explicit endpoint.
ENDPOINT_ENV = ("AWS_ENDPOINT", "AWS_ENDPOINT_URL", "AWS_S3_EXPRESS")
ENDPOINT_ENV_ALWAYS = ("AWS_ENDPOINT_URL_S3",)
FLAGGED = ("incomplete", "denied", "not-found", "error")
LIMITS = ("max_calls", "max_depth", "deadline_s", "call_timeout_s", "concurrency")


class BudgetExhausted(Exception):
    """The call or time budget is used up before the operation starts."""


class OperationFailed(Exception):
    """A storage operation failed; ``status`` is the S4 status and ``message`` a safe error class."""

    def __init__(self, status: str, http_status: int | None, message: str):
        super().__init__(message)
        self.status, self.http_status, self.message = status, http_status, message


def safe_segment(name: str) -> bool:
    """A name obstore can address and YAML/JSON can show: no separators, encoded separators, dots-only parts or control characters."""
    return (
        bool(name)
        and name not in (".", "..")
        and "/" not in name
        and not CONTROL.search(name)
        and not ENCODED_SEPARATOR.search(name)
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

    store: str  # file | s3
    root: str  # canonical root string for artifacts
    prefix: str | None  # store prefix with trailing slash, None for a bucket root
    local: Path | None
    connection: dict[str, Any]
    bucket: str = ""  # S3 only
    credentials: tuple[str, str, str | None] | None = None  # S3 only, from the environment, never serialized

    def open(self) -> Any:
        if self.store == "s3":
            from obstore.store import S3Store

            endpoint = self.connection["endpoint"]
            kwargs: dict[str, Any] = {"endpoint_url": endpoint} if endpoint else {}
            if endpoint and endpoint.startswith("http://"):
                kwargs["allow_http"] = True  # only reachable after our own loopback + --allow-http gate
            key, secret, token = self.credentials or ("", "", None)
            kwargs.update(access_key_id=key, secret_access_key=secret)  # a static provider: no instance-metadata or web-identity chain
            if token:
                kwargs["session_token"] = token
            return S3Store(self.bucket, prefix=self.prefix, **kwargs)
        from obstore.store import LocalStore

        return LocalStore(prefix=str(self.local))


def _split_root(root: str) -> tuple[str, str]:
    """(scheme, rest): ``file`` roots are reduced to a bare path; other schemes and URL decorations are rejected."""
    scheme, sep, rest = root.partition("://")
    if scheme in ("s3", "s3a") and sep:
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
        raise ValueError("root must be a local directory, file:///… or s3://bucket[/prefix]")
    return "file", root


def _s3_root(rest: str) -> tuple[str, str, str | None]:
    if "?" in rest or "#" in rest or "@" in rest:
        raise ValueError("S3 roots must not contain user info, query or fragment")
    bucket, _, prefix = rest.partition("/")
    if not BUCKET.fullmatch(bucket):
        raise ValueError("S3 root must be s3://bucket[/prefix] with a valid bucket name")
    prefix = prefix.rstrip("/")
    if prefix and not all(safe_segment(s) for s in prefix.split("/")):
        raise ValueError("S3 prefix must be relative path segments without dots-only parts or encoded separators")
    return "s3", f"s3://{bucket}/" + (prefix + "/" if prefix else ""), prefix + "/" if prefix else None


def parse_root(root: str) -> tuple[str, str, str | None]:
    """Lexical, strict and without filesystem access, for saved documents: (store, canonical label, S3 prefix).

    A local root must be an absolute, lexically canonical path: ``..``, trailing slashes, encoded
    separators and control characters are rejected on the raw text. Whether a path contains symbolic
    links is a runtime question answered by ``plan_root``.
    """
    scheme, rest = _split_root(root)
    if scheme != "file":
        return _s3_root(rest)
    if rest == "/":
        return "file", "/", None
    if not os.path.isabs(rest) or not all(safe_segment(s) for s in rest[1:].split("/")) or os.path.normpath(rest) != rest:
        raise ValueError("a local root must be an absolute, canonical path without dots-only parts or encoded separators")
    return "file", rest, None


def _local_root(absolute: str) -> Path:
    """The runtime local root: every component of the path as given is checked for symbolic links
    left to right, before any normalization, so ``link/../sales`` cannot hide a link; redundant and
    trailing separators are accepted. The stored root is the lexically canonical path."""
    prefix = "/"
    for part in absolute.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            prefix = prefix.rsplit("/", 1)[0] or "/"  # every component before was proven not to be a link
            continue
        if not safe_segment(part):  # encoded separators and control characters, on the raw text
            raise ValueError("a local root must not contain encoded separators or control characters")
        prefix = os.path.join(prefix, part)
        if os.path.islink(prefix):
            raise ValueError("a local root must not contain symbolic links; pass the real directory instead")
    local = Path(os.path.normpath(absolute))
    if local.resolve() != local:
        raise ValueError("a local root must not contain symbolic links; pass the real directory instead")
    return local


def plan_root(
    root: str,
    *,
    endpoint_url: str | None,
    allow_http: bool,
    connection_ref: str | None,
) -> RootSpec:
    """Validate one root and its connection parameters at run time; nothing is opened (P2).

    A relative local root is taken against the working directory and may end with a slash; a
    symbolic link anywhere on the way, also one followed by ``..``, is rejected.
    """
    if connection_ref is not None and not REF_NAME.fullmatch(connection_ref):
        raise ValueError("connection reference must match [A-Za-z_][A-Za-z0-9_-]*; it is only recorded, never resolved")
    scheme, rest = _split_root(root)
    local: Path | None = None
    if scheme == "file":
        prefix, store = None, "file"
        local = _local_root(rest if os.path.isabs(rest) else os.path.join(os.getcwd(), rest))
        label = str(local)
    else:
        store, label, prefix = _s3_root(rest)
    if store == "s3":
        endpoint = parse_endpoint(endpoint_url, allow_http) if endpoint_url is not None else None
        unset = list(ENDPOINT_ENV_ALWAYS) + (list(ENDPOINT_ENV) if endpoint is None else [])
        if set := [v for v in unset if v in os.environ]:
            raise ValueError(
                f"environment variable {set[0]} would override the S3 endpoint; "
                "unset it and pass --endpoint-url instead"
            )
        bucket: str = label.split("/", 3)[2]
        key, secret, token = (os.environ.get(var) or None for var in CREDENTIAL_ENV)
        if key is None or secret is None:
            missing = CREDENTIAL_ENV[0] if key is None else CREDENTIAL_ENV[1]
            raise ValueError(
                f"an S3 root needs {missing} in the environment; lake-discover has no other credential source"
            )
        credentials = (key, secret, token)
    else:
        if endpoint_url is not None:
            raise ValueError("--endpoint-url is only allowed for S3 roots")
        bucket, endpoint, credentials = "", None, None
    return RootSpec(store, label, prefix, local, {"store": store, "ref": connection_ref, "endpoint": endpoint}, bucket, credentials)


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
