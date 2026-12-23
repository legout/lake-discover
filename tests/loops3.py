"""A loopback S3 endpoint for tests: ListObjectsV2 and ranged GET from memory.

The ground truth for credential tests: every request is recorded with the access key id
and region of its SigV4 scope, its session token header, and whether the signature was
actually made with the dummy secret the test registered for that key id. Nothing here
verifies anything about a real account; all keys are test values.
"""

import asyncio
import calendar
import contextlib
import hashlib
import hmac
import re
import threading
import time
from email.utils import formatdate
from typing import Any
from urllib.parse import unquote, urlsplit
from xml.sax.saxutils import escape as xml_escape

import pyarrow as pa
import pyarrow.parquet as pq

SIGV4 = re.compile(r"AWS4-HMAC-SHA256 Credential=([^/]+)/(\d{8})/([^/]+)/s3/aws4_request, SignedHeaders=([^,]+), Signature=([0-9a-f]{64})")
DENIED = b"<?xml version='1.0'?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"


def _enc(text: str) -> str:
    from urllib.parse import quote

    return quote(text, safe="-_.~")  # AWS strict URI encoding


def _hmac(key: bytes, text: str) -> bytes:
    return hmac.new(key, text.encode(), hashlib.sha256).digest()


def sigv4_ok(method: str, target: str, headers: dict[str, str], secret: str) -> bool:
    """SigV4 header signing as S3 verifies it; ``headers`` keys lowercase."""
    akid, datestamp, region, signed, signature = SIGV4.fullmatch(headers["authorization"]).groups()  # type: ignore[union-attr]  # callers match first
    url = urlsplit(target)
    pairs = sorted((_enc(unquote(k)), _enc(unquote(v))) for k, v in (part.split("=", 1) for part in url.query.split("&") if part))
    canonical_request = "\n".join(
        [
            method,
            "/".join(_enc(unquote(segment)) for segment in url.path.split("/")),
            "&".join(f"{k}={v}" for k, v in pairs),
            "".join(f"{name}:{headers[name].strip()}\n" for name in signed.split(";")),
            signed,
            headers.get("x-amz-content-sha256") or hashlib.sha256(b"").hexdigest(),
        ]
    )
    amzdate = headers["x-amz-date"]
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amzdate, f"{datestamp}/{region}/s3/aws4_request", hashlib.sha256(canonical_request.encode()).hexdigest()]
    )
    key = _hmac(_hmac(_hmac(_hmac(b"AWS4" + secret.encode(), datestamp), region), "s3"), "aws4_request")
    return hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest() == signature


def parquet(value="10.00", column="amount"):
    import io

    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist([{column: value}]), buf)
    return buf.getvalue()


class LoopS3:
    """One request per connection; ``secrets`` maps access key id -> dummy secret for the signature check."""

    def __init__(self, objects: dict[str, bytes], secrets: dict[str, str] | None = None):
        self.objects, self.secrets, self.requests, self.rules = objects, secrets or {}, [], {}
        self.enforce = False  # True: a request signed with another secret than the registered one is answered 403
        self.server: asyncio.AbstractServer | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.port = 0

    def start(self):
        async def handle(cr, cw):
            entry: dict[str, Any] = {}
            try:
                lines = (await cr.readuntil(b"\r\n\r\n")).decode("latin1").split("\r\n")
                method, target, _ = lines[0].split(" ", 2)
                headers = {k.strip().lower(): v.strip() for k, v in (line.split(":", 1) for line in lines[1:] if ":" in line)}
                entry.update(method=method, target=unquote(target), range=headers.get("range"))
                m = SIGV4.fullmatch(headers.get("authorization", ""))
                if m:
                    entry.update(signed_by=m.group(1), region=m.group(3), token=headers.get("x-amz-security-token"))
                    entry["signature_ok"] = sigv4_ok(method, target, headers, self.secrets[m.group(1)]) if m.group(1) in self.secrets else None
                entry["at"] = time.time()
                self.requests.append(entry)
                if self.enforce and entry.get("signature_ok") is False:
                    cw.write(b"HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: " + str(len(DENIED)).encode() + b"\r\nConnection: close\r\n\r\n" + DENIED)
                    await cw.drain()
                    entry["status"] = 403
                    return
                for needle, (action, arg) in self.rules.items():  # "!GET /x" matches exactly, any other needle is a substring
                    if (needle[1:] == f"{method} {entry['target']}" if needle.startswith("!") else needle in f"{method} {entry['target']}"):
                        if action == "deny":
                            cw.write(b"HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: " + str(len(DENIED)).encode() + b"\r\nConnection: close\r\n\r\n" + DENIED)
                            await cw.drain()
                            entry["status"] = 403
                            return
                        if action == "error":
                            cw.write(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            await cw.drain()
                            entry["status"] = 500
                            return
                        await asyncio.sleep(arg)
                status, head, body = self.answer(method, entry["target"], headers)
                cw.write(f"HTTP/1.1 {status}\r\n".encode() + head + f"Content-Length: {len(body)}\r\n".encode() + b"Connection: close\r\n\r\n" + body)
                entry["status"] = status
                await cw.drain()
            except Exception as e:  # a client that gave up (timeout) closes early
                entry["relay"] = type(e).__name__
            finally:
                cw.close()

        async def serve():
            self.server = await asyncio.start_server(handle, "127.0.0.1", 0)
            self.port = self.server.sockets[0].getsockname()[1]
            self.loop = asyncio.get_running_loop()
            with contextlib.suppress(asyncio.CancelledError):  # stop() closes the server
                async with self.server:
                    await self.server.serve_forever()

        threading.Thread(target=asyncio.run, args=(serve(),), daemon=True).start()
        while not self.port:
            time.sleep(0.01)

    def stop(self):
        assert self.loop is not None and self.server is not None
        self.loop.call_soon_threadsafe(self.server.close)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def answer(self, method, target, headers) -> tuple[int, bytes, bytes]:
        url = urlsplit(target)
        bucket, _, key = url.path.lstrip("/").partition("/")
        if not key:
            query = {k: unquote(v) for part in url.query.split("&") if "=" in part for k, v in (part.split("=", 1),)}
            prefix = query.get("prefix", "")
            below = {k[len(prefix):].split("/", 1)[0] for k in self.objects if k.startswith(prefix) and "/" in k[len(prefix):]}
            objs = sorted(k[len(prefix):] for k in self.objects if k.startswith(prefix) and "/" not in k[len(prefix):])
            dirs = sorted(d + "/" for d in below if d)
            xml = ['<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">']
            xml.append(f"<Name>{bucket}</Name><Prefix>{xml_escape(prefix)}</Prefix><Delimiter>/</Delimiter><KeyCount>{len(objs) + len(dirs)}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>")
            for name in objs:
                data = self.objects[prefix + name]
                xml.append(f"<Contents><Key>{xml_escape(prefix + name)}</Key><Size>{len(data)}</Size><ETag>&quot;{hashlib.sha256(data).hexdigest()[:16]}&quot;</ETag><LastModified>2026-12-16T12:00:00.000Z</LastModified><StorageClass>STANDARD</StorageClass></Contents>")
            xml.extend(f"<CommonPrefixes><Prefix>{xml_escape(prefix + d)}</Prefix></CommonPrefixes>" for d in dirs)
            body = "".join(xml).encode() + b"</ListBucketResult>"
            return 200, b"Content-Type: application/xml\r\n", body
        data = self.objects.get(key)
        if data is None:
            return 404, b"Content-Type: application/xml\r\n", b"<Error><Code>NoSuchKey</Code></Error>"
        etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
        head = f"ETag: {etag}\r\nLast-Modified: {formatdate(calendar.timegm((2026, 12, 16, 12, 0, 0)), usegmt=True)}\r\nAccept-Ranges: bytes\r\n".encode()
        if headers.get("range"):
            start, end = (int(x) for x in headers["range"].removeprefix("bytes=").split("-"))
            end = min(end, len(data) - 1)
            return 206, head + f"Content-Range: bytes {start}-{end}/{len(data)}\r\n".encode(), data[start : end + 1]
        return 200, head, data

    # what the product did, for assertions
    def lists(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if "list-type" in r["target"]]

    def gets(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if "list-type" not in r["target"]]

    def signed_with(self, akid: str, since: int = 0, until: int | None = None) -> bool:
        """Every request in the slice carries key id ``akid`` in its scope and a signature made with its dummy secret."""
        window = self.requests[since:until]
        return bool(window) and all(r.get("signed_by") == akid and r.get("signature_ok") is True for r in window)
