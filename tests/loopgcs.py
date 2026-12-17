"""A loopback Google Cloud Storage XML endpoint for tests: ListObjectsV2 (delimiter, prefix, continuation token) and ranged GET.

Every request is recorded with method, path, query, bearer header and range, so a test proves the address, the token
handover, paging, exact ranges and that nothing but reads was sent. All values are synthetic.
"""

import asyncio
import calendar
import contextlib
import hashlib
import threading
import time
from email.utils import formatdate
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape as xml_escape

DENIED = b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>denied</Message></Error>'
MODIFIED = formatdate(calendar.timegm((2026, 12, 16, 12, 0, 0)), usegmt=True)


class LoopGcs:
    """One request per connection. ``objects`` maps ``bucket/key`` -> bytes; ``page`` entries per list page."""

    def __init__(self, objects: dict[str, bytes], *, page: int = 1000):
        self.objects, self.page, self.requests, self.deny, self.stops = objects, page, [], [], 0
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
                url = urlsplit(target)
                entry.update(
                    method=method, path=unquote(url.path), query={k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()},
                    authorization=headers.get("authorization"), range=headers.get("range"), at=time.time(),
                )
                self.requests.append(entry)
                if any(needle in f"{method} {entry['path']}?{url.query}" for needle in self.deny):
                    status, head, body = 403, b"Content-Type: application/xml\r\n", DENIED
                else:
                    status, head, body = self.answer(entry)
                cw.write(f"HTTP/1.1 {status}\r\n".encode() + head + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)
                entry["status"] = status
                await cw.drain()
            except Exception as e:  # a client that gave up closes early
                entry["relay"] = type(e).__name__
            finally:
                cw.close()

        async def serve():
            self.server = await asyncio.start_server(handle, "127.0.0.1", 0)
            self.port = self.server.sockets[0].getsockname()[1]
            self.loop = asyncio.get_running_loop()
            with contextlib.suppress(asyncio.CancelledError):
                async with self.server:
                    await self.server.serve_forever()

        threading.Thread(target=asyncio.run, args=(serve(),), daemon=True).start()
        while not self.port:
            time.sleep(0.01)

    def stop(self):
        """Close the server; only the first call acts, ``stops`` counts every call so a test can assert exactly one."""
        self.stops += 1
        if self.stops == 1:
            assert self.loop is not None and self.server is not None
            self.loop.call_soon_threadsafe(self.server.close)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def answer(self, entry: dict[str, Any]) -> tuple[int, bytes, bytes]:
        bucket, _, key = entry["path"].lstrip("/").partition("/")
        q = entry["query"]
        if q.get("list-type") == "2":
            prefix, token = q.get("prefix", ""), q.get("continuation-token", "")
            names = sorted(k.split("/", 1)[1] for k in self.objects if k.startswith(bucket + "/") and k.split("/", 1)[1].startswith(prefix))
            files = sorted({n for n in names if "/" not in n[len(prefix):]})
            dirs = sorted({prefix + n[len(prefix):].split("/", 1)[0] + "/" for n in names if "/" in n[len(prefix):]})
            items = [("f", n) for n in files] + [("d", d) for d in dirs]
            start = int(token) if token else 0
            chunk, nxt = items[start : start + self.page], start + self.page
            truncated = nxt < len(items)
            xml = [f'<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://doc.s3.amazonaws.com/2006-03-01"><Name>{bucket}</Name><Prefix>{xml_escape(prefix)}</Prefix><Delimiter>/</Delimiter><KeyCount>{len(chunk)}</KeyCount><IsTruncated>{str(truncated).lower()}</IsTruncated>']
            if truncated:
                xml.append(f"<NextContinuationToken>{nxt}</NextContinuationToken>")
            for kind, n in chunk:
                if kind == "f":
                    data = self.objects[f"{bucket}/{n}"]
                    xml.append(f"<Contents><Key>{xml_escape(n)}</Key><LastModified>2026-12-16T12:00:00.000Z</LastModified><ETag>&quot;{hashlib.sha256(data).hexdigest()[:16]}&quot;</ETag><Size>{len(data)}</Size></Contents>")
                else:
                    xml.append(f"<CommonPrefixes><Prefix>{xml_escape(n)}</Prefix></CommonPrefixes>")
            xml.append("</ListBucketResult>")
            return 200, b"Content-Type: application/xml\r\n", "".join(xml).encode()
        data = self.objects.get(f"{bucket}/{key}")
        if data is None:
            return 404, b"Content-Type: application/xml\r\n", b"<Error><Code>NoSuchKey</Code></Error>"
        head = f'ETag: "{hashlib.sha256(data).hexdigest()[:16]}"\r\nLast-Modified: {MODIFIED}\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\n'.encode()
        if entry["range"]:
            start, end = (int(x) for x in entry["range"].removeprefix("bytes=").split("-"))
            end = min(end, len(data) - 1)
            return 206, head + f"Content-Range: bytes {start}-{end}/{len(data)}\r\n".encode(), data[start : end + 1]
        return 200, head, data

    def lists(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if r["query"].get("list-type") == "2"]

    def reads(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if r["query"].get("list-type") != "2"]
