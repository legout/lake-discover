"""A loopback Azure Blob endpoint for tests: List Blobs (delimiter, prefix, paged by NextMarker) and ranged GET.

Every request is recorded with its method, path, query, bearer token and range header, so a test can prove
the address, the token handover and that nothing but reads was ever sent. All values are synthetic.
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

DENIED = b'<?xml version="1.0" encoding="utf-8"?><Error><Code>AuthorizationFailure</Code><Message>denied</Message></Error>'
MODIFIED = formatdate(calendar.timegm((2026, 12, 16, 12, 0, 0)), usegmt=True)


class LoopAzure:
    """One request per connection. ``objects`` maps ``container/key`` -> bytes; ``page`` entries per list page."""

    def __init__(self, objects: dict[str, bytes], *, page: int = 1000):
        self.objects, self.page, self.requests, self.deny = objects, page, [], []
        self.stops = 0
        self.delay_first_list = 0.0  # seconds the first List answer is held back, so a short-lived token expires meanwhile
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
                    authorization=headers.get("authorization"), range=headers.get("range") or headers.get("x-ms-range"), at=time.time(),
                )
                self.requests.append(entry)
                if self.delay_first_list and len(self.lists()) == 1 and entry["query"].get("comp") == "list":
                    await asyncio.sleep(self.delay_first_list)
                if any(needle in f"{method} {entry['path']}?{url.query}" for needle in self.deny):
                    status, head, body = 403, b"Content-Type: application/xml\r\n", DENIED
                else:
                    status, head, body = self.answer(method, entry, headers)
                cw.write(f"HTTP/1.1 {status}\r\n".encode() + head + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + (b"" if method == "HEAD" else body))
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

    def answer(self, method: str, entry: dict[str, Any], headers: dict[str, str]) -> tuple[int, bytes, bytes]:
        parts = entry["path"].lstrip("/").split("/", 2)  # account / container / blob
        container, key = parts[1] if len(parts) > 1 else "", parts[2] if len(parts) > 2 else ""
        q = entry["query"]
        if q.get("comp") == "list":
            prefix, marker = q.get("prefix", ""), q.get("marker", "")
            names = sorted(k.split("/", 1)[1] for k in self.objects if k.startswith(container + "/") and k.split("/", 1)[1].startswith(prefix))
            files = sorted({n for n in names if "/" not in n[len(prefix):]})
            dirs = sorted({prefix + n[len(prefix):].split("/", 1)[0] + "/" for n in names if "/" in n[len(prefix):]})
            items = [("f", n) for n in files] + [("d", d) for d in dirs]
            start = int(marker) if marker else 0
            chunk, nxt = items[start : start + self.page], start + self.page
            xml = [f'<?xml version="1.0" encoding="utf-8"?><EnumerationResults ServiceEndpoint="x" ContainerName="{container}"><Prefix>{xml_escape(prefix)}</Prefix><Delimiter>/</Delimiter><Blobs>']
            for kind, n in chunk:
                if kind == "f":
                    data = self.objects[f"{container}/{n}"]
                    xml.append(f"<Blob><Name>{xml_escape(n)}</Name><Properties><Content-Length>{len(data)}</Content-Length><Content-Type>application/octet-stream</Content-Type><Etag>0x{hashlib.sha256(data).hexdigest()[:12]}</Etag><Last-Modified>{MODIFIED}</Last-Modified></Properties></Blob>")
                else:
                    xml.append(f"<BlobPrefix><Name>{xml_escape(n)}</Name></BlobPrefix>")
            xml.append(f"</Blobs><NextMarker>{nxt if nxt < len(items) else ''}</NextMarker></EnumerationResults>")
            return 200, b"Content-Type: application/xml\r\n", "".join(xml).encode()
        data = self.objects.get(f"{container}/{key}")
        if data is None:
            return 404, b"Content-Type: application/xml\r\n", b'<Error><Code>BlobNotFound</Code></Error>'
        head = f"ETag: 0x{hashlib.sha256(data).hexdigest()[:12]}\r\nLast-Modified: {MODIFIED}\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\n".encode()
        if entry["range"]:
            start, end = (int(x) for x in entry["range"].removeprefix("bytes=").split("-"))
            end = min(end, len(data) - 1)
            return 206, head + f"Content-Range: bytes {start}-{end}/{len(data)}\r\n".encode(), data[start : end + 1]
        return 200, head, data

    def lists(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if r["query"].get("comp") == "list"]

    def reads(self) -> list[dict[str, Any]]:
        return [r for r in self.requests if r["query"].get("comp") != "list"]
