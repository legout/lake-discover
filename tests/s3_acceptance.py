"""M5 acceptance: installed wheel in clean environments, synthetic MinIO behind a request-logging relay.

Opt-in (needs Docker, uv and network for the wheel installs); not collected by pytest:

    uv build --out-dir /tmp/ld-dist
    docker run -d --name ld-minio -p 127.0.0.1:19000:9000 -e MINIO_ROOT_USER=lakedummy \\
        -e MINIO_ROOT_PASSWORD=lakedummy123 -e MINIO_DEFAULT_BUCKETS=lake bitnamilegacy/minio:latest
    uv run --locked python tests/s3_acceptance.py /tmp/ld-dist

The relay on 127.0.0.1:19001 is the ground truth: it records method, target, Range and status
of every request the product makes. Fixture uploads and the independent reader go directly to
MinIO and are not logged. The relay is stopped before the export, which must still succeed.
"""

import asyncio
import decimal
import io
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from obstore.store import S3Store

from lake_discover._store import ENDPOINT_ENV, ENDPOINT_ENV_ALWAYS

MINIO, RELAY = 19000, 19001
CREDS = {"AWS_ACCESS_KEY_ID": "lakedummy", "AWS_SECRET_ACCESS_KEY": "lakedummy123"}
ENDPOINT = f"http://127.0.0.1:{RELAY}"
COMMIT = "00000000000000000000.json"
AMOUNT = pa.field("amount", pa.decimal128(12, 2), nullable=False)
OTHER = pa.field("other", pa.string())


def parquet(value, field=AMOUNT):
    buf = io.BytesIO()
    row = {"amount": decimal.Decimal(value)} if pa.types.is_decimal(field.type) else {"other": "x"}
    pq.write_table(pa.Table.from_pylist([row], schema=pa.schema([field])), buf)
    return buf.getvalue()


def intervals(data):
    """The three ranges I3 allows for a file, known from its bytes alone: magic, trailer, footer."""
    (length,) = struct.unpack("<i", data[-8:-4])
    return [(0, 4), (len(data) - 8, len(data)), (len(data) - 8 - length, len(data) - 8)]


def headers(data):
    return [f"bytes={start}-{end - 1}" for start, end in intervals(data)]


def fixtures():
    actual, budget, a, b, decoy = parquet("10.00"), parquet("900.00"), parquet("20.00"), parquet("30.00"), parquet("1.00", OTHER)
    objs = {
        "finance/actual.parquet": actual,
        "finance/budget.parquet": budget,
        "sales/year=2025/month=01/a.parquet": a,
        "sales/year=2026/month=02/b.parquet": b,
        "locked/part=1/f.parquet": parquet("1.00"),
        "damaged/_delta_log/00000000000000000000.json.tmp": b"",
        "damaged/part=1/part.parquet": parquet("1.00"),
        f"late/_delta_log/{COMMIT}": b"{}",
        "p/finance/actual.parquet": actual,  # a real S3 root p/ ...
        "p/sales/year=2025/month=01/a.parquet": a,
        "p/p/finance/actual.parquet": decoy,  # ... and a decoy one prefix deeper, p/p/
        "p/p/sales/year=2025/month=01/a.parquet": decoy,
    }
    objs.update({f"late/{i:04d}/part.parquet": b"" for i in range(1100)})
    return objs


class Relay:
    """One request per connection; logs every request and may deny or delay by decoded target substring."""

    def __init__(self):
        self.log: list[dict] = []
        self.rules: dict[str, tuple[str, float]] = {}
        self.server: asyncio.AbstractServer | None = None
        self.loop: asyncio.AbstractEventLoop | None = None

    def start(self):
        async def handle(cr, cw):
            entry = {}
            try:
                head = await cr.readuntil(b"\r\n\r\n")
                lines = head.decode("latin1").split("\r\n")
                method, target, _ = lines[0].split(" ", 2)
                hdr = {k.strip().lower(): v.strip() for k, v in (line.split(":", 1) for line in lines[1:] if ":" in line)}
                body = await cr.readexactly(int(hdr.get("content-length", "0")))
                entry.update(method=method, target=unquote(target), range=hdr.get("range"))
                self.log.append(entry)
                for needle, (action, arg) in self.rules.items():
                    if needle in f"{method} {entry['target']}":
                        if action == "deny":
                            xml = b"<?xml version='1.0'?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
                            cw.write(b"HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: " + str(len(xml)).encode() + b"\r\nConnection: close\r\n\r\n" + xml)
                            await cw.drain()
                            entry["status"] = 403
                            return
                        await asyncio.sleep(arg)
                ur, uw = await asyncio.open_connection("127.0.0.1", MINIO)
                uw.write(head + body)
                await uw.drain()
                resp = await ur.readuntil(b"\r\n\r\n")
                rlines = resp.decode("latin1").split("\r\n")
                entry["status"] = int(rlines[0].split(" ")[1])
                rheaders = {k.strip().lower(): v.strip() for k, v in (line.split(":", 1) for line in rlines[1:] if ":" in line)}
                cw.write(resp)
                if "content-length" in rheaders:
                    cw.write(await ur.readexactly(int(rheaders["content-length"])))
                elif rheaders.get("transfer-encoding", "").lower() == "chunked":
                    while chunk := await ur.read(65536):
                        cw.write(chunk)
                        if chunk.endswith(b"0\r\n\r\n"):
                            break
                else:
                    cw.write(await ur.read())
                await cw.drain()
                uw.close()
            except Exception as e:  # a client that gave up (timeout) closes early
                entry["relay"] = type(e).__name__
            finally:
                cw.close()

        async def serve():
            self.server = await asyncio.start_server(handle, "127.0.0.1", RELAY)
            self.loop = asyncio.get_running_loop()
            async with self.server:
                await self.server.serve_forever()

        threading.Thread(target=asyncio.run, args=(serve(),), daemon=True).start()

    def stop(self):
        assert self.loop is not None and self.server is not None
        self.loop.call_soon_threadsafe(self.server.close)  # from now on the product cannot reach MinIO

    def requests(self, since):
        return self.log[since:]

    @staticmethod
    def objects(log):
        return [(e["target"].split("?")[0].removeprefix("/lake/"), e["range"], e["status"]) for e in log if "list-type" not in e["target"]]


def direct():
    kwargs: dict[str, Any] = {"endpoint_url": f"http://127.0.0.1:{MINIO}", "allow_http": True}
    return S3Store("lake", **kwargs)


async def wait_for_bucket(seconds=30):
    """The container answers its health check before the default bucket exists."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            await direct().list_with_delimiter_async("")
            return
        except Exception:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(0.5)


async def upload(objs):
    store = direct()
    sem = asyncio.Semaphore(32)

    async def put(key, data):
        async with sem:
            await store.put_async(key, data)

    await asyncio.gather(*(put(k, v) for k, v in objs.items()))


async def identities():
    store = direct()
    return sorted([(o["path"], o["size"], o["e_tag"]) async for chunk in store.list("") for o in chunk])


async def read_keys(keys):
    store = direct()
    return {key: bytes(await (await store.get_async(key)).bytes_async()) for key in keys}


def cli(venv, *args):
    env = {"PATH": "/usr/bin:/bin", **CREDS}
    return subprocess.run([str(venv / "bin" / "lake-discover"), *map(str, args)], env=env, capture_output=True, text=True)


def make_venv(python, dist, extra):
    venv = Path(tempfile.mkdtemp(prefix=f"ld-{extra or 'core'}-")).resolve() / "venv"
    wheel = next(Path(dist).glob("lake_discover-*.whl"))
    subprocess.run(["uv", "venv", "-q", "--python", python, str(venv)], check=True)
    subprocess.run(["uv", "pip", "install", "-q", "--python", str(venv / "bin" / "python"), f"{wheel}[{extra}]" if extra else str(wheel)], check=True)
    return venv


def installed(venv):
    out = subprocess.run([str(venv / "bin" / "python"), "-c", "import lake_discover, sys; print(lake_discover.__file__); print(sys.version.split()[0])"], capture_output=True, text=True, check=True).stdout.split("\n")
    return out[0], out[1]


def main(dist, python):
    ambient = [v for v in (*ENDPOINT_ENV_ALWAYS, *ENDPOINT_ENV) if v in os.environ]
    assert not ambient, f"ambient endpoint overrides would misdirect the fixture writes: {ambient}"
    os.environ.update(CREDS)
    work = Path(tempfile.mkdtemp(prefix="ld-m5-")).resolve()  # a real path: symlinked roots are rejected
    out = work / "out"
    out.mkdir()
    report: dict[str, Any] = {}
    objs = fixtures()
    asyncio.run(wait_for_bucket())
    asyncio.run(upload(objs))
    before = asyncio.run(identities())
    relay = Relay()
    relay.start()
    time.sleep(0.2)

    core, full = make_venv(python, dist, None), make_venv(python, dist, "parquet")
    report["core"] = installed(core)
    report["full"] = installed(full)
    assert all("/site-packages/" in p and "src/lake_discover" not in p for p, _ in (report["core"], report["full"]))

    # A1/A2: core alone scans; only ListObjectsV2, no object GET or HEAD; the late marker sits beyond the first page.
    mark = len(relay.log)
    r = cli(core, "scan", "s3://lake/", "--endpoint-url", ENDPOINT, "--allow-http", "--format", "json", "--out", out / "inventory.json")
    scan_log = relay.requests(mark)
    inv = json.loads((out / "inventory.json").read_text())
    assert r.returncode == 0 and inv["status"] == "complete" and inv["root"] == "s3://lake/", r.stderr
    kinds = {c["path"]: (c["kind"], c["status"]) for c in inv["candidates"]}
    assert kinds["late/"] == ("delta", "candidate") and kinds["damaged/"] == ("delta-marker", "blocked"), kinds
    assert not [p for p in kinds if p.startswith("late/") and p != "late/"]
    assert {e["method"] for e in scan_log} == {"GET"} and all("list-type=2" in e["target"] for e in scan_log), scan_log[:3]
    report["scan"] = {"logical_calls": inv["used"]["calls"], "http_list_requests": len(scan_log), "object_get_or_head": 0}

    # The S3 root prefix is applied once: the real p/ is seen, the decoy p/p/ is not mistaken for it.
    mark = len(relay.log)
    r = cli(core, "scan", "s3://lake/p/", "--endpoint-url", ENDPOINT, "--allow-http", "--format", "json", "--out", out / "p-inventory.json")
    p_inv = json.loads((out / "p-inventory.json").read_text())
    assert r.returncode == 0 and p_inv["root"] == "s3://lake/p/"
    assert {c["path"]: c["kind"] for c in p_inv["candidates"]} == {".": "unknown", "finance/": "file-group", "finance/actual.parquet": "file", "sales/": "hive", "p/": "unknown", "p/finance/": "file-group", "p/finance/actual.parquet": "file", "p/sales/": "hive"}, p_inv["candidates"]
    root_listing = relay.requests(mark)[0]["target"]  # the root listing of p/: the prefix exactly once, never p/p/
    assert "prefix=p/&" in root_listing or root_listing.endswith("prefix=p/"), root_listing
    mark = len(relay.log)
    r = cli(full, "inspect", "s3://lake/p/", out / "p-inventory.json", "--path", "finance/actual.parquet", "--name", "actual", "--endpoint-url", ENDPOINT, "--allow-http", "--out", out / "p-actual.yaml")
    p_actual = yaml.safe_load((out / "p-actual.yaml").read_text())
    assert r.returncode == 0 and p_actual["fields"][0]["name"] == "amount", p_actual  # the real file, not the decoy's "other"
    assert Relay.objects(relay.requests(mark)) == [("p/finance/actual.parquet", h, 206) for h in headers(objs["p/finance/actual.parquet"])]

    # A8: a valid selection without the extra names the install path and touches no source.
    mark = len(relay.log)
    r = cli(core, "inspect", "s3://lake/", out / "inventory.json", "--path", "sales/", "--name", "sales", "--endpoint-url", ENDPOINT, "--allow-http", "--out", out / "never.yaml")
    assert r.returncode == 1 and "--extra parquet" in r.stderr and relay.requests(mark) == [] and not (out / "never.yaml").exists(), r.stderr
    report["core_inspect_without_extra"] = {"exit": r.returncode, "requests": 0, "stderr": r.stderr.strip()}

    # A1/I3: exactly the three allowed ranges of the selected files, in path order, all 206; nothing is written.
    mark = len(relay.log)
    r = cli(full, "inspect", "s3://lake/", out / "inventory.json", "--path", "sales/", "--name", "sales", "--endpoint-url", ENDPOINT, "--allow-http", "--out", out / "sales.yaml")
    insp_log = relay.requests(mark)
    sales = yaml.safe_load((out / "sales.yaml").read_text())
    assert r.returncode == 0 and sales["status"] == "verified", sales
    expected = [("sales/year=2025/month=01/a.parquet", h, 206) for h in headers(objs["sales/year=2025/month=01/a.parquet"])] + [("sales/year=2026/month=02/b.parquet", h, 206) for h in headers(objs["sales/year=2026/month=02/b.parquet"])]
    assert Relay.objects(insp_log) == expected, Relay.objects(insp_log)
    assert {e["method"] for e in insp_log} == {"GET"}
    report["inspect"] = {"calls": sales["used"]["calls"], "range_requests": len(expected), "range_bytes": sales["used"]["range_bytes"], "ranges": Relay.objects(insp_log)}
    mark = len(relay.log)
    r = cli(full, "inspect", "s3://lake/", out / "inventory.json", "--path", "finance/actual.parquet", "--name", "actual", "--endpoint-url", ENDPOINT, "--allow-http", "--out", out / "actual.yaml")
    actual = yaml.safe_load((out / "actual.yaml").read_text())
    assert r.returncode == 0 and actual["status"] == "verified"
    assert Relay.objects(relay.requests(mark)) == [("finance/actual.parquet", h, 206) for h in headers(objs["finance/actual.parquet"])]

    # A2/A6: a marker added after the scan prevents every footer access.
    asyncio.run(upload({"finance/_delta_log/" + COMMIT: b"{}"}))
    mark = len(relay.log)
    r = cli(full, "inspect", "s3://lake/", out / "inventory.json", "--path", "finance/actual.parquet", "--name", "actual", "--endpoint-url", ENDPOINT, "--allow-http", "--out", out / "blocked.yaml")
    blocked = yaml.safe_load((out / "blocked.yaml").read_text())
    assert r.returncode == 3 and blocked["status"] == "blocked" and "marker" in blocked["reason"]
    assert all("list-type=2" in e["target"] for e in relay.requests(mark)), relay.requests(mark)
    asyncio.run(direct().delete_async("finance/_delta_log/" + COMMIT))

    # A3: a denied listing beside sales/ -> exit 3 with denied; sales/ still verified; a denied way blocks.
    relay.rules["prefix=locked/"] = ("deny", 0)
    r = cli(core, "scan", "s3://lake/", "--endpoint-url", ENDPOINT, "--allow-http", "--format", "json", "--out", out / "denied.json")
    denied = json.loads((out / "denied.json").read_text())
    assert r.returncode == 3 and denied["status"] == "incomplete" and {c["path"]: c["status"] for c in denied["candidates"]}["locked/"] == "denied"
    assert "lakedummy" not in json.dumps(denied)
    r = cli(full, "inspect", "s3://lake/", out / "inventory.json", "--path", "sales/", "--name", "sales", "--endpoint-url", ENDPOINT, "--allow-http")
    assert r.returncode == 0 and yaml.safe_load(r.stdout)["status"] == "verified"
    relay.rules["prefix=sales/"] = ("deny", 0)
    r = cli(full, "inspect", "s3://lake/", out / "inventory.json", "--path", "sales/", "--name", "sales", "--endpoint-url", ENDPOINT, "--allow-http")
    assert r.returncode == 3 and "(denied)" in yaml.safe_load(r.stdout)["reason"]
    del relay.rules["prefix=sales/"]

    # A5/I4: a delayed range answer times out and is reported incomplete, never empty.
    relay.rules["/lake/sales/year=2026/month=02/b.parquet"] = ("delay", 1.5)
    r = cli(full, "inspect", "s3://lake/", out / "inventory.json", "--path", "sales/", "--name", "sales", "--endpoint-url", ENDPOINT, "--allow-http", "--call-timeout", "0.3")
    slow = yaml.safe_load(r.stdout)
    assert r.returncode == 3 and slow["status"] == "incomplete" and "timed out" in slow["reason"] and slow["files"] == []
    del relay.rules["/lake/sales/year=2026/month=02/b.parquet"]
    del relay.rules["prefix=locked/"]

    # A1: the store is switched off (relay closed) before the export; core alone exports exactly two datasets.
    relay.stop()
    time.sleep(0.2)
    mark = len(relay.log)
    r = cli(core, "export", "ossie", out / "actual.yaml", out / "sales.yaml", "--model", "finance", "--out", out / "finance.ossie.yaml")
    assert r.returncode == 0 and relay.log[mark:] == [], r.stderr
    model = yaml.safe_load((out / "finance.ossie.yaml").read_text())
    assert [(d["name"], d["source"]) for d in model["datasets"]] == [("actual", "actual"), ("sales", "sales")]

    # A1: the independent reader opens only the bound files and sums 10 and 50 (never 910).
    bound = {rel: data for finding in (actual, sales) for rel in finding["files"] for data in [asyncio.run(read_keys([rel]))[rel]]}
    sums = {finding["name"]: sum((pq.read_table(io.BytesIO(bound[rel]), columns=["amount"]).column("amount").to_pylist()[0] for rel in finding["files"]), decimal.Decimal(0)) for finding in (actual, sales)}
    assert sums == {"actual": decimal.Decimal("10"), "sales": decimal.Decimal("50")}, sums
    report["independent_sums"] = {k: str(v) for k, v in sums.items()}

    # M4 comparison: the same lake locally gives the same logical model and relative file lists.
    local = work / "local"
    for key, data in objs.items():
        if not key.startswith("late/") and not key.startswith("p/"):
            (local / key).parent.mkdir(parents=True, exist_ok=True)
            (local / key).write_bytes(data)
    cli(full, "scan", str(local), "--format", "json", "--out", out / "local-inventory.json")
    cli(full, "inspect", str(local), out / "local-inventory.json", "--path", "sales/", "--name", "sales", "--out", out / "local-sales.yaml")
    cli(full, "inspect", str(local), out / "local-inventory.json", "--path", "finance/actual.parquet", "--name", "actual", "--out", out / "local-actual.yaml")
    r = cli(core, "export", "ossie", out / "local-actual.yaml", out / "local-sales.yaml", "--model", "finance", "--out", out / "local.ossie.yaml")
    assert r.returncode == 0 and (out / "local.ossie.yaml").read_text() == (out / "finance.ossie.yaml").read_text()
    local_sales = yaml.safe_load((out / "local-sales.yaml").read_text())
    assert (local_sales["files"], local_sales["fields"], local_sales["partition_keys"]) == (sales["files"], sales["fields"], sales["partition_keys"])
    assert local_sales["root"] != sales["root"] and local_sales["connection"] != sales["connection"]  # only backend-dependent parts differ

    after = asyncio.run(identities())
    assert before == after, "the product changed the lake"
    report["source_unchanged"] = True
    report["http_total"] = len(relay.log)
    shutil.rmtree(work, ignore_errors=True)
    shutil.rmtree(core.parent, ignore_errors=True)
    shutil.rmtree(full.parent, ignore_errors=True)
    print(json.dumps(report, indent=1, default=str))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "3.12")
