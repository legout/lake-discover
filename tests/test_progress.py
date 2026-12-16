"""M9: optional CLI progress (R1): stderr only, counters only, same operations and exit codes, the display ends on Ctrl-C.

The console script runs against a loopback endpoint (dummy keys, temporary AWS files, clean HOME).
In a pseudo-terminal stdout and stderr each get their own terminal, so both are TTYs and stay separable.
"""

import fcntl
import json
import os
import pty
import re
import select
import signal
import struct
import subprocess
import sys
import termios
import threading
import time
from pathlib import Path

import pytest
import test_find
import yaml
from loops3 import LoopS3

pytestmark = pytest.mark.network  # loopback servers and the console script: only under a proven sandbox

SCRIPT = Path(sys.executable).with_name("lake-discover")
NO_EXTRA = "import sys; sys.modules['rich'] = None; from lake_discover import main; main()"  # the extra is really unavailable
S3 = ["s3://lake/", "--profile", "lab", "--allow-http"]


@pytest.fixture
def lab(tmp_path):
    """(endpoint, environment for the console script) with a lake that carries a marked name and a profile ``lab``."""
    server = LoopS3(dict(test_find.OBJECTS) | {"silver/year=SECRET123?X-Amz-Signature/part.parquet": test_find.parquet("1.00")}, {"labkey": "labsecret"})
    server.start()
    aws = tmp_path / "aws"
    aws.mkdir()
    (aws / "config").write_text(f"[profile lab]\nregion = eu-west-1\ns3 =\n    endpoint_url = {server.url}\n")
    (aws / "credentials").write_text("[lab]\naws_access_key_id = labkey\naws_secret_access_key = labsecret\n")  # noqa: S105
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "AWS_CONFIG_FILE": str(aws / "config"), "AWS_SHARED_CREDENTIALS_FILE": str(aws / "credentials"), "AWS_ENDPOINT_URL": "http://127.0.0.1:9"}
    yield server, env
    server.stop()


def command(args, extra=True):
    return [str(SCRIPT), *args] if extra else [sys.executable, "-c", NO_EXTRA, *args]


def run(args, env, *, tty=False, extra=True):
    """(exit code, stdout, stderr): through pipes, or through one pseudo-terminal per stream."""
    cmd = command(args, extra)
    if not tty:
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60)
        return r.returncode, r.stdout, r.stderr
    out, err = pty.openpty(), pty.openpty()
    for slave in (out[1], err[1]):
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 0, 0))
    p = spawn(cmd, env, out, err)
    boxes: list[list[str]] = [[], []]
    readers = [threading.Thread(target=lambda f=fd, box=box: box.append(drain(f)), daemon=True) for box, fd in zip(boxes, (out[0], err[0]), strict=True)]
    for reader in readers:
        reader.start()
    code = p.wait(timeout=60)
    for reader in readers:
        reader.join(timeout=30)
    return code, boxes[0][0], boxes[1][0]


def spawn(cmd, env, out, err) -> subprocess.Popen:
    p = subprocess.Popen(cmd, env=env, stdin=subprocess.DEVNULL, stdout=out[1], stderr=err[1], start_new_session=True)
    os.close(out[1])
    os.close(err[1])
    return p


def drain(fd) -> str:
    """Read a terminal's master until it hangs up; must run while the child is alive (a closed tty drops its output)."""
    data = b""
    while True:
        ready, _, _ = select.select([fd], [], [], 30)
        if not ready:
            break
        try:
            chunk = os.read(fd, 65536)
        except OSError:  # the child closed its terminal
            break
        if not chunk:
            break
        data += chunk
    os.close(fd)
    return data.decode("utf-8", "replace").replace("\r\n", "\n")


def steady(text: str) -> str:
    """Progress lines without their elapsed seconds, so two runs of the same operation compare equal."""
    return re.sub(r"; [0-9.]+ s", "; T s", text)


def plain(text: str) -> list[str]:
    """Terminal output without its control sequences: what a reader would have seen."""
    return [line for line in re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", text).replace("\r", "\n").split("\n") if line.strip()]


def stable(text: str, fmt: str) -> dict:
    doc = json.loads(text) if fmt == "json" else yaml.safe_load(text)
    return doc | {"generated": "", "used": doc["used"] | {"elapsed_s": 0}}


def test_pipe_carries_plain_lines_and_the_same_operation_with_or_without_the_extra(lab, capsys):
    """Plain lines without control characters on stderr; stdout is the unchanged document; the requests are the same."""
    server, env = lab
    plain, progress = run(["scan", *S3, "--format", "json"], env), run(["scan", *S3, "--format", "json", "--progress"], env)
    assert plain[0] == progress[0] == 0 and plain[2] == ""  # silent without the flag
    assert stable(plain[1], "json") == stable(progress[1], "json") and len(server.requests) == 18  # two identical listing passes of nine prefixes
    lines = progress[2].splitlines()
    assert lines[0] == "scan: start (s3)" and lines[-1].startswith("scan: complete; 9 calls") and lines[-1].endswith("11 candidate(s)")
    assert "listing level 0: 1 prefix(es); 0 hit(s); 0 calls" in lines and "listing level 1: 2 prefix(es); 1 hit(s); 1 calls" in lines and "confirming 2 marker(s); 7 calls" in lines
    assert "warning" not in progress[2] and "\x1b" not in progress[2] and "\r" not in progress[2]
    for secret in ("labsecret", "SECRET123", "X-Amz-Signature", "s3://", "/lake"):
        assert secret not in progress[2], secret  # no key, no name, no URL, not even the root
    without = run(["scan", *S3, "--format", "json", "--progress"], env, extra=False)
    assert without[0] == 0 and steady(without[2]) == steady(progress[2]) and stable(without[1], "json") == stable(progress[1], "json")

    server.rules["prefix=locked/"] = ("deny", 0)  # a denied neighbour is a warning, and the result stays a partial one
    server.objects["locked/part=1/f.parquet"] = test_find.parquet("1.00")
    mark = len(server.requests)
    code, out, err = run(["find", *S3, "--progress", "--format", "parquet", "--name", "*orders*", "--output", "json"], env)
    assert code == 3 and [c["path"] for c in json.loads(out)["matches"]] == ["silver/orders.parquet", "silver/orders/"]
    assert "warning: denied entries: 1; 4 calls" in err and err.splitlines()[-1].startswith("find: incomplete; 10 calls") and err.splitlines()[-1].endswith("2 match(es)")
    assert not err.splitlines()[-1].startswith(("scan: complete", "find: complete")) and "flagged entries" not in err.splitlines()[-1] and "\x1b" not in err and "SECRET123" not in err + out
    code, out, err = run(["scan", *S3, "--progress"], env, extra=False)  # incomplete: never a success line
    assert code == 3 and yaml.safe_load(out)["status"] == "incomplete" and err.splitlines()[-1].startswith("scan: incomplete; 10 calls")
    assert len(server.requests) == mark + 20  # two progress runs later: every one a single unfiltered pass of ten prefixes


def test_inspect_switches_to_file_progress_after_enumeration(lab, tmp_path):
    server, env = lab
    code, out, _ = run(["find", *S3, "--format", "parquet", "--inventory-out", str(tmp_path / "scan.json"), "--output", "json"], env)
    assert code == 0
    mark = len(server.requests)
    code, out, err = run(["inspect", "s3://lake/", str(tmp_path / "scan.json"), "--profile", "lab", "--allow-http", "--path", "silver/orders/", "--name", "orders", "--progress"], env)
    assert code == 0 and yaml.safe_load(out)["status"] == "verified" and len(server.gets()) == 6 and len(server.requests) - mark == 11
    lines = err.splitlines()
    assert lines[0] == "inspect: start (s3)" and "listing the way: 2 of 3; 2 calls" in lines and "enumerating level 0: 1 director(y/ies); 3 calls" in lines and "enumerating level 1: 2 director(y/ies); 3 calls" in lines
    assert "footers: 0 of 2 file(s); 5 calls" in lines and "footers: 1 of 2 file(s); 8 calls" in lines and "footers: 2 of 2 file(s); 11 calls" in lines
    assert lines[-1].startswith("inspect: verified; 11 calls") and lines[-1].endswith("2 file(s); 732 bytes")
    assert "\x1b" not in err and "silver" not in err and "labsecret" not in err + out


def test_terminal_gets_a_live_line_with_the_extra_and_plain_text_without(lab):
    """In a terminal the extra draws a live line that ends with the cursor restored; without the extra the same plain lines."""
    server, env = lab
    expected = stable(run(["scan", *S3, "--format", "json"], env)[1], "json")
    for extra in (True, False):
        mark = len(server.requests)
        code, out, err = run(["scan", *S3, "--format", "json", "--progress"], env, tty=True, extra=extra)
        assert code == 0 and stable(out, "json") == expected and len(server.requests) - mark == 9
        assert "labsecret" not in err + out
        if extra:
            assert "\x1b[" in err and plain(err)[0] != "scan: start (s3)" and "scan: start (s3)" in plain(err)  # a live line was drawing
            assert plain(err)[-1].startswith("scan: complete; 9 calls") and plain(err)[-1].endswith("11 candidate(s)")
            assert err.rfind("\x1b[?25h") > err.rfind("\x1b[?25l") and "\x1b[?25l" not in err.rsplit("scan: complete", 1)[1]  # cursor shown, nothing drawing afterwards
        else:
            assert "\x1b" not in err and err.splitlines()[0] == "scan: start (s3)" and err.splitlines()[-1].startswith("scan: complete; 9 calls") and "listing level 1: 2 prefix(es)" in err


def test_ctrl_c_ends_the_display_without_a_result(lab, tmp_path):
    """SIGINT during the first listing: exit 130, no output file, the display is closed, no success line."""
    server, env = lab
    server.rules["!GET /lake?delimiter=/&list-type=2"] = ("delay", 3.0)  # the root listing answers after three seconds
    target = tmp_path / "never.json"
    for extra in (True, False):
        out, err = pty.openpty(), pty.openpty()
        p = spawn(command(["scan", *S3, "--format", "json", "--progress", "--out", str(target)], extra), env, out, err)
        boxes: list[list[str]] = [[], []]
        readers = [threading.Thread(target=lambda f=fd, box=box: box.append(drain(f)), daemon=True) for box, fd in zip(boxes, (out[0], err[0]), strict=True)]
        for reader in readers:
            reader.start()
        time.sleep(0.8)  # the start line is out, the first listing is still waiting
        p.send_signal(signal.SIGINT)
        code = p.wait(timeout=15)
        for reader in readers:
            reader.join(timeout=30)
        stdout, stderr = boxes[0][0], boxes[1][0]
        assert code == 130 and not target.exists()
        assert stdout == "" and "scan: start (s3)" in plain(stderr) and plain(stderr)[-1] == "error: aborted"
        assert "scan: complete" not in plain(stderr) and "labsecret" not in stderr
        if extra:
            assert "\x1b[" in stderr and stderr.rfind("\x1b[?25h") > stderr.rfind("\x1b[?25l")  # the live line was closed
        else:
            assert "\x1b" not in stderr and plain(stderr)[0] == "scan: start (s3)"
    server.rules.clear()
    time.sleep(3.2)  # the abandoned listing has been answered by now; nothing of it may surface later
    assert not target.exists()
