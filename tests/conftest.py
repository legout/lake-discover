"""Every test runs without ambient AWS state, and network tests only under a proven sandbox.

AWS_* variables are removed and AWS files pinned to empty temporary paths (the real ~/.aws is never
read). AWS_ENDPOINT_URL points at a dead loopback port so that an endpoint the product did not resolve
explicitly is refused before any request; that sentinel is a second line only. Tests marked
``network`` (loopback servers, the console script) require the kernel to deny all other outbound
traffic, DNS included, inherited by child processes: ``tests/sandbox.sh`` provides that on macOS and
``conftest`` proves it before such a test runs, without sending a packet when it cannot.
"""

import ctypes
import os
import socket
import subprocess
import sys
import textwrap

import pytest
from loops3 import LoopS3, parquet


@pytest.fixture(autouse=True)
def isolated_aws(monkeypatch, tmp_path_factory):
    for name in list(os.environ):
        if name.startswith(("AWS_", "AZURE_", "GOOGLE_")):
            monkeypatch.delenv(name, raising=False)
    home = tmp_path_factory.mktemp("aws-home")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(home / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(home / "credentials"))
    # fail closed: a run whose endpoint is not resolved explicitly is refused before any request
    # (tests delete this when they need to exercise the rule itself)
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9")


def _outbound_restricted() -> bool:
    """Passive: does the kernel restrict this process's outbound network? (macOS seatbelt; no packet is sent)"""
    if sys.platform != "darwin":
        return False
    try:
        lib = ctypes.CDLL("/usr/lib/system/libsystem_sandbox.dylib")
        lib.sandbox_check.restype = ctypes.c_int
        lib.sandbox_check.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_void_p]
    except OSError:
        return False
    return lib.sandbox_check(os.getpid(), b"network-outbound", 0, None) == 1


RESOLVER_SERVICES = ("com.apple.mDNSResponder", "com.apple.mDNSResponder.dnsproxy", "com.apple.system.opendirectoryd.libinfo")
# bootstrap_look_up must answer BOOTSTRAP_NOT_PRIVILEGED (1100) with no port, in this process and in a child
SERVICE_PROBE = (
    "import ctypes,sys\nlib=ctypes.CDLL('/usr/lib/libSystem.B.dylib')\nport=ctypes.c_uint.in_dll(lib,'bootstrap_port').value\n"
    "assert port\nfor n in sys.argv[1:]:\n    d=ctypes.c_uint()\n    rc=lib.bootstrap_look_up(port,n.encode(),ctypes.byref(d))\n    print(n,rc,d.value)\n"
)


def _resolver_ipc_failure() -> str | None:
    """Mach lookups only, no name resolution: why the resolver services are reachable from this process or a child, else None."""
    system = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
    port = ctypes.c_uint.in_dll(system, "bootstrap_port").value
    for name in RESOLVER_SERVICES:  # a failed lookup of one name is not proof (it may only be unknown): 1100 is
        destination = ctypes.c_uint()
        if not port or system.bootstrap_look_up(port, name.encode(), ctypes.byref(destination)) != 1100 or destination.value:
            return f"resolver service {name} is not denied for this process"
    try:
        out = subprocess.run([sys.executable, "-c", SERVICE_PROBE, *RESOLVER_SERVICES], check=True, capture_output=True, text=True, timeout=15).stdout
    except (OSError, subprocess.SubprocessError):
        return "the child's resolver service probe failed"
    if not all(f"{name} 1100 0" in out for name in RESOLVER_SERVICES):
        return "a child process can look up a resolver service"
    return None


# a child reports success (exit code 0) only when its connection or lookup went through
CHILD_TCP = "import socket, sys\nsocket.create_connection((sys.argv[1], 443), timeout=3).close()\n"
CHILD_DNS = "import socket, sys\nsocket.getaddrinfo(sys.argv[1], 443)\n"


def _prove_sandbox() -> tuple[bool, str]:
    """Active proof, attempted only once outbound is already restricted, so nothing leaves without the profile.

    Order matters: the resolver IPC denials of this process and of a child are verified before the first name
    lookup, so a profile that leaves the resolver reachable never causes a DNS query; the loopback check comes
    next, then IPv4, IPv6 and DNS in this process and in a child process, each attempt on its own.
    """
    if os.environ.get("LAKE_DISCOVER_SANDBOX") != "1":
        return False, "not started through tests/sandbox.sh"
    if not _outbound_restricted():
        return False, "outbound network is not restricted for this process"
    if failure := _resolver_ipc_failure():
        return False, failure
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]
    try:
        socket.create_connection(("127.0.0.1", port), timeout=3).close()
    except OSError as e:
        return False, f"loopback is unreachable under the profile ({type(e).__name__})"
    finally:
        server.close()

    def denied(attempt) -> bool:
        try:
            attempt()
        except (OSError, subprocess.CalledProcessError):  # PermissionError, gaierror, a failing child: the denial is the proof
            return True
        return False

    def child(code: str, host: str) -> None:
        # a child process tries one route; a connection or lookup that goes through ends it with exit code 0
        subprocess.run([sys.executable, "-c", code, host], check=True, capture_output=True, timeout=15)

    for label, attempt in (
        ("external tcp", lambda: socket.create_connection(("1.1.1.1", 443), timeout=3).close()),
        ("ipv6 tcp", lambda: socket.create_connection(("2606:4700:4700::1111", 443), timeout=3).close()),
        ("dns", lambda: socket.getaddrinfo("s3.eu-west-1.amazonaws.com", 443)),
        ("external tcp in a child", lambda: child(CHILD_TCP, "1.1.1.1")),
        ("ipv6 tcp in a child", lambda: child(CHILD_TCP, "2606:4700:4700::1111")),
        ("dns in a child", lambda: child(CHILD_DNS, "example.com")),
    ):
        if not denied(attempt):
            return False, f"{label} is not denied"
    return True, "outbound denied (tcp, ipv6, dns, in this process and in child processes; resolver services), loopback allowed"


_proof: tuple[bool, str] | None = None


def pytest_configure(config) -> None:
    config.addinivalue_line("markers", "network: loopback servers and the console script; runs only under a proven sandbox (tests/sandbox.sh)")
    global _proof
    _proof = None


def pytest_collection_modifyitems(config, items) -> None:
    global _proof
    network = [item for item in items if item.get_closest_marker("network")]
    if not network:
        return
    if _proof is None:
        _proof = _prove_sandbox()
    if not _proof[0]:
        for item in network:
            item.add_marker(pytest.mark.skip(reason=f"network test without a proven sandbox: {_proof[1]}"))


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    """(endpoints by name, work dir): a services section, an invalid SDK setting and a failing renewal."""
    servers = {name: LoopS3({}, {"labkey": "labsecret", "rotkey": "rotsecret"}) for name in ("a", "b", "probe")}
    servers["a"].objects = {"finance/actual.parquet": parquet("10.00"), "sales/year=2025/a.parquet": parquet("20.00"), "sales/year=2026/b.parquet": parquet("30.00")}
    servers["b"].objects = dict(servers["a"].objects)
    for server in servers.values():
        server.start()
    a, b, probe = (servers[n].url for n in ("a", "b", "probe"))
    script = tmp_path / "process.py"
    script.write_text(
        textwrap.dedent(
            """
            import datetime, json, pathlib, sys
            state = pathlib.Path(sys.argv[1])
            n = int(state.read_text()) if state.exists() else 0
            state.write_text(str(n + 1))
            if n >= 1:  # the renewal fails after the first one-second credential expired
                sys.stderr.write("SECRET-PROCESS-OUTPUT\\n")
                sys.exit(1)
            expiry = (datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=1)).isoformat()
            print(json.dumps({"Version": 1, "AccessKeyId": "rotkey", "SecretAccessKey": "rotsecret", "SessionToken": f"tok{n}", "Expiration": expiry}))
            """
        )
    )
    aws = tmp_path / "aws"
    aws.mkdir()
    (aws / "config").write_text(
        textwrap.dedent(
            f"""
            [profile lab]
            region = eu-west-1
            s3 =
                endpoint_url = {a}

            [services shared]
            s3 =
                endpoint_url = {a}
            endpoint_url = {b}

            [services globonly]
            endpoint_url = {b}

            [profile svc]
            services = shared

            [profile svc-override]
            services = shared
            endpoint_url = {b}

            [profile svc-global]
            services = globonly

            [profile badcfg]
            endpoint_url = {a}
            metadata_service_timeout = abc

            [profile renew]
            endpoint_url = {a}
            credential_process = {sys.executable} {script} {tmp_path / "state"}
            """
        )
    )
    keys = "[{}]\naws_access_key_id = labkey\naws_secret_access_key = labsecret\n\n"  # noqa: S105
    (aws / "credentials").write_text("".join(keys.format(p) for p in ("lab", "svc", "svc-override", "svc-global")))
    for name, value in (
        ("HOME", str(tmp_path)), ("AWS_CONFIG_FILE", str(aws / "config")), ("AWS_SHARED_CREDENTIALS_FILE", str(aws / "credentials")),
        ("AWS_EC2_METADATA_DISABLED", "true"), ("AWS_ENDPOINT_URL_STS", probe), ("AWS_EC2_METADATA_SERVICE_ENDPOINT", f"{probe}/latest"),
    ):
        monkeypatch.setenv(name, value)
    return servers, tmp_path
