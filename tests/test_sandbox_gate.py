"""The sandbox proof must verify the resolver IPC denials before it sends a single name lookup."""

import socket
from types import SimpleNamespace
from typing import Any

import conftest


def test_no_dns_probe_when_the_resolver_services_are_reachable(monkeypatch):
    """A weakened profile (resolver services reachable) must fail the proof without any getaddrinfo, in this process or a child."""
    monkeypatch.setenv("LAKE_DISCOVER_SANDBOX", "1")
    monkeypatch.setattr(conftest, "_outbound_restricted", lambda: True)
    monkeypatch.setattr(conftest, "_resolver_ipc_failure", lambda: "resolver service x is not denied for this process")
    lookups: list[str] = []

    def getaddrinfo(*args, **kwargs):
        lookups.append(str(args[0]))
        raise socket.gaierror

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    ok, reason = conftest._prove_sandbox()
    assert not ok and "resolver service" in reason and lookups == []


def test_a_leaked_route_is_named_before_any_lookup_or_child(monkeypatch):
    """A profile that leaves one outbound route open fails the proof at that route: no DNS query and no child process follows."""
    monkeypatch.setenv("LAKE_DISCOVER_SANDBOX", "1")
    monkeypatch.setattr(conftest, "_outbound_restricted", lambda: True)
    monkeypatch.setattr(conftest, "_resolver_ipc_failure", lambda: None)
    routes: list[tuple[str, Any]] = []
    children: list[Any] = []

    class Open:
        def close(self) -> None:
            pass

    monkeypatch.setattr(socket, "create_connection", lambda address, *args, **kwargs: (routes.append(("tcp", address[0])) or Open()))  # the loopback listener and the external route both "connect"
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: routes.append(("dns", args[0])) or [])
    monkeypatch.setattr(conftest.subprocess, "run", lambda *args, **kwargs: children.append(args) or SimpleNamespace(returncode=0))
    ok, reason = conftest._prove_sandbox()
    assert not ok and reason == "external tcp is not denied"
    assert routes == [("tcp", "127.0.0.1"), ("tcp", "1.1.1.1")] and children == []  # the loopback check, then the leak: nothing else was tried
