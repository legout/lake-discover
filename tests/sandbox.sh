#!/bin/sh
# Run a command, normally the test suite, with every outbound network connection denied except
# loopback (DNS included, inherited by child processes). macOS seatbelt only: elsewhere, or without
# this wrapper, tests marked "network" skip themselves after tests/conftest.py fails to prove the sandbox.
#
#   tests/sandbox.sh .venv/bin/python -m pytest -q
exec /usr/bin/sandbox-exec -f "$(dirname "$0")/sandbox.sb" /usr/bin/env LAKE_DISCOVER_SANDBOX=1 "$@"
