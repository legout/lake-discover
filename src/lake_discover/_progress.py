"""Progress events for the CLI (R1): phases and counters only, never a name, URL, key or exception.

Nothing is emitted unless a reporter is installed for the current context; the library stays silent
and no storage call is added. ``rich`` is imported only here, and only for a terminal that asked for it.
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

Reporter = Callable[[str, dict[str, Any]], None]
_listener: ContextVar[Reporter | None] = ContextVar("lake_discover_progress", default=None)

PHRASES = {
    "listing": lambda c: f"listing level {c['level']}: {c['prefixes']} prefix(es); {c['hits']} hit(s)",
    "confirming": lambda c: f"confirming {c['markers']} marker(s)",
    "enumerating": lambda c: f"enumerating level {c['level']}: {c['directories']} director(y/ies)",
    "way": lambda c: f"listing the way: {c['step']} of {c['total']}",
    "files": lambda c: f"footers: 0 of {c['total']} file(s)",
    "checked": lambda c: f"footers: {c['done']} of {c['total']} file(s)",
    "log": lambda c: f"Delta log: version {c['version']}, {c['objects']} log object(s) to read",
    "table": lambda c: f"Iceberg snapshot {c['snapshot']}: {c['manifests']} manifest(s) to read",
    "catalog": lambda c: f"DuckLake catalog: snapshot {c['snapshot']}, {c['tables']} table(s)",
}


@contextmanager
def reporting(reporter: Reporter) -> Iterator[None]:
    token = _listener.set(reporter)
    try:
        yield
    finally:
        _listener.reset(token)


def emit(phase: str, **counters: Any) -> None:
    """One progress event: ``phase`` is a fixed word and ``counters`` holds numbers or status names only."""
    reporter = _listener.get()
    if reporter is not None:
        reporter(phase, counters)


class Progress:
    """stderr-only progress of one CLI command.

    A terminal with the optional ``rich`` extra gets one live line; a pipe, or a missing extra, gets
    plain lines without control characters. Only phases, counters and status names are shown.
    """

    def __init__(self, command: str, stream: Any = None):
        self.command = command
        self.stream = stream if stream is not None else sys.stderr
        self.bar, self.task = None, None
        self.flagged: dict[str, int] = {}
        if self.stream.isatty():
            try:
                from rich.console import Console
                from rich.progress import (
                    BarColumn,
                    MofNCompleteColumn,
                    SpinnerColumn,
                    TextColumn,
                    TimeElapsedColumn,
                )
                from rich.progress import Progress as Live
            except ImportError:
                return
            self.bar = Live(
                SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), MofNCompleteColumn(),
                TextColumn("[dim]{task.fields[note]}"), TimeElapsedColumn(), console=Console(file=self.stream), transient=True,
            )
            self.task = self.bar.add_task("", total=None, note="")

    def _line(self, text: str) -> None:
        if self.bar is not None:
            self.bar.console.print(text, markup=False, highlight=False)
        else:
            self.stream.write(text + "\n")
            self.stream.flush()

    def start(self, store: str) -> None:
        if self.bar is not None:
            self.bar.start()
        self._line(f"{self.command}: start ({store})")

    def __call__(self, phase: str, counters: dict[str, Any]) -> None:
        if phase == "warning":  # a flagged candidate: its status name and a running tally, never its path
            status = counters["status"]
            self.flagged[status] = self.flagged.get(status, 0) + 1
            self._line(f"warning: {status} entries: {self.flagged[status]}; {counters['calls']} calls")
            return
        text = PHRASES[phase](counters)
        if self.bar is not None and self.task is not None:
            self.bar.update(self.task, description=text, total=counters.get("total"), completed=counters.get("done") or 0, note=f"{counters['calls']} calls")
        else:
            self.stream.write(f"{text}; {counters['calls']} calls\n")
            self.stream.flush()

    def finish(self, summary: str) -> None:
        """The real status with counters; a partial result is never shown as a success."""
        self.close()
        self._line(f"{self.command}: {summary}")

    def close(self) -> None:
        if self.bar is not None:
            self.bar.stop()
