"""Shared test helper: route the public inspect() through a store that records every storage call."""

from typing import Any

from lake_discover import inspection, inventory


class Recording:
    """Delegates to a real store and records every async storage call by name and arguments."""

    def __init__(self, inner, *, mutate=None):
        self.inner, self.calls, self.mutate = inner, [], mutate

    def __getattr__(self, name):
        attr = getattr(self.inner, name)
        if not name.endswith("_async"):
            return attr

        async def call(*args, **kwargs):
            self.calls.append((name, *args, kwargs))
            if self.mutate:
                return await self.mutate(name, args, kwargs, attr)
            return await attr(*args, **kwargs)

        return call

    def listed(self) -> list[str]:
        return [c[1] for c in self.calls if c[0] == "list_with_delimiter_async"]

    def ranges(self) -> list[tuple[str, int, int]]:
        out = []
        for c in self.calls:
            if c[0] == "get_range_async":
                out.append((c[1], c[2]["start"], c[2]["end"]))
            elif c[0] == "get_async" and (c[2].get("options") or {}).get("range"):
                out.append((c[1], *c[2]["options"]["range"]))
        return out


def recording_root(root, monkeypatch, *, mutate=None) -> Recording:
    """Make inspect() of ``root`` open a Recording store instead of the real one."""
    spec = inventory.plan_root(str(root), endpoint_url=None, allow_http=False, connection_ref=None)
    recording = Recording(spec.open(), mutate=mutate)
    spec.open = lambda: recording
    monkeypatch.setattr(inspection, "plan_root", lambda *a, **k: spec)
    return recording


async def run(root, monkeypatch, inv, path, *, mutate=None, name="actual", **options) -> tuple[dict[str, Any], Recording]:
    recording = recording_root(root, monkeypatch, mutate=mutate)
    finding = await inspection.inspect(str(root), inv, path=path, name=name, **options)
    return finding, recording
