"""Offline Apache Ossie export (O1): verified findings in, one model draft out.

No storage, no decoder, no Ossie SDK: the model is built only from the findings, after
every input including names, bindings and type mappings has been validated.
"""

from __future__ import annotations

from typing import Any

from lake_discover._store import NAME
from lake_discover.inspection import validate_finding

OSSIE_VERSION = "0.3.0.dev0"  # Core spec revision the model targets; no promise for other versions


def export_ossie(findings: list[dict[str, Any]], *, model: str) -> dict[str, Any]:
    """One dataset per verified finding, ``name = source`` the logical name; raises ValueError
    for any invalid input or conflict, so that either the whole model or nothing is produced."""
    if not isinstance(model, str) or not NAME.fullmatch(model):
        raise ValueError("model name must match [A-Za-z_][A-Za-z0-9_]{0,127}")
    if not isinstance(findings, list) or not findings:
        raise ValueError("at least one finding is required")
    datasets: list[dict[str, Any]] = []
    used: set[str] = set()
    for finding in findings:
        validate_finding(finding)
        if finding["status"] != "verified":
            raise ValueError(f"finding {finding['name']!r} is {finding['status']}, not verified; nothing is exported")
        if finding["name"].lower() in used:  # dataset names are unique ignoring case; no silent renaming
            raise ValueError(f"dataset name {finding['name']!r} is given more than once")
        used.add(finding["name"].lower())
        datasets.append(
            {
                "name": finding["name"],
                "source": finding["name"],
                "fields": [
                    {"name": f["name"], "expression": {"sql": f'"{f["name"]}"'}, "datatype": f["datatype"]}
                    for f in finding["fields"]
                ],
            }
        )
    return {"version": OSSIE_VERSION, "name": model, "datasets": datasets}
