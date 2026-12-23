"""Offline Apache Ossie export (O1): verified findings in, one model draft out.

No storage, no decoder, no Ossie SDK: the model is built only from the findings, after
every input including names, bindings and type mappings has been validated.
"""

from __future__ import annotations

import re
from typing import Any

from lake_discover._store import NAME
from lake_discover.inspection import validate_finding

OSSIE_VERSION = "0.3.0.dev0"  # Core spec revision the model targets; no promise for other versions


def ossie_name(name: str) -> str:
    """The Ossie identifier of a column (spec 0005 N2): the Parquet name if it is an identifier, else one derived from it."""
    if NAME.fullmatch(name):
        return name
    derived = re.sub(r"[^A-Za-z0-9_]", "_", name)
    return ("c" + derived if derived[0].isdigit() else derived)[:128]


def export_ossie(findings: list[dict[str, Any]], *, model: str, unknown: str = "error") -> dict[str, Any]:
    """One dataset per verified finding, ``name = source`` the logical name; raises ValueError
    for any invalid input or conflict, so that either the whole model or nothing is produced.

    A column empty in every file read has no type (E3): ``unknown="error"`` (default) refuses the export,
    ``unknown="skip"`` leaves the column out and names it in the dataset description."""
    if unknown not in ("error", "skip"):
        raise ValueError('unknown must be "error" or "skip"')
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
        fields: list[dict[str, Any]] = []
        skipped: list[str] = []
        identifiers: set[str] = set()
        for f in finding["fields"]:
            if f.get("unknown"):  # E3: a column empty in every file read has no type to release
                if unknown == "skip":
                    skipped.append(f["name"])
                    continue
                raise ValueError(f"column {f['name']!r} of dataset {finding['name']!r} is empty in every file read: its type is undetermined; nothing is exported")
            identifier = ossie_name(f["name"])
            if identifier.lower() in identifiers:  # two Parquet names may derive the same identifier; nothing is renamed silently
                raise ValueError(f"two fields of dataset {finding['name']!r} derive the same Ossie name; nothing is exported")
            identifiers.add(identifier.lower())
            quoted = '"' + f["name"].replace('"', '""') + '"'  # the identifier, nothing else
            field: dict[str, Any] = {"name": identifier, "expression": {"sql": quoted}, "datatype": f["datatype"]}
            if f.get("widened"):  # W4: the cast is the bridge for a reader of the mixed files, and the description says so
                sources = next(w["from"] for w in finding["widened"] if w["column"] == f["name"])
                field["expression"] = {"sql": f"CAST({quoted} AS VARCHAR)"}
                field["description"] = f"Widened to STRING: the files hold {', '.join(sources)} and STRING in this column; the values are cast to text."
            fields.append(field)
        if not fields:
            raise ValueError(f"dataset {finding['name']!r} has no column with a type; nothing is exported")
        dataset: dict[str, Any] = {"name": finding["name"], "source": finding["name"], "fields": fields}
        if skipped:
            dataset["description"] = f"Left out, empty in every file read (type undetermined): {', '.join(skipped)}."
        datasets.append(dataset)
    return {"version": OSSIE_VERSION, "name": model, "datasets": datasets}
