"""Offline Apache Ossie export (O1): verified findings in, one model draft out.

No storage, no decoder, no Ossie SDK: the model is built only from the findings, after
every input including names, bindings and type mappings has been validated.
"""

from __future__ import annotations

import fnmatch
import re
from typing import Any

from lake_discover._store import NAME
from lake_discover.inspection import same_type, type_pair, validate_finding

OSSIE_VERSION = "0.3.0.dev0"  # Core spec revision the model targets; no promise for other versions


def ossie_name(name: str) -> str:
    """The Ossie identifier of a column (spec 0005 N2): the Parquet name if it is an identifier, else one derived from it."""
    if NAME.fullmatch(name):
        return name
    derived = re.sub(r"[^A-Za-z0-9_]", "_", name)
    return ("c" + derived if derived[0].isdigit() else derived)[:128]


GLOB_CHARACTERS = "*?[]\\"  # what DuckDB's glob reads as a pattern (and the backslash, which it does not read like the check did)


def _glob_free(text: str, what: str, name: str, store: str) -> None:
    if any(c in text for c in GLOB_CHARACTERS) or (store == "s3" and "#" in text):
        raise ValueError(f"cannot bind dataset {name!r}: its {what} holds a character that DuckDB reads as a glob (or, in S3, as a query); nothing is exported")


def bound_source(finding: dict[str, Any]) -> str:
    """0009 B2/B3/B4: ``read_parquet('<root>/<path>/<glob>')`` for a Parquet group or file of a local path or an S3 prefix,
    or ``ValueError`` when the files the finding names are not exactly what DuckDB would read from it. Only the root and
    the path stand in it, never a connection (B4)."""
    name, kind, store = finding["name"], finding["kind"], finding["connection"]["store"]
    if kind not in ("file", "parquet-group"):
        raise ValueError(f"cannot bind dataset {name!r}: it is a {kind} dataset, and --bind binds only a Parquet file or a Parquet group; nothing is exported")
    if store not in ("file", "s3"):
        raise ValueError(f"cannot bind dataset {name!r}: --bind writes only a local path or s3://bucket/prefix as the root; nothing is exported")
    root, path = finding["root"], finding["path"]
    _glob_free(root, "root", name, store)
    _glob_free(path, "path", name, store)
    base = root.rstrip("/") + "/"
    if kind == "file":
        return "read_parquet('" + (base + path).replace("'", "''") + "')"
    if "selection" not in finding:
        raise ValueError(f"cannot bind dataset {name!r}: the finding does not record its selection (it is from before 0.5.0); inspect it again; nothing is exported")
    glob = finding["selection"] or "*.parquet"
    if "/" in glob or "**" in glob or any(c in glob for c in "[]\\") or (store == "s3" and any(c in glob for c in "?#")):
        raise ValueError(f"cannot bind dataset {name!r}: the glob {glob!r} is not read by DuckDB as the check read it (only * and ? in a file name; in S3 no ?); nothing is exported")
    stray = [f for f in finding["files"] if not fnmatch.fnmatchcase(f.rsplit("/", 1)[-1], glob) or "\\" in f]
    if stray:
        raise ValueError(f"cannot bind dataset {name!r}: a file of the finding does not match the glob {glob!r} as DuckDB reads it (letter case, a backslash in the name); nothing is exported")
    return "read_parquet('" + (base + ("" if path == "." else path) + glob).replace("'", "''") + "')"


def _lossless(finding: dict[str, Any], f: dict[str, Any]) -> None:
    """0009 B3: DuckDB reads the files of a column under one type. An empty file of another type than a column that is not a
    string could change what the values read as (a large INT64 beside an empty DOUBLE becomes a DOUBLE), so it is refused;
    beside a string column an empty file of any type changes nothing. An older finding does not say what its empty files are."""
    if not f.get("empty_in") or f["datatype"] == "String":
        return
    if "empty_types" not in f:
        raise ValueError(f"cannot bind column {f['name']!r} of dataset {finding['name']!r}: it is empty in some files and the finding does not record their types (inspect it again); nothing is exported")
    own = (f["physical"], f["logical"])
    if not all(same_type(type_pair(t), own) for t in f["empty_types"]):
        raise ValueError(f"cannot bind column {f['name']!r} of dataset {finding['name']!r}: a file where it is empty has another type than the column, and DuckDB would read the values as that type; nothing is exported")


def export_ossie(findings: list[dict[str, Any]], *, model: str, unknown: str = "error", bind: bool = False) -> dict[str, Any]:
    """One dataset per verified finding, ``name = source`` the logical name; raises ValueError
    for any invalid input or conflict, so that either the whole model or nothing is produced.

    A column empty in every file read has no type (E3): ``unknown="error"`` (default) refuses the export,
    ``unknown="skip"`` leaves the column out and names it in the dataset description.

    ``bind=True`` (0009 B1) writes ``source`` as ``read_parquet('<root>/<path>/<glob>')`` for a Parquet group or file of a
    local path or an S3 prefix, and refuses anything else (B3): the model then names the root. Without it ``source`` is the
    logical name and the output is what it always was."""
    if unknown not in ("error", "skip"):
        raise ValueError('unknown must be "error" or "skip"')
    if type(bind) is not bool:
        raise ValueError("bind must be true or false")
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
            if bind:
                _lossless(finding, f)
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
        dataset: dict[str, Any] = {"name": finding["name"], "source": bound_source(finding) if bind else finding["name"], "fields": fields}
        if skipped:
            dataset["description"] = f"Left out, empty in every file read (type undetermined): {', '.join(skipped)}."
        datasets.append(dataset)
    return {"version": OSSIE_VERSION, "name": model, "datasets": datasets}
