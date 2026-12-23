"""Inventory v1 (`scan`): bounded breadth-first delimiter listing below one root (S1–S4).

Classification uses names only. Each successfully listed prefix yields one entry; direct
files of ``file-group`` and ``mixed`` prefixes become separate ``file`` entries so that
every file is an individually selectable candidate with a path relative to the root. The
exception is a pure Parquet group (two or more direct files, all Parquet): it carries
``format: parquet`` and names its families (G2); the files of a family are no candidates (G1).
"""

from __future__ import annotations

import datetime as dt
import fnmatch
import math
import re
from pathlib import Path
from typing import Any, cast

from lake_discover import _ducklake
from lake_discover._progress import emit
from lake_discover._store import (
    DEFAULT_MAX_METADATA_BYTES,
    FLAGGED,
    LIMITS,
    PLAIN_NAME,
    REF_NAME,
    Budget,
    BudgetExhausted,
    OperationFailed,
    lsd,
    parse_endpoint,
    parse_root,
    plan_root,
    pooled,
    representable,
    safe_path,
    validate_budget,
)
from lake_discover.documents import exact_keys, expect, string_list

PAGE_SIZE = 1000  # S3 server page; one delimiter call costs ceil(children / PAGE_SIZE) HTTP requests
MARKER_DIRS = {"_delta_log/": "delta", "metadata/": "iceberg"}
SIDECARS = frozenset({"_metadata", "_common_metadata", "_file_metadata"})
DELTA_COMMIT = re.compile(r"^[0-9]{20}\.json$")  # legacy 10-digit commit names are a known limit
ICEBERG_META = re.compile(r"\.metadata\.json$")
HIVE_SEGMENT = re.compile(r"^[^/=]+=[^/=]+$")  # exactly one '=' and two non-empty parts
NUMERIC = re.compile(r"^[0-9]+(-[0-9]+)*$")
UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
DIGITS = re.compile(r"[0-9]+")
DUCKLAKE_FILE = re.compile(rf"ducklake-{UUID.pattern}(?:-delete)?\.parquet")  # D1: a data or delete file of a DuckLake table, named as its specification writes it; similar names do not count
FAMILIES_SHOWN = 10  # families named in the evidence of a group; the rest is counted
FAMILY_LINE = re.compile(r"name family ([^:]+): ([0-9]+) files, first ")  # matched at the line start; the names in it are plain or withheld
FURTHER_LINE = re.compile(r"further name families: ([0-9]+), files: [0-9]+$")
WITHHELD = "<name withheld>"
TABLE_KINDS = ("conflict", "delta", "iceberg", "ducklake-marker")  # a table format is evidenced at this level: nothing below is a loose file
KINDS = (
    "conflict", "delta", "delta-marker", "iceberg", "iceberg-marker", "ducklake-marker",
    "hive", "numeric", "file-group", "mixed", "unknown", "empty", "file",
)
STATUSES = ("candidate", "blocked", "uncertain", *FLAGGED)
INVENTORY_KEYS = (
    "version", "type", "generated", "root", "connection", "status", "reason",
    "listing_only", "budget", "used", "unvisited", "candidates",
)


def is_ducklake_file(name: str) -> bool:
    """D1: is this file name ``ducklake-<uuid>.parquet`` or ``ducklake-<uuid>-delete.parquet`` in full?"""
    return DUCKLAKE_FILE.fullmatch(name) is not None


def classify(objs: list[str], dirs: list[str]) -> tuple[str, str, list[str], str | None, list[str], bool]:
    """Classify one prefix from its children (S1, top-down): (kind, status, evidence, marker, keys, expand).

    ``dirs`` are ``sub/`` names. A Delta or Iceberg hint stops the prefix; two hints at one level are a
    conflict that needs no confirmation, and a direct ``*.metadata.json`` makes listing ``metadata/``
    redundant. A single marker directory is confirmed by listing only that directory. A DuckLake data
    file name (D1) is a hint of the same rank: the folder is a table boundary without descendants, and
    beside a Delta or Iceberg hint it is a conflict.
    """
    delta = "_delta_log/" in dirs
    direct = [n for n in objs if ICEBERG_META.search(n)]
    folder = "metadata/" in dirs
    lake = [n for n in objs if is_ducklake_file(n)]
    if (delta and (direct or folder)) or (lake and (delta or direct or folder)):
        hints = " and ".join((["_delta_log/"] if delta else []) + (["*.metadata.json"] if direct else []) + (["metadata/"] if folder else []) + (["DuckLake data file names"] if lake else []))
        return "conflict", "blocked", [f"{'Table format hints' if lake else 'Delta and Iceberg hints'} at this level: {hints}"], None, [], False
    if delta:
        return "delta", "candidate", ["marker directory _delta_log/"], "_delta_log/", [], False
    if direct:
        return "iceberg", "candidate", [f"*.metadata.json at this level: {len(direct)}"], None, [], False
    if folder:
        return "iceberg", "candidate", ["marker directory metadata/"], "metadata/", [], False
    if lake:
        return "ducklake-marker", "uncertain", [f"DuckLake data file names: {len(lake)}; the files of a table of a catalog, not loose files: read the table through its catalog (--as ducklake --catalog FILE)"], None, [], False
    sidecars = sorted(n for n in objs if n in SIDECARS)
    data = [n for n in objs if n not in SIDECARS]
    if sidecars and dirs and not data:
        kind, status, evidence, marker, keys, expand = classify([], dirs)
        if kind == "hive":
            return kind, status, evidence + [f"sidecars: {', '.join(sidecars)}"], marker, keys, expand
    names = [d[:-1] for d in dirs]
    if dirs and not objs:
        if all(HIVE_SEGMENT.fullmatch(n) for n in names):
            keys = sorted({n.split("=")[0] for n in names})
            if len(names) == 1:
                return "hive", "uncertain", ["1 key=value child; too few children to test agreement"], None, keys, False
            if len(keys) == 1:
                return "hive", "candidate", [f"key=value children: {len(names)}, keys {keys}; deeper levels not inspected"], None, keys, False
            return "mixed", "candidate", [f"key=value children with different keys {keys}"], None, [], True
        if all(NUMERIC.fullmatch(n) for n in names):
            return "numeric", "uncertain", [f"numeric children: {len(names)}; partition names unknown"], None, [], False
        hive = [n for n in names if HIVE_SEGMENT.fullmatch(n)]
        if hive:
            return "mixed", "candidate", [f"key=value children: {len(hive)}, beside other directories: {len(names) - len(hive)}"], None, [], True
        return "unknown", "candidate", [f"child directories: {len(names)}"], None, [], True
    if objs and not dirs:
        return "file-group", "candidate", [f"files: {len(objs)}; whether they belong together is not visible from names"], None, [], False
    if objs and dirs:
        return "mixed", "candidate", [f"files: {len(objs)}, beside directories: {len(dirs)}"], None, [], True
    return "empty", "uncertain", ["no objects and no directories; empty or non-existent, a listing cannot tell"], None, [], False


def base_name(name: str) -> str:
    """The name family key of one file (G2): no extension, UUIDs as ``<uuid>``, then every digit run as ``#``; case stays."""
    stem = name.rsplit(".", 1)[0] if "." in name else name
    return DIGITS.sub("#", UUID.sub("<uuid>", stem))


def is_parquet(name: str) -> bool:
    return name.lower().endswith(".parquet")


def name_families(names: list[str]) -> list[tuple[str, int, str]]:
    """(base name, files, first name in path order) of every family with at least two files: largest first, then by base name."""
    members: dict[str, list[str]] = {}
    for name in sorted(names):
        members.setdefault(base_name(name), []).append(name)
    families = [(base, len(found), found[0]) for base, found in members.items() if len(found) >= 2]
    return sorted(families, key=lambda f: (-f[1], f[0]))


def shown(name: str) -> str:
    """A name in the evidence only within the plain alphabet (S3)."""
    return name if PLAIN_NAME.fullmatch(name) else WITHHELD


def family_evidence(families: list[tuple[str, int, str]]) -> list[str]:
    # the base name is shown only when the unchanged name of its first example is plain: a literal # or <uuid>
    # in that name is a character outside the alphabet, not one of our marks
    lines = [f"name family {base if PLAIN_NAME.fullmatch(first) else WITHHELD}: {count} files, first {shown(first)}" for base, count, first in families[:FAMILIES_SHOWN]]
    rest = families[FAMILIES_SHOWN:]
    if rest:
        lines.append(f"further name families: {len(rest)}, files: {sum(count for _, count, _ in rest)}")
    return lines


def family_fields(families: list[tuple[str, int, str]]) -> list[dict[str, Any]]:
    """S1: the families of the evidence as structure, the same ten and the same withholding: ``[{pattern, count, first}]``."""
    return [
        {"pattern": base if PLAIN_NAME.fullmatch(first) else WITHHELD, "count": count, "first": shown(first)}
        for base, count, first in families[:FAMILIES_SHOWN]
    ]


def group_summary(candidate: dict[str, Any]) -> str | None:
    """Files and families of a marked group for the table, read back from its own fields; None for any other candidate."""
    if candidate["kind"] != "file-group" or candidate.get("format") != "parquet" or "children" not in candidate:
        return None
    named = [m for line in candidate["evidence"] if (m := FAMILY_LINE.match(line))]
    further = next((int(m[1]) for line in candidate["evidence"] if (m := FURTHER_LINE.match(line))), 0)
    summary = f"{candidate['children']} files"
    if not named:
        return summary
    listed = ", ".join(f"{m[1]} ({m[2]})" for m in named) + (f", +{further} more" if further else "")
    total = len(named) + further
    return f"{summary}; {total} {'family' if total == 1 else 'families'}: {listed}"


def file_entry(prefix: str, name: str) -> dict[str, Any]:
    """One direct file as its own candidate; the extension is a hint, not a content check."""
    if is_parquet(name):
        fmt, evidence = "parquet", ".parquet"
    else:
        fmt, evidence = "unknown", f".{name.rsplit('.', 1)[-1]}" if "." in name else "no extension"
    return {"path": prefix + name, "kind": "file", "format": fmt, "status": "candidate", "evidence": [evidence]}


async def _confirm(store: Any, item: tuple[str, str, int, str, dict[str, Any]], budget: Budget, max_depth: int, local: Path | None) -> list[str]:
    """Confirm one marker directory by listing only it; returns root-relative prefixes left unvisited.

    ``item`` is (store prefix, root-relative prefix, depth, marker directory, entry); one of at most
    ``concurrency`` such confirmations runs at a time, admitted in path order after the level's listings.
    """
    prefix, rel, depth, marker, entry = item
    incomplete = entry["status"] == "incomplete"  # the parent listing already dropped a child: no confirmation may overwrite that
    target = prefix + marker
    if depth + 1 > max_depth:
        entry["status"] = "incomplete"
        entry["evidence"].append(f"depth budget {max_depth} reached before {marker} could be inspected")
        return [rel + marker]
    try:
        objs, dirs = await budget.run(lsd, store, target)
    except BudgetExhausted as e:
        budget.stop = budget.stop or str(e)
        entry["status"] = "incomplete"
        entry["evidence"].append(f"budget exhausted before {marker} could be inspected")
        return [rel + marker]
    except OperationFailed as e:
        entry["status"] = e.status
        if e.http_status:
            entry["http_status"] = e.http_status
        entry["evidence"].append(f"{marker} could not be listed: {e.message}")
        return []
    kept, _, dropped = representable(objs, dirs, target, local)
    names = [o["name"] for o in kept]
    if entry["kind"] == "delta":
        commits = sorted(n for n in names if DELTA_COMMIT.fullmatch(n))
        if commits:
            entry["evidence"].append(f"commit files in {marker}: {len(commits)}, newest {commits[-1]}")
        else:
            entry.update(kind="delta-marker", status="blocked")
            entry["evidence"].append(
                f"no commit file in {marker}, other entries: {len(names)}; damaged or in progress, no raw-file fallback"
            )
    else:
        metas = [n for n in names if ICEBERG_META.search(n)]
        if metas:
            entry["evidence"].append(f"*.metadata.json in {marker}: {len(metas)}")
        else:
            entry.update(kind="iceberg-marker", status="uncertain")
            entry["evidence"].append(
                f"{marker} without *.metadata.json, other entries: {len(names)}; the directory alone is no proof"
            )
    if dropped or incomplete:  # a hidden child could be the missing commit or metadata file: never blocked/uncertain/candidate
        entry["status"] = "incomplete"
    if dropped:
        entry["evidence"].append(f"{dropped} child name(s) in {marker} not safely representable or symlink(s) not followed; this prefix is incomplete")
    return []


async def _list_prefix(
    store: Any, base: str, prefix: str, depth: int, budget: Budget, max_depth: int, local: Path | None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], list[tuple[str, int]], list[str], str | None]:
    """List one prefix → (entry or None when unvisited, file entries, next prefixes, skipped, marker).

    ``prefix`` addresses the store, ``base`` is the scan root inside it; reported paths are relative to ``base``.
    """
    rel = prefix[len(base) :]
    try:
        objs, dirs = await budget.run(lsd, store, prefix)
    except BudgetExhausted as e:
        budget.stop = budget.stop or str(e)
        return None, [], [], [rel or "."], None
    except OperationFailed as e:
        entry: dict[str, Any] = {
            "path": rel or ".", "kind": "unknown", "status": e.status,
            "evidence": [f"listing failed; not an empty prefix: {e.message}"],
        }
        if e.http_status:
            entry["http_status"] = e.http_status
        return entry, [], [], [], None
    objs, dirs, dropped = representable(objs, dirs, prefix, local)
    children = len(objs) + len(dirs) + dropped
    kind, status, evidence, marker, keys, expand = classify([o["name"] for o in objs], dirs)
    entry = {"path": rel or ".", "kind": kind, "status": status, "children": children}
    if keys:
        entry["partition_keys"] = keys
    names = [o["name"] for o in objs]
    pure = kind == "file-group" and not dropped and len(names) >= 2 and all(is_parquet(n) for n in names)  # a hidden child could be a foreign file
    families = name_families(names) if pure else []
    if pure:
        entry["format"] = "parquet"
        entry["name_families"] = family_fields(families)
    entry["evidence"] = evidence
    evidence.extend(family_evidence(families))
    sidecars = sorted(o["name"] for o in objs if o["name"] in SIDECARS)
    if sidecars and not any(e.startswith("sidecars: ") for e in evidence):
        evidence.append(f"sidecars: {', '.join(sidecars)}")
    if children >= PAGE_SIZE:
        evidence.append(f"children: {children}; at least {math.ceil(children / PAGE_SIZE)} HTTP requests inside this one call")
    if dropped:
        entry["status"] = "incomplete"
        evidence.append(
            f"{dropped} child name(s) not safely representable or symlink(s) not followed; this prefix is incomplete"
        )
    family_bases = {base for base, _, _ in families}  # a member is never selectable one by one (G1)
    files = [file_entry(rel, n) for n in names if base_name(n) not in family_bases] if kind in ("file-group", "mixed") else []
    next_prefixes: list[tuple[str, int]] = []
    skipped: list[str] = []
    if expand and dirs:
        if depth >= max_depth:
            entry["status"] = "incomplete"
            evidence.append(f"depth budget {max_depth} reached; child directories not expanded: {len(dirs)}")
            skipped += [rel + d for d in dirs]
        else:
            next_prefixes = [(prefix + d, depth + 1) for d in dirs]
    return entry, files, next_prefixes, skipped, marker


DEFAULT_LIMITS = {"max_calls": 1000, "max_depth": 25, "deadline_s": 120.0, "call_timeout_s": 30.0, "concurrency": 8}


async def scan_store(
    store: Any,
    prefix: str = "",
    *,
    root: str,
    connection: dict[str, Any],
    local: Path | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
) -> dict[str, Any]:
    """Breadth-first listing below ``prefix`` inside ``store``; paths are relative to that prefix."""
    limits = {"max_calls": max_calls, "max_depth": max_depth, "deadline_s": deadline_s, "call_timeout_s": call_timeout_s, "concurrency": concurrency}
    validate_budget(**limits)
    budget = Budget(max_calls, deadline_s, call_timeout_s)
    entries: list[dict[str, Any]] = []
    unvisited: list[str] = []
    pending = [(prefix, 0)]
    while pending:
        level, pending = sorted(pending), []  # path order decides what a tight budget still reaches
        emit("listing", level=level[0][1], prefixes=len(level), hits=len(entries), calls=budget.calls)
        listed = await pooled(
            limits["concurrency"], level,
            lambda item: _list_prefix(store, prefix, item[0], item[1], budget, limits["max_depth"], local),
        )
        confirmations: list[tuple[str, str, int, str, dict[str, Any]]] = []
        for (p, depth), result in zip(level, listed, strict=True):
            entry, files, next_prefixes, skipped, marker = result
            if entry is None:
                unvisited.append(skipped[0])
                continue
            if entry["status"] in FLAGGED:
                emit("warning", status=entry["status"], calls=budget.calls)
            entries.append(entry)
            entries.extend(files)
            unvisited.extend(skipped)
            pending.extend(next_prefixes)
            if marker:
                confirmations.append((p, entry["path"] if entry["path"] != "." else "", depth, marker, entry))
        # the level's confirmations come after its listings, admitted in path order: the last
        # affordable call goes to the same prefix whatever the response timings
        if confirmations:
            emit("confirming", markers=len(confirmations), calls=budget.calls)
        for skipped in await pooled(
            limits["concurrency"], confirmations,
            lambda item: _confirm(store, item, budget, limits["max_depth"], local),
        ):
            unvisited.extend(skipped)
        for *_, entry in confirmations:
            if entry["status"] in FLAGGED:
                emit("warning", status=entry["status"], calls=budget.calls)
    entries.sort(key=lambda e: (e["path"] != ".", e["path"]))
    flagged: dict[str, int] = {}
    for e in entries:
        if e["status"] in FLAGGED:
            flagged[e["status"]] = flagged.get(e["status"], 0) + 1
    parts = [
        p
        for p in (
            budget.stop,
            f"{flagged} flagged entries" if flagged else None,
            f"{len(unvisited)} prefix(es) not visited" if unvisited else None,
        )
        if p
    ]
    return {
        "version": 1,
        "type": "inventory",
        "generated": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "root": root,
        "connection": connection,
        "status": "incomplete" if parts else "complete",
        "reason": "; ".join(parts) or None,
        "listing_only": True,
        "budget": {k: limits[k] for k in LIMITS},
        "used": budget.used(),
        "unvisited": sorted(unvisited),
        "candidates": entries,
    }


async def _unwrap(coro: Any) -> Any:
    """Await structured work; a single escaped child exception leaves the group as itself."""
    try:
        return await coro
    except BaseExceptionGroup as group:  # TaskGroup wraps child failures; none is expected to escape
        if len(group.exceptions) == 1 and isinstance(group.exceptions[0], Exception):
            raise group.exceptions[0] from None
        raise


def _unopenable_root(spec: Any, limits: dict[str, Any]) -> dict[str, Any]:
    root: dict[str, Any] = {
        "path": ".", "kind": "unknown", "status": "not-found",
        "evidence": ["listing failed; not an empty prefix: the root cannot be opened"],
    }
    return {
        "version": 1, "type": "inventory",
        "generated": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "root": spec.root, "connection": spec.connection,
        "status": "incomplete", "reason": "{'not-found': 1} flagged entries", "listing_only": True,
        "budget": {k: limits[k] for k in LIMITS}, "used": {"calls": 0, "elapsed_s": 0.0},
        "unvisited": [], "candidates": [root],
    }


CONNECTION_KEYS = ("store", "ref", "endpoint")
USED_KEYS = ("calls", "elapsed_s")


def check_connection(doc: dict[str, Any], where: str) -> dict[str, Any]:
    """Connection block of an artifact: store, an optional public reference, a bare S3 origin or none."""
    exact_keys(doc, CONNECTION_KEYS, (), where)
    store = expect(doc, "store", str)
    if store not in ("file", "s3", "az", "onelake", "gs"):
        raise ValueError(f"{where}: store must be file, s3, az, onelake or gs")
    if expect(doc, "ref", str, none=True) is not None and not REF_NAME.fullmatch(doc["ref"]):
        raise ValueError(f"{where}: invalid reference name")
    endpoint = expect(doc, "endpoint", str, none=True)
    if store in ("file", "az", "onelake", "gs"):
        if endpoint is not None:
            raise ValueError(f"{where}: a {store} connection has no endpoint")
    elif endpoint is not None:
        try:
            bare = parse_endpoint(endpoint, allow_http=True) == endpoint
        except ValueError:
            bare = False
        if not bare:
            raise ValueError(f"{where}: endpoint must be a bare origin")
    return doc


def check_root(root: str, store: str) -> None:
    """The artifact root is the canonical lexical form of a local directory or an S3 prefix of the given store.

    No filesystem access: a saved inventory or finding stays valid offline, even when the lake
    has since moved or become a symbolic link; that is checked at run time by ``plan_root``.
    """
    try:
        kind, label, _ = parse_root(root)
    except ValueError:
        raise ValueError("root is not a canonical local directory, s3://bucket/prefix/ az://account/container/prefix/, onelake://workspace-id/item-id/Files/prefix/ or gs://bucket/prefix/") from None
    if kind != store or label != root:
        raise ValueError("root is not the canonical form for its connection store")


def validate_inventory(doc: dict[str, Any]) -> dict[str, Any]:
    """Strict inventory v1 shape (P1): unknown versions, types, fields and combinations fail."""
    if isinstance(doc, dict) and doc.get("version") in (0, "0"):
        raise ValueError("inventory version 0 is no longer supported; scan again")
    exact_keys(doc, INVENTORY_KEYS, (), "inventory")
    if expect(doc, "version", int) != 1 or expect(doc, "type", str) != "inventory":
        raise ValueError("unsupported inventory version or type; scan again with this version")
    expect(doc, "generated", str)
    root = expect(doc, "root", str)
    if expect(doc, "listing_only", bool) is not True:
        raise ValueError("inventory must be listing_only")
    connection = check_connection(expect(doc, "connection", dict), "connection")
    check_root(root, connection["store"])
    validate_budget(**exact_keys(expect(doc, "budget", dict), LIMITS, (), "budget"))
    used = exact_keys(expect(doc, "used", dict), USED_KEYS, (), "used")
    if expect(used, "calls", int) < 0 or not math.isfinite(expect(used, "elapsed_s", int, float)) or used["elapsed_s"] < 0:
        raise ValueError("used counters must be non-negative and finite")
    string_list(doc["unvisited"], "unvisited")
    if expect(doc, "status", str) not in ("complete", "incomplete"):
        raise ValueError("inventory status must be complete or incomplete")
    expect(doc, "reason", str, none=True)
    if (doc["status"] == "complete") != (doc["reason"] is None and not doc["unvisited"]):
        raise ValueError("inventory status and reason do not agree")
    candidates = doc["candidates"]
    if not isinstance(candidates, list):
        raise ValueError("field 'candidates' must be a list")
    paths: set[str] = set()
    for c in candidates:
        _candidate(c)
        if c["path"] in paths:
            raise ValueError("duplicate candidate path in inventory")
        paths.add(c["path"])
    if "." not in paths:
        raise ValueError("inventory has no root candidate")
    return doc


def _candidate(c: dict[str, Any]) -> None:
    exact_keys(c, ("path", "kind", "status", "evidence"), ("children", "format", "partition_keys", "http_status", "name_families"), "candidate")
    path, kind = expect(c, "path", str), expect(c, "kind", str)
    if kind not in KINDS or expect(c, "status", str) not in STATUSES:
        raise ValueError("unknown candidate kind or status")
    string_list(c["evidence"], "evidence", non_empty=True)
    if kind == "file":
        fmt = expect(c, "format", str)
        if not safe_path(path, directory=False) or (fmt == "parquet") != path.lower().endswith(".parquet") or fmt not in ("parquet", "unknown"):
            raise ValueError("file candidates need a relative file path and a format that matches the .parquet suffix")
        if "children" in c or "partition_keys" in c:
            raise ValueError("file candidates have no children or partition keys")
    else:
        if not safe_path(path, directory=True):
            raise ValueError("prefix candidates need a relative directory path")
        if "format" in c and not (kind == "file-group" and c["format"] == "parquet"):
            raise ValueError("only a file-group candidate may carry a format, and only parquet")
    if "children" in c:
        expect(c, "children", int)
    if "name_families" in c:
        if not (kind == "file-group" and c.get("format") == "parquet") or not isinstance(c["name_families"], list) or len(c["name_families"]) > FAMILIES_SHOWN:
            raise ValueError(f"name_families belongs to a marked Parquet group and lists at most {FAMILIES_SHOWN} families")
        for family in c["name_families"]:
            exact_keys(family, ("pattern", "count", "first"), (), "name family")
            expect(family, "pattern", str)
            expect(family, "first", str)
            if expect(family, "count", int) < 2:
                raise ValueError("a name family has at least two files")
    if "partition_keys" in c and (kind != "hive" or len(string_list(c["partition_keys"], "partition_keys")) != 1):
        raise ValueError("only hive hints carry exactly one partition key")
    if "http_status" in c and not 100 <= expect(c, "http_status", int) <= 599:
        raise ValueError("http_status must be a 3-digit code")


def direct_files(candidates: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """The ``file`` candidates by the group they lie directly in (``.`` for the root)."""
    found: dict[str, list[dict[str, Any]]] = {}
    for entry in candidates:
        if entry["kind"] == "file":
            parent, sep, _ = entry["path"].rpartition("/")
            found.setdefault(parent + "/" if sep else ".", []).append(entry)
    return found


def pure_by_files(candidate: dict[str, Any], direct: list[dict[str, Any]]) -> bool:
    """A group of an inventory without the marker (0.3.x) is pure when its own files say so: at least two, all
    Parquet, and no other child."""
    return candidate["kind"] == "file-group" and candidate["status"] == "candidate" and len(direct) >= 2 and len(direct) == candidate.get("children") and all(f["format"] == "parquet" for f in direct)


def without_marker(inventory: dict[str, Any]) -> bool:
    """Is this an inventory of 0.3.x, which has no ``format`` at a group and lists every file of it? An inventory
    of this version marks every pure group, so a pure-looking group without the marker gives it away."""
    direct = direct_files(inventory["candidates"])
    return any(c["kind"] == "file-group" and "format" not in c and pure_by_files(c, direct.get(c["path"], [])) for c in inventory["candidates"])


def select_candidate(inventory: dict[str, Any], path: str | None, as_format: str | None = None) -> dict[str, Any]:
    """The one explicit selection (I1): a Parquet file candidate or a hive hint. ``parquet-group`` needs a group
    with the marker, or any group of an inventory of 0.3.x, whose fresh listing then decides (G3)."""
    matches = [c for c in inventory["candidates"] if c["path"] == path] if isinstance(path, str) else []
    if len(matches) != 1 or not safe_path(cast(str, path), directory=matches[0]["kind"] != "file"):
        raise ValueError("selection path must name exactly one inventory candidate by its relative path")
    c = matches[0]
    allowed = (
        as_format is None and ((c["kind"] == "file" and c.get("format") == "parquet" and c["status"] == "candidate")
        or (c["kind"] == "hive" and c["status"] in ("candidate", "uncertain")))
    ) or (
        as_format == "parquet-group" and c["kind"] == "file-group" and c["status"] == "candidate" and (c.get("format") == "parquet" or without_marker(inventory))
    ) or (
        as_format == "pydala" and c["kind"] in ("hive", "file-group") and c["status"] in ("candidate", "uncertain")
    ) or (as_format == "delta" and c["kind"] in ("delta", "delta-marker") and c["status"] in ("candidate", "blocked")) or (
        as_format == "iceberg" and c["kind"] in ("iceberg", "iceberg-marker") and c["status"] in ("candidate", "uncertain")
    )
    if not allowed:
        raise ValueError(
            "selection is not eligible for the requested inspection mode; groups require explicit parquet-group or pydala"
        )
    return c


async def scan(
    root: str,
    *,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
) -> dict[str, Any]:
    """Inventory v1 below one local directory or S3 prefix (Z1, S1–S4). Raises ValueError for bad input.

    An S3 root takes the two static environment keys (A1) or direct credentials as keywords;
    credentials are never written into the inventory.
    """
    spec = plan_root(
        root, endpoint_url=endpoint_url, allow_http=allow_http, connection_ref=connection_ref,
        access_key_id=access_key_id, secret_access_key=secret_access_key, session_token=session_token, region=region,
        profile=profile, auth=auth, account=account,
    )
    limits = {
        "max_calls": max_calls, "max_depth": max_depth, "deadline_s": deadline_s,
        "call_timeout_s": call_timeout_s, "concurrency": concurrency,
    }
    validate_budget(**limits)
    if spec.local is not None and not spec.local.exists():
        return _unopenable_root(spec, limits)  # obstore cannot even build the store; a confirmed not-found
    return await _unwrap(
        scan_store(
            spec.open(), "", root=spec.root, connection=spec.connection, local=spec.local,  # the store carries the root prefix
            max_calls=max_calls, max_depth=max_depth, deadline_s=deadline_s, call_timeout_s=call_timeout_s, concurrency=concurrency,
        )
    )


FORMAT_KINDS = {"parquet": ("hive",), "delta": ("delta", "delta-marker"), "iceberg": ("iceberg", "iceberg-marker"), "ducklake": ()}  # no scan yields a DuckLake candidate: its tables come from a catalog
CONTAINERS = ("unknown", "mixed", "empty")  # pure containers: a match only through a name, never through a format


def check_filters(name: str | None, format: str | None) -> None:
    if format is not None and (type(format) is not str or format not in FORMAT_KINDS):
        raise ValueError("--format must be parquet, delta, iceberg or ducklake")
    if name is not None and (type(name) is not str or not name):
        raise ValueError("--name must be a non-empty glob")


def project(inventory: dict[str, Any], *, name: str | None = None, format: str | None = None) -> dict[str, Any]:
    """Pure projection of one inventory (F1): the candidates that pass both filters, in inventory order.

    ``name`` is a case-sensitive glob for the last path part (for ``.`` the root name). ``format``
    keeps individual Parquet files and unchecked Hive hints, or Delta or Iceberg with their weak
    markers; without it every candidate except the pure containers matches. Nothing is listed again.
    """
    check_filters(name, format)
    root_name = inventory["root"].rstrip("/").rsplit("/", 1)[-1]
    matches = []
    candidates = inventory["candidates"]
    direct = direct_files(candidates) if format == "parquet" else {}
    for c in candidates:
        kind = c["kind"]
        # the marker decides; an inventory without it (0.3.x) is read through the individual files of a group
        pure_group = kind == "file-group" and format == "parquet" and (c.get("format") == "parquet" or pure_by_files(c, direct.get(c["path"], [])))
        if format is not None and not (kind in FORMAT_KINDS[format] or (kind == "file" and format == "parquet" and c["format"] == "parquet") or pure_group):
            continue
        if format is None and kind in CONTAINERS:
            continue
        if name is not None and not fnmatch.fnmatchcase(root_name if c["path"] == "." else c["path"].rstrip("/").rsplit("/", 1)[-1], name):
            continue
        matches.append(c)
    return {
        "version": 1, "type": "search", "root": inventory["root"], "status": inventory["status"], "reason": inventory["reason"],
        "used": inventory["used"], "unvisited": inventory["unvisited"], "matches": matches,
    }


async def find(
    root: str,
    *,
    name: str | None = None,
    format: str | None = None,
    connection_ref: str | None = None,
    endpoint_url: str | None = None,
    allow_http: bool = False,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
    region: str | None = None,
    profile: str | None = None,
    auth: str | None = None,
    account: str | None = None,
    max_calls: int = 1000,
    max_depth: int = 25,
    deadline_s: float = 120.0,
    call_timeout_s: float = 30.0,
    concurrency: int = 8,
    catalog: str | None = None,
    max_metadata_bytes: int | None = None,
) -> dict[str, Any]:
    """Search one scan by names and formats (F1–F3): exactly one listing pass with its budgets, marker
    stops and coverage; no file contents. Returns the search object and writes nothing.

    ``format="ducklake"`` with ``catalog`` (a local DuckDB file) searches the tables of that catalog's
    newest snapshot instead (T4): nothing below the root is listed; ``name`` is a glob for the table
    name and the matches carry ``schema`` and ``table``. The catalog must fit ``max_metadata_bytes``
    (default 64 MiB) before it is opened read-only; the root must be local."""
    check_filters(name, format)  # before any request
    if format == "ducklake" or catalog is not None:
        if format != "ducklake" or catalog is None:
            raise ValueError("--format ducklake and --catalog FILE need each other: a DuckLake search reads the catalog instead of scanning the root")
        return await _ducklake.search(
            root, catalog, name=name, max_metadata_bytes=DEFAULT_MAX_METADATA_BYTES if max_metadata_bytes is None else max_metadata_bytes,
            max_calls=max_calls, max_depth=max_depth, deadline_s=deadline_s, call_timeout_s=call_timeout_s, concurrency=concurrency,
            endpoint_url=endpoint_url, allow_http=allow_http, access_key_id=access_key_id, secret_access_key=secret_access_key,
            session_token=session_token, region=region, profile=profile, auth=auth, account=account, connection_ref=connection_ref,
        )
    if max_metadata_bytes is not None:
        raise ValueError("max_metadata_bytes is only allowed for a DuckLake search")
    inventory = await scan(
        root, connection_ref=connection_ref, endpoint_url=endpoint_url, allow_http=allow_http,
        access_key_id=access_key_id, secret_access_key=secret_access_key, session_token=session_token, region=region,
        profile=profile, auth=auth, account=account, max_calls=max_calls, max_depth=max_depth, deadline_s=deadline_s,
        call_timeout_s=call_timeout_s, concurrency=concurrency,
    )
    return project(inventory, name=name, format=format)
