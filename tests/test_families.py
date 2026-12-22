"""M18 (spec 0005, G1, G2, G6): name families in the inventory and the marker of a pure Parquet group.

Listing only: the files are empty, a scan or a search never reads them. The fixture is the synthetic
lake of the acceptance (step 1) of the specification.
"""

import asyncio
import json
from pathlib import Path

import pytest
import yaml
from obstore.store import MemoryStore

import lake_discover
from lake_discover import find, scan
from lake_discover.inventory import (
    base_name,
    group_summary,
    project,
    scan_store,
    validate_inventory,
)

CONNECTION = {"store": "file", "ref": None, "endpoint": None}
TS = ("20260101T000000", "20260102T000000", "20260103T000000")
FOUND = ["misc/", "misc/a.parquet", "misc/b.parquet", "misc/c.parquet", "raw/", "raw/notes.parquet", "spark/part-00000.parquet", "spark/part-00001.parquet"]  # spark/ has no marker: its files stay
EVIDENCE_PREFIX = "files: 10; whether they belong together is not visible from names"


def synthetic_lake(tmp_path: Path) -> Path:
    """raw/ (pure, four families and notes.parquet), misc/ (pure, no family), spark/ (with _SUCCESS)."""
    root = tmp_path / "lake"
    names = {
        "raw": [f"mms2_results_{t}.parquet" for t in TS]
        + [f"mms2_results_mnl_{t}.parquet" for t in TS[:2]]
        + [f"mms2_result_mnl_{t}.parquet" for t in TS[:2]]
        + [f"metrics_{t}.parquet" for t in TS[:2]]
        + ["notes.parquet"],
        "misc": ["a.parquet", "b.parquet", "c.parquet"],
        "spark": ["part-00000.parquet", "part-00001.parquet", "_SUCCESS"],
    }
    for folder, files in names.items():
        for name in files:
            (root / folder / name).parent.mkdir(parents=True, exist_ok=True)
            (root / folder / name).touch()
    return root


def entry(inventory: dict, path: str) -> dict:
    return next(c for c in inventory["candidates"] if c["path"] == path)


def paths(doc: dict, key: str = "candidates") -> list[str]:
    return [c["path"] for c in doc[key]]


def test_base_name_follows_g2():
    cases = {
        "mms2_results_20260101T000000.parquet": "mms#_results_#T#",
        "notes.parquet": "notes",
        "Part-00001.PARQUET": "Part-#",  # the case of the name stays, the extension goes in any case
        "a1b22c333.parquet": "a#b#c#",
        "7f9c1a2e-0b3d-4c5e-8f6a-1b2c3d4e5f60.parquet": "<uuid>",  # a UUID is replaced as a whole, before the digits
        "7F9C1A2E-0B3D-4C5E-8F6A-1B2C3D4E5F60_x.parquet": "<uuid>_x",
        "run-7f9c1a2e-0b3d-4c5e-8f6a-1b2c3d4e5f60-3.parquet": "run-<uuid>-#",
        "7f9c1a2e-0b3d-4c5e-8f6a-1b2c3d4e5f6.parquet": "#f#c#a#e-#b#d-#c#e-#f#a-#b#c#d#e#f#",  # eleven digits at the end: no UUID
        "a.b.parquet": "a.b",
        ".parquet": "",
    }
    assert {name: base_name(name) for name in cases} == cases


def test_acceptance_one_scan_shows_the_group_with_four_families_and_no_family_member(tmp_path):
    """Spec acceptance step 1 on the inventory: raw/ is a pure group with the marker and four families."""
    inv = asyncio.run(scan(str(synthetic_lake(tmp_path))))
    validate_inventory(inv)
    raw = entry(inv, "raw/")
    assert (raw["kind"], raw["status"], raw["format"], raw["children"]) == ("file-group", "candidate", "parquet", 10)
    assert raw["evidence"] == [
        EVIDENCE_PREFIX,
        "name family mms#_results_#T#: 3 files, first mms2_results_20260101T000000.parquet",
        "name family metrics_#T#: 2 files, first metrics_20260101T000000.parquet",  # equal counts: ascending by base name
        "name family mms#_result_mnl_#T#: 2 files, first mms2_result_mnl_20260101T000000.parquet",
        "name family mms#_results_mnl_#T#: 2 files, first mms2_results_mnl_20260101T000000.parquet",
    ]
    assert [p for p in paths(inv) if p.startswith("raw/")] == ["raw/", "raw/notes.parquet"]  # no family member is a candidate
    assert entry(inv, "raw/notes.parquet") == {"path": "raw/notes.parquet", "kind": "file", "format": "parquet", "status": "candidate", "evidence": [".parquet"]}
    assert inv["status"] == "complete" and inv["used"]["calls"] == 4  # root, raw, misc, spark: still one listing per prefix


def test_acceptance_misc_has_the_marker_and_keeps_its_files_and_spark_has_no_marker(tmp_path):
    inv = asyncio.run(scan(str(synthetic_lake(tmp_path))))
    misc = entry(inv, "misc/")
    assert (misc["kind"], misc["format"], misc["children"]) == ("file-group", "parquet", 3)
    assert misc["evidence"] == ["files: 3; whether they belong together is not visible from names"]  # three names, no family
    assert [p for p in paths(inv) if p.startswith("misc/")] == ["misc/", "misc/a.parquet", "misc/b.parquet", "misc/c.parquet"]
    spark = entry(inv, "spark/")
    assert (spark["kind"], spark["status"]) == ("file-group", "candidate") and "format" not in spark
    assert [p for p in paths(inv) if p.startswith("spark/")] == ["spark/", "spark/_SUCCESS", "spark/part-00000.parquet", "spark/part-00001.parquet"]  # as before
    assert entry(inv, ".")["kind"] == "unknown" and "format" not in entry(inv, ".")


def test_the_marker_needs_two_files_and_only_parquet_and_a_mixed_prefix_keeps_its_files(tmp_path):
    root = tmp_path / "lake"
    for rel in (
        "one/x.parquet",
        "csv/a.parquet", "csv/b.csv",
        "upper/A.PARQUET", "upper/B.Parquet",
        "twins/p-1.parquet", "twins/p-2.parquet", "twins/p-3.csv",
        "mixed/q-1.parquet", "mixed/q-2.parquet", "mixed/sub/z.parquet",
    ):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).touch()
    inv = asyncio.run(scan(str(root)))
    marked = {c["path"] for c in inv["candidates"] if c.get("format") == "parquet" and c["kind"] != "file"}
    assert marked == {"upper/"}
    assert "format" not in entry(inv, "one/") and "format" not in entry(inv, "csv/") and "format" not in entry(inv, "twins/")
    assert {p for p in paths(inv) if p.startswith(("one/", "csv/", "twins/", "mixed/"))} >= {"twins/p-1.parquet", "twins/p-2.parquet", "twins/p-3.csv", "mixed/q-1.parquet", "mixed/q-2.parquet", "mixed/sub/"}
    assert entry(inv, "mixed/")["kind"] == "mixed" and "format" not in entry(inv, "mixed/")
    assert paths(inv) == sorted(paths(inv), key=lambda p: (p != ".", p))
    assert [p for p in paths(inv) if p.startswith("upper/")] == ["upper/", "upper/A.PARQUET", "upper/B.Parquet"]  # no family: different names


def test_a_group_with_a_name_that_cannot_be_shown_is_not_marked_and_keeps_its_files():
    """A hidden child could be a non-Parquet file: the group is incomplete, nothing is withdrawn from the candidates."""
    store = MemoryStore()
    for key in ("root/g/f-1.parquet", "root/g/f-2.parquet", "root/g/bad%2Fname.parquet"):
        store.put(key, b"")
    inv = asyncio.run(scan_store(store, "root/", root="/lake", connection=CONNECTION))
    group = entry(inv, "g/")
    assert group["status"] == "incomplete" and "format" not in group
    assert [p for p in paths(inv) if p.startswith("g/")] == ["g/", "g/f-1.parquet", "g/f-2.parquet"]


def test_the_evidence_lists_ten_families_and_counts_the_rest(tmp_path):
    root = tmp_path / "lake"
    (root / "many").mkdir(parents=True)
    for letter in "abcdefghijkl":  # twelve families: l has 4 files, k 3, the others 2; one file without a family
        for n in range(4 if letter == "l" else 3 if letter == "k" else 2):
            (root / "many" / f"{letter}_{n}.parquet").touch()
    (root / "many" / "single.parquet").touch()
    inv = asyncio.run(scan(str(root)))
    group = entry(inv, "many/")
    families = [e for e in group["evidence"] if e.startswith("name family ")]
    assert [f.split(":")[0] for f in families] == [f"name family {x}_#" for x in "lkabcdefgh"]  # descending by count, then by base name
    assert families[0] == "name family l_#: 4 files, first l_0.parquet"
    assert group["evidence"][-1] == "further name families: 2, files: 4"
    assert [p for p in paths(inv) if p.startswith("many/")] == ["many/", "many/single.parquet"]


def test_find_shows_the_group_as_one_row_by_the_marker(tmp_path):
    root = synthetic_lake(tmp_path)
    search = asyncio.run(find(str(root), format="parquet"))
    assert search["type"] == "search" and search["version"] == 1
    assert paths(search, "matches") == FOUND
    assert [c["path"] for c in search["matches"] if c["kind"] == "file-group"] == ["misc/", "raw/"]  # spark/ has no marker
    raw = next(c for c in search["matches"] if c["path"] == "raw/")
    assert raw["children"] == 10 and raw["format"] == "parquet" and raw["evidence"][1].startswith("name family mms#_results_#T#: 3 files")
    assert paths(asyncio.run(find(str(root), format="parquet", name="raw")), "matches") == ["raw/"]
    assert paths(asyncio.run(find(str(root), name="mms2_results_*")), "matches") == []  # the families are no names of candidates
    assert paths(asyncio.run(find(str(root), format="parquet", name="mms2_results_*")), "matches") == []
    assert paths(asyncio.run(find(str(root), format="parquet", name="notes.parquet")), "matches") == ["raw/notes.parquet"]
    assert "raw/" in paths(asyncio.run(find(str(root))), "matches") and "spark/" in paths(asyncio.run(find(str(root))), "matches")


def test_cli_table_and_search_document_show_the_group_with_files_and_families(tmp_path, capsys):
    root = synthetic_lake(tmp_path)
    with pytest.raises(SystemExit) as code:
        lake_discover.main(["find", str(root), "--format", "parquet"])
    out = capsys.readouterr().out
    assert code.value.code == 0
    rows = {line.split()[0]: line for line in out.splitlines() if line.startswith(("raw/", "misc/"))}
    assert list(rows) == FOUND[:6]
    assert "file-group" in rows["raw/"] and "10 files" in rows["raw/"] and "4 families" in rows["raw/"]
    assert "mms#_results_#T# (3)" in rows["raw/"] and "mms#_results_mnl_#T# (2)" in rows["raw/"]
    assert "3 files" in rows["misc/"] and "famil" not in rows["misc/"]
    assert "file-group" not in rows["raw/notes.parquet"] and "files" not in rows["raw/notes.parquet"]
    assert "8 match(es); scan complete" in out
    for flag, load in (("json", json.loads), ("yaml", yaml.safe_load)):
        with pytest.raises(SystemExit):
            lake_discover.main(["find", str(root), "--format", "parquet", "--output", flag])
        doc = load(capsys.readouterr().out)
        assert paths(doc, "matches") == FOUND
        assert next(c for c in doc["matches"] if c["path"] == "raw/")["format"] == "parquet"
    with pytest.raises(SystemExit):
        lake_discover.main(["find", str(root), "--format", "parquet", "--name", "mms2_results_*"])
    assert "0 match(es)" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        lake_discover.main(["find", str(root), "--format", "parquet", "--name", "raw"])
    assert [line.split()[0] for line in capsys.readouterr().out.splitlines() if line.startswith("raw")] == ["raw/"]


def withheld_lake(tmp_path: Path) -> Path:
    """Three pure groups: a forged evidence line as the name of a family, names outside the plain alphabet, and UUIDs."""
    root = tmp_path / "lake"
    uuids = ("7f9c1a2e-0b3d-4c5e-8f6a-1b2c3d4e5f60", "11111111-2222-3333-4444-555555555555")
    names = {
        "forged": ["batch: 999 files, first x_1.parquet", "batch: 999 files, first x_2.parquet"],
        "odd": ["my batch 1.parquet", "my batch 2.parquet", "\u00fcn\u00ef_1.parquet", "\u00fcn\u00ef_2.parquet", "plain_1.parquet", "plain_2.parquet"],
        "ids": [f"run-{u}-1.parquet" for u in uuids],
        "marks": ["client#billing_1.parquet", "client#billing_2.parquet", "team<uuid>_1.parquet", "team<uuid>_2.parquet"],  # a literal mark
    }
    for folder, files in names.items():
        for name in files:
            (root / folder).mkdir(parents=True, exist_ok=True)
            (root / folder / name).touch()
    return root


def test_names_outside_the_plain_alphabet_are_withheld_in_the_evidence(tmp_path):
    inv = asyncio.run(scan(str(withheld_lake(tmp_path))))
    forged = entry(inv, "forged/")
    assert forged["format"] == "parquet" and forged["children"] == 2
    assert forged["evidence"][1:] == ["name family <name withheld>: 2 files, first <name withheld>"]  # one family of two files, grouped by the real name
    odd = entry(inv, "odd/")
    assert odd["evidence"][1:] == [  # two different withheld families stay two lines; the plain one is shown; the order is that of the real base names
        "name family <name withheld>: 2 files, first <name withheld>",
        "name family plain_#: 2 files, first plain_1.parquet",
        "name family <name withheld>: 2 files, first <name withheld>",
    ]
    assert entry(inv, "ids/")["evidence"][1:] == [  # the placeholder of a UUID is no reason to withhold; the example is the first in path order
        "name family run-<uuid>-#: 2 files, first run-11111111-2222-3333-4444-555555555555-1.parquet"
    ]
    assert entry(inv, "marks/")["evidence"][1:] == [  # a literal # or <uuid> in a file name is a character outside the alphabet, not a mark of ours
        "name family <name withheld>: 2 files, first <name withheld>",
        "name family <name withheld>: 2 files, first <name withheld>",
    ]
    text = json.dumps(inv, ensure_ascii=False)
    for secret in ("batch", "999", "my batch", "\u00fcn\u00ef", "x_1", "client", "billing", "team"):
        assert secret not in text, secret


def test_a_withheld_name_never_reaches_the_search_document_or_the_table_and_the_counts_hold(tmp_path, capsys):
    root = withheld_lake(tmp_path)
    for flag in ("json", "yaml"):
        with pytest.raises(SystemExit):
            lake_discover.main(["find", str(root), "--name", "forged", "--format", "parquet", "--output", flag])
        out = capsys.readouterr().out
        assert "batch" not in out and "999" not in out and "x_1" not in out
        doc = json.loads(out) if flag == "json" else yaml.safe_load(out)
        assert paths(doc, "matches") == ["forged/"] and doc["matches"][0]["children"] == 2
    with pytest.raises(SystemExit):
        lake_discover.main(["find", str(root), "--name", "forged", "--format", "parquet"])
    table = capsys.readouterr().out
    assert "batch" not in table and "999" not in table and "x_1" not in table
    row = next(line for line in table.splitlines() if line.startswith("forged/"))
    assert row.split("candidate", 1)[1].strip() == "2 files; 1 family: <name withheld> (2)"  # not 999: the count comes from a line that holds no foreign text
    with pytest.raises(SystemExit):
        lake_discover.main(["find", str(root), "--name", "odd", "--format", "parquet"])
    row = next(line for line in capsys.readouterr().out.splitlines() if line.startswith("odd/"))
    assert row.split("candidate", 1)[1].strip() == "6 files; 3 families: <name withheld> (2), plain_# (2), <name withheld> (2)"  # two withheld families are two


def test_the_table_summary_reads_anchored_lines_only():
    candidate = {"path": "g/", "kind": "file-group", "status": "candidate", "children": 40, "format": "parquet", "evidence": [
        "files: 40; name family fake: 999 files, first y",  # not at the start of a line: no family
        "name family <name withheld>: 3 files, first <name withheld>",
        "name family a_#: 2 files, first a_1.parquet",
        "further name families: 4, files: 9",
    ]}
    assert group_summary(candidate) == "40 files; 6 families: <name withheld> (3), a_# (2), +4 more"
    assert group_summary(candidate | {"evidence": ["files: 40; name family fake: 999 files, first y"]}) == "40 files"


def legacy_inventory(root: Path) -> dict:
    """An inventory as 0.3.x wrote it: every file of every group is a candidate, no group carries a format."""
    def file(path: str, fmt: str = "parquet") -> dict:
        return {"path": path, "kind": "file", "format": fmt, "status": "candidate", "evidence": [".parquet" if fmt == "parquet" else ".csv"]}

    note = "whether they belong together is not visible from names"
    return {
        "version": 1, "type": "inventory", "generated": "2026-12-01T00:00:00+00:00", "root": str(root),
        "connection": CONNECTION, "status": "complete", "reason": None, "listing_only": True,
        "budget": {"max_calls": 1000, "max_depth": 25, "deadline_s": 120.0, "call_timeout_s": 30.0, "concurrency": 8},
        "used": {"calls": 4, "elapsed_s": 0.1}, "unvisited": [],
        "candidates": [
            {"path": ".", "kind": "unknown", "status": "candidate", "children": 3, "evidence": ["child directories: 3"]},
            {"path": "old/", "kind": "file-group", "status": "candidate", "children": 2, "evidence": [f"files: 2; {note}"]},
            file("old/a_1.parquet"), file("old/a_2.parquet"),
            {"path": "one/", "kind": "file-group", "status": "candidate", "children": 1, "evidence": [f"files: 1; {note}"]},
            file("one/x.parquet"),
            {"path": "csv/", "kind": "file-group", "status": "candidate", "children": 2, "evidence": [f"files: 2; {note}"]},
            file("csv/a.parquet"), file("csv/b.csv", "unknown"),
        ],
    }


def test_an_inventory_of_0_3_x_stays_readable_and_find_recognizes_pure_groups_through_their_files(tmp_path):
    legacy = legacy_inventory(tmp_path / "lake")
    validate_inventory(legacy)
    matches = paths(project(legacy, format="parquet"), "matches")
    assert matches == ["old/", "old/a_1.parquet", "old/a_2.parquet", "one/x.parquet", "csv/a.parquet"]
    assert "one/" not in matches and "csv/" not in matches  # one file, a foreign file: not pure
    assert paths(project(legacy, format="parquet", name="old"), "matches") == ["old/"]


def test_a_marked_group_is_found_through_its_marker_alone(tmp_path):
    """Without individual files (G1) the marker decides; without the marker a group is no match by its name alone."""
    inv = legacy_inventory(tmp_path / "lake")
    inv["candidates"] = [c for c in inv["candidates"] if c["kind"] != "file"]
    assert paths(project(inv, format="parquet"), "matches") == []  # no marker, no files: nothing to recognize
    next(c for c in inv["candidates"] if c["path"] == "old/")["format"] = "parquet"
    validate_inventory(inv)
    assert paths(project(inv, format="parquet"), "matches") == ["old/"]
    assert paths(project(inv, format="delta"), "matches") == [] and paths(project(inv, format="iceberg"), "matches") == []


def test_validation_admits_format_parquet_on_a_file_group_and_nowhere_else_on_a_prefix(tmp_path):
    base = legacy_inventory(tmp_path / "lake")

    def with_change(path: str, **change):
        doc = json.loads(json.dumps(base))
        for c in doc["candidates"]:
            if c["path"] == path:
                c.update(change)
        return doc

    validate_inventory(with_change("old/", format="parquet"))
    for bad in (
        with_change("old/", format="unknown"),
        with_change("old/", format="PARQUET"),
        with_change("old/", format=None),
        with_change(".", format="parquet"),  # an unknown prefix
    ):
        with pytest.raises(ValueError):
            validate_inventory(bad)
    for kind in ("hive", "mixed", "delta", "iceberg", "numeric", "empty", "conflict"):
        with pytest.raises(ValueError):
            validate_inventory(with_change("old/", kind=kind, format="parquet"))
