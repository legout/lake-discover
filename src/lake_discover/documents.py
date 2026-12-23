"""Local documents: strict YAML/JSON input (P1) and new-file output (P2).

Input is exactly one UTF-8 document of plain JSON values: string keys without
duplicates, no constructors, no non-finite numbers, no anchors or aliases.
Diagnostics never echo document content or root/endpoint input.
"""

from __future__ import annotations

import json
import math
import os
import secrets
import sys
import unicodedata
from pathlib import Path
from typing import Any

import yaml


class _Loader(yaml.SafeLoader):
    pass


def _mapping(loader: yaml.SafeLoader, node: yaml.MappingNode, deep: bool = False) -> dict[str, Any]:
    mapping: dict[str, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str):
            raise ValueError("YAML mapping keys must be strings")
        if key in mapping:
            raise ValueError("duplicate mapping key")  # never echoed: keys are input
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


def _float(loader: yaml.SafeLoader, node: yaml.ScalarNode) -> float:
    text = str(loader.construct_scalar(node))
    if text.strip().lower().lstrip("+-") in (".nan", ".inf") or not math.isfinite(float(text)):
        raise ValueError("non-finite numbers are not allowed")
    return float(text)


_Loader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)
_Loader.add_constructor("tag:yaml.org,2002:float", _float)


def _no_anchors(node: yaml.nodes.Node, seen: set[int]) -> None:
    if id(node) in seen or getattr(node, "anchor", None):
        raise ValueError("YAML anchors and aliases are not allowed")
    seen.add(id(node))
    if isinstance(node, yaml.MappingNode):
        for key, value in node.value:
            _no_anchors(key, seen)
            _no_anchors(value, seen)
    elif isinstance(node, yaml.SequenceNode):
        for child in node.value:
            _no_anchors(child, seen)


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    doc: dict[str, Any] = {}
    for key, value in pairs:
        if key in doc:
            raise ValueError("duplicate mapping key")  # never echoed: keys are input
        doc[key] = value
    return doc


def _constant(name: str) -> Any:
    raise ValueError("non-finite numbers are not allowed")


def _top(doc: Any) -> dict[str, Any]:
    if not isinstance(doc, dict):
        raise ValueError("document must be a mapping")
    return doc


def parse_document(text: str) -> dict[str, Any]:
    if text.lstrip().startswith(("{", "[")):
        try:
            return _top(json.loads(text, object_pairs_hook=_pairs, parse_constant=_constant))
        except json.JSONDecodeError:
            pass  # flow-style YAML starts like JSON; the YAML loader decides
    loader = _Loader(text)
    try:
        node = loader.get_single_node()
        if node is None:
            raise ValueError("empty document")
        _no_anchors(node, set())
        return _top(loader.construct_document(node))
    except yaml.YAMLError as e:
        raise ValueError("invalid YAML document") from e
    finally:
        loader.dispose()


def load_document(path: str) -> dict[str, Any]:
    try:
        with open(path, encoding="utf-8") as f:
            return parse_document(f.read())
    except UnicodeDecodeError as e:  # OSError propagates: an unreadable input is an I/O failure, not a bad document
        raise ValueError("input document is not UTF-8") from e


def dump_yaml(doc: dict[str, Any]) -> str:
    return yaml.safe_dump(doc, sort_keys=False, width=110, allow_unicode=True)


def dump_json(doc: dict[str, Any]) -> str:
    return json.dumps(doc, indent=2, ensure_ascii=False) + "\n"


def _is_below_by_identity(target: Path, source: Path) -> bool:
    """Is the target the source or inside it, by what the file system says (a case-insensitive spelling, a bind or an alias)?
    The folders of the target as written and as resolved are both asked. A source that cannot be read is not an error here:
    the lexical rule has already been applied."""
    try:
        wanted = os.stat(source)
    except OSError:
        return False
    for start in (target.absolute().parent, target.resolve().parent):
        current = start
        while True:
            try:
                if os.path.samestat(os.stat(current), wanted):
                    return True
            except OSError:
                pass
            if current.parent == current:
                break
            current = current.parent
    return False


def _folded(path: Path) -> str:
    """The spelling a case- and normalization-insensitive file system cannot tell apart (caseless matching of the Unicode standard)."""
    fold = lambda text: unicodedata.normalize("NFD", text.casefold())  # noqa: E731
    return fold(fold(str(path)))


def check_target(out: str, source: Path | None, *, compare: str = "name") -> None:
    """A file target must be new and, for a saved local root, outside it (checked before any work).

    The source is used lexically and never probed by default: an offline export must not stat or resolve a lake that may
    be unmounted. The target is denied when its lexical or its resolved path lies inside the source, which also covers an
    alias directory pointing into the lake. ``compare="case"`` also compares the spellings ignoring letter case and Unicode normal form (still
    without looking at the source: a case-insensitive file system names the same folder by both); ``compare="identity"``
    asks the file system whether one of the target's folders is the source (for an export that reads the lake anyway).
    """
    if out == "-":
        return
    target = Path(out)
    if target.exists() or target.is_symlink():
        raise ValueError("output file exists; existing files are never overwritten")
    if source is not None:
        inside = lambda path: path == source or source in path.parents  # noqa: E731
        folded = lambda path: compare == "case" and (_folded(path) + "/").startswith(_folded(source).rstrip("/") + "/")  # noqa: E731
        if inside(target.absolute()) or inside(target.resolve()) or folded(target.absolute()) or folded(target.resolve()) or (compare == "identity" and _is_below_by_identity(target, source)):
            raise ValueError("output must be outside the local source root")


def check_catalog_target(out: str, catalog: Path) -> None:
    """A DuckLake catalog and everything named like it (its write-ahead log, ``.tmp`` and any other sidecar) are never
    an output target: a new ``name.wal`` would be replayed by the next writer. The catalog is an absolute path.
    Names are compared ignoring case (a case-insensitive file system names the same file) and the directory by
    identity, so a link or an unusual spelling of it does not help."""
    if out == "-":
        return
    parent, name = os.path.dirname(out) or ".", os.path.basename(out).casefold()  # the spelling as given: the operating system resolves ``link/..``, a lexical reading would not
    if name != catalog.name.casefold() and not name.startswith(catalog.name.casefold() + "."):
        return
    try:
        same = os.path.samefile(parent, catalog.parent)
    except OSError:  # no such directory: nothing can be created there
        return
    if same:
        raise ValueError("output must not be the catalog or a file named like it (its write-ahead log or another sidecar)")


def write_output(out: str, text: str, *, source: Path | None, linked: bool = False) -> None:
    """Stdout gets one document; a file target is created new, fully serialized, never overwritten.

    With ``linked`` the document is written completely to a temporary file beside the target and only then linked into
    place, which fails if the target exists by then: the target is never seen half written."""
    check_target(out, source)
    if out == "-":
        sys.stdout.write(text)
        sys.stdout.flush()
        return
    target = Path(out)
    data = text.encode("utf-8")
    if linked:
        temporary = target.parent / f".{target.name}.{secrets.token_hex(6)}.tmp"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(temporary, target)
            except FileExistsError:
                raise ValueError("output file exists; existing files are never overwritten") from None
        finally:
            temporary.unlink(missing_ok=True)
        return
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
    except BaseException:
        target.unlink(missing_ok=True)
        raise


def exact_keys(doc: Any, required: set[str] | tuple[str, ...], optional: set[str] | tuple[str, ...], where: str) -> dict[str, Any]:
    """A mapping with exactly ``required`` keys plus any of ``optional``; unknown or missing keys fail."""
    if not isinstance(doc, dict):
        raise ValueError(f"{where} must be a mapping")
    unknown = [k for k in doc if k not in required and k not in optional]
    if unknown:
        raise ValueError(f"{where}: unknown field at position {list(doc).index(unknown[0]) + 1}")  # the key itself is input, never echoed
    missing = [k for k in required if k not in doc]
    if missing:
        raise ValueError(f"{where}: missing field {missing[0]!r}")
    return doc


def expect(doc: dict[str, Any], key: str, *types: type, none: bool = False) -> Any:
    """Field of the given type(s); ``str`` etc. are exact (bool is not an int here)."""
    value = doc[key]
    if none and value is None:
        return None
    if not any(type(value) is t for t in types):
        raise ValueError(f"field {key!r} has the wrong type")
    return value


def string_list(value: Any, key: str, *, non_empty: bool = False) -> list[str]:
    if not isinstance(value, list) or not all(type(s) is str for s in value) or (non_empty and not value):
        raise ValueError(f"field {key!r} must be a list of strings" + (" and not empty" if non_empty else ""))
    return value
