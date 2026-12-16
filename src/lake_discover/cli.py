"""Command line (P1 arguments, P4 exit codes). Stdout carries one document; diagnostics go to stderr."""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path
from typing import Any, NoReturn

from lake_discover import documents
from lake_discover._progress import Progress, reporting
from lake_discover._store import plan_root, validate_budget
from lake_discover.inspection import DEFAULT_MAX_FOOTER_BYTES, inspect
from lake_discover.inventory import check_filters, project, scan
from lake_discover.ossie import export_ossie

BUDGET_ARGS = (
    ("--max-calls", int, 1000, "max started storage operations, including failures and confirmations"),
    ("--max-depth", int, 25, "largest listed directory depth below the root, marker directories included"),
    ("--deadline", float, 120.0, "seconds for the whole storage pass (monotone)"),
    ("--call-timeout", float, 30.0, "seconds per storage operation including the body; at most the remaining time"),
    ("--concurrency", int, 8, "storage operations in flight at once"),
)


LIMIT_NAMES = {"max_calls": "max_calls", "max_depth": "max_depth", "deadline_s": "deadline", "call_timeout_s": "call_timeout", "concurrency": "concurrency"}


def _limits(args: argparse.Namespace, *extra: str) -> dict[str, Any]:
    limits = {k: getattr(args, arg) for k, arg in LIMIT_NAMES.items()}
    limits.update({k: getattr(args, k) for k in extra})
    return limits


def _budget_arguments(p: argparse.ArgumentParser) -> None:
    for flag, typ, default, help_text in BUDGET_ARGS:
        p.add_argument(flag, type=typ, default=default, help=help_text)
    p.add_argument(
        "--progress", action="store_true",
        help="progress and sanitized events on stderr only: a live line in a terminal with the optional extra rich, plain lines otherwise",
    )


def _connection_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("--connection-ref", help="public name of the connection to record; never a secret or a resolver")
    p.add_argument("--endpoint-url", help="S3-compatible endpoint as a bare origin")
    p.add_argument("--allow-http", action="store_true", help="allow a plain http:// loopback endpoint (local test servers)")
    p.add_argument("--region", metavar="NAME", help="AWS region such as eu-west-1; before AWS_REGION/AWS_DEFAULT_REGION and the SDK default")
    p.add_argument("--access-key-id", metavar="ID", help="S3 access key id: the direct mode (visible in process lists and shell history)")
    p.add_argument("--secret-access-key", metavar="SECRET", help="S3 secret access key; visible in process lists and shell history: prefer the environment or --secret-access-key-stdin")
    p.add_argument("--secret-access-key-stdin", action="store_true", help="read the secret access key from stdin: one non-empty line, only its line ending is dropped")
    p.add_argument("--session-token", metavar="TOKEN", help="optional S3 session token for the direct mode (visible in process lists and shell history)")
    p.add_argument("--profile", metavar="NAME", help="use exactly this AWS profile and its configured chain (optional extra aws); never the default profile or the machine identity")
    p.add_argument("--auth", choices=["aws-chain"], help="use the AWS SDK's default chain: environment, AWS_PROFILE, web identity, container, instance metadata (optional extra aws; may start processes and contact networks)")


def _connection(args: argparse.Namespace) -> dict[str, Any]:
    """Connection and credential options as the Python keywords; the secret from stdin is read here, once."""
    secret = args.secret_access_key
    if args.secret_access_key_stdin:
        if secret is not None:
            raise ValueError("choose exactly one of --secret-access-key and --secret-access-key-stdin")
        secret = sys.stdin.readline()
        if secret.endswith("\n"):
            secret = secret[:-1]
        if not secret:
            raise ValueError("--secret-access-key-stdin needs one non-empty line on stdin")
    return {
        "connection_ref": args.connection_ref, "endpoint_url": args.endpoint_url, "allow_http": args.allow_http,
        "region": args.region, "access_key_id": args.access_key_id, "secret_access_key": secret, "session_token": args.session_token,
        "profile": args.profile, "auth": args.auth,
    }


def _output_arguments(p: argparse.ArgumentParser, *, formats: tuple[str, ...] = ("yaml", "json")) -> None:
    p.add_argument("--out", default="-", help="new local output file (default: stdout); never overwritten")
    if len(formats) > 1:
        p.add_argument("--format", choices=formats, default="yaml")


class _Parser(argparse.ArgumentParser):
    """argparse messages never show argument values: they may carry signed URLs or secrets.

    Option abbreviations are off: ``--secret=VALUE`` would otherwise be reported as ambiguous
    with its value in the message (Python 3.12 and later).
    """

    def __init__(self, *args: Any, **kwargs: Any):
        kwargs["allow_abbrev"] = False
        super().__init__(*args, **kwargs)

    def error(self, message: str) -> NoReturn:
        # only texts built from defined option names are kept; every other text may quote a value (an
        # apostrophe in a value even ends argparse's quoting early), so it becomes a fixed message
        if not re.fullmatch(r"(the following arguments are required: [\w\s,./-]+|argument [\w-]+(/[\w-]+)*: expected (one|at least one) argument)", message):
            message = "invalid command line arguments (values are never shown; see --help)"
        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {message}\n")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog="lake-discover",
        description="Read-only dataset discovery in object storage and local files: scan one root by names, "
        "find candidates in one scan, inspect selected Parquet files or Hive datasets by footer metadata, "
        "export Ossie model drafts offline.",
        epilog="Direct credential arguments (--access-key-id, --secret-access-key, --session-token) can be seen in "
        "process lists and shell history. Prefer the environment or --secret-access-key-stdin. "
        "lake-discover never stores credentials.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version="%(prog)s " + version("lake-discover"))
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("scan", help="list one root and write an inventory; no object contents are read")
    p.add_argument("root", help="local directory, file:///path/ or s3://bucket[/prefix]")
    _output_arguments(p)
    _connection_arguments(p)
    _budget_arguments(p)
    p = commands.add_parser(
        "inspect", help="re-list one inventory selection and read only its Parquet footer ranges"
    )
    p.add_argument("root", help="the same root the inventory was scanned from")
    p.add_argument("inventory", help="local inventory v1 document (YAML or JSON)")
    p.add_argument("--path", required=True, help="exact candidate path from the inventory")
    p.add_argument("--name", required=True, help="logical dataset name for the finding")
    _output_arguments(p)
    _connection_arguments(p)
    _budget_arguments(p)
    p.add_argument(
        "--max-footer-bytes", type=int, default=DEFAULT_MAX_FOOTER_BYTES,
        help="largest declared footer length read per file",
    )
    p = commands.add_parser("find", help="list one root once and filter its candidates by name and format; no object contents are read")
    p.add_argument("root", help="local directory, file:///path/ or s3://bucket[/prefix]")
    p.add_argument("--name", metavar="GLOB", help="case-sensitive glob for the last path part; for . the root name")
    p.add_argument("--format", choices=("parquet", "delta", "iceberg"), help="dataset format to keep: a search filter, not the output format")
    p.add_argument("--output", choices=("json", "yaml"), help="the search object as a document; default: a table with a coverage line")
    p.add_argument("--inventory-out", metavar="FILE", help="also save the complete unfiltered scan as a JSON inventory: no second scan")
    p.add_argument("--out", default="-", help="new local output file (default: stdout); never overwritten")
    _connection_arguments(p)
    _budget_arguments(p)
    p = commands.add_parser("export", help="build a model draft offline from findings; no source is contacted")
    p.add_argument("kind", choices=("ossie",), help="target format")
    p.add_argument("findings", nargs="+", help="local inspection v1 documents (YAML or JSON)")
    p.add_argument("--model", required=True, help="name of the semantic model")
    _output_arguments(p, formats=("yaml",))
    return parser


def _scan(args: argparse.Namespace) -> int:
    connection = _connection(args)
    spec = plan_root(args.root, **connection)
    limits = _limits(args)
    validate_budget(**limits)
    documents.check_target(args.out, spec.local)
    with _report(args, "scan", spec.store) as report:
        inventory = asyncio.run(scan(args.root, **connection, **limits))
    documents.write_output(
        args.out, documents.dump_json(inventory) if args.format == "json" else documents.dump_yaml(inventory), source=spec.local
    )
    if report:
        report.finish(f"{_coverage(inventory)}; {len(inventory['candidates'])} candidate(s)")  # only once the result exists
    return 3 if inventory["status"] == "incomplete" else 0


def _inspect(args: argparse.Namespace) -> int:
    connection = _connection(args)
    spec = plan_root(args.root, **connection)
    limits = _limits(args, "max_footer_bytes")
    validate_budget(**limits)
    documents.check_target(args.out, spec.local)
    inventory = documents.load_document(args.inventory)
    with _report(args, "inspect", spec.store) as report:
        finding = asyncio.run(inspect(args.root, inventory, path=args.path, name=args.name, **connection, **limits))
    documents.write_output(
        args.out, documents.dump_json(finding) if args.format == "json" else documents.dump_yaml(finding), source=spec.local
    )
    if report:
        report.finish(f"{_coverage(finding)}; {len(finding['files'])} file(s); {finding['used']['range_bytes']} bytes")
    return 3 if finding["status"] != "verified" else 0


@contextmanager
def _report(args: argparse.Namespace, command: str, store: str) -> Iterator[Progress | None]:
    """Nothing without --progress; otherwise the stderr reporter receives the run's events and closes on every exit."""
    if not args.progress:
        yield None
        return
    report = Progress(command)
    report.start(store)
    try:
        with reporting(report):
            yield report
    finally:
        report.close()


def _coverage(doc: dict[str, Any]) -> str:
    """Status and counters of a result; the reason stays in the document (it may name paths)."""
    return f"{doc['status']}; {doc['used']['calls']} calls; {doc['used']['elapsed_s']} s"


def _table(search: dict[str, Any]) -> str:
    """path, kind and status of every match, then one coverage line; nothing but safe inventory fields."""
    rows = [(c["path"], c["kind"], c["status"]) for c in search["matches"]]
    width = len("path")
    for row in rows:
        width = max(width, len(row[0]))
    lines = [f"{'path':<{width}}  {'kind':<13} status"]
    for path, kind, status in rows:
        lines.append(f"{path:<{width}}  {kind:<13} {status}")
    coverage = f"{len(rows)} match(es); scan {search['status']}" + (f": {search['reason']}" if search["reason"] else "")
    return "\n".join(lines) + f"\n\n{coverage}; {search['used']['calls']} calls; {len(search['unvisited'])} unvisited prefix(es)\n"


def _find(args: argparse.Namespace) -> int:
    check_filters(args.name, args.format)  # both filters before any work: an empty name or format never lists anything
    connection = _connection(args)
    spec = plan_root(args.root, **connection)
    limits = _limits(args)
    validate_budget(**limits)
    documents.check_target(args.out, spec.local)  # both targets before any work; each file is written completely on its own
    inventory_out = args.inventory_out
    if inventory_out is not None:
        if inventory_out == "-" or (args.out != "-" and os.path.realpath(inventory_out) == os.path.realpath(args.out)):
            raise ValueError("--inventory-out must be a new file other than --out")
        documents.check_target(inventory_out, spec.local)
    with _report(args, "find", spec.store) as report:
        inventory = asyncio.run(scan(args.root, **connection, **limits))  # the one listing pass
    search = project(inventory, name=args.name, format=args.format)
    if inventory_out is not None:
        documents.write_output(inventory_out, documents.dump_json(inventory), source=spec.local)
    output = args.output
    documents.write_output(
        args.out, _table(search) if output is None else documents.dump_json(search) if output == "json" else documents.dump_yaml(search), source=spec.local
    )
    if report:
        report.finish(f"{_coverage(search)}; {len(search['matches'])} match(es)")
    return 0 if search["status"] == "complete" else 3  # zero matches on a complete scan is 0; incomplete is 3 without matches too


def _export(args: argparse.Namespace) -> int:
    documents.check_target(args.out, None)
    findings = [documents.load_document(path) for path in args.findings]
    model = export_ossie(findings, model=args.model)
    for finding in findings:  # offline: every local root a finding names is a source the target must stay outside of
        if finding["connection"]["store"] == "file":
            documents.check_target(args.out, Path(finding["root"]))  # canonical: validate_finding ran inside export_ossie
    documents.write_output(args.out, documents.dump_yaml(model), source=None)
    return 0


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    try:
        sys.exit({"scan": _scan, "find": _find, "inspect": _inspect, "export": _export}[args.command](args))
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(2)
    except ImportError as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
    except OSError as e:
        print(f"error: I/O failure ({e.strerror or type(e).__name__})", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print("error: aborted", file=sys.stderr)
        sys.exit(130)
    except Exception as e:  # internal error: class only, backend text may carry URLs or tokens
        print(f"error: internal error ({type(e).__name__})", file=sys.stderr)
        sys.exit(1)
