"""Command line (P1 arguments, P4 exit codes). Stdout carries one document; diagnostics go to stderr."""

from __future__ import annotations

import argparse
import asyncio
import sys
from importlib.metadata import version
from pathlib import Path
from typing import Any, NoReturn

from lake_discover import documents
from lake_discover._store import plan_root, validate_budget
from lake_discover.inspection import DEFAULT_MAX_FOOTER_BYTES, inspect
from lake_discover.inventory import scan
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


def _connection_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("--connection-ref", help="public name of the connection to record; never a secret or a resolver")
    p.add_argument("--endpoint-url", help="S3-compatible endpoint as a bare origin; credentials come from the environment")
    p.add_argument("--allow-http", action="store_true", help="allow a plain http:// loopback endpoint (local test servers)")


def _output_arguments(p: argparse.ArgumentParser, *, formats: tuple[str, ...] = ("yaml", "json")) -> None:
    p.add_argument("--out", default="-", help="new local output file (default: stdout); never overwritten")
    if len(formats) > 1:
        p.add_argument("--format", choices=formats, default="yaml")


class _Parser(argparse.ArgumentParser):
    """argparse messages never show argument values: they may carry signed URLs or secrets."""

    def error(self, message: str) -> NoReturn:
        if "'" in message:
            message = message.split("'", 1)[0] + "<redacted value>"
        elif message.startswith("unrecognized arguments:"):
            message = "unrecognized arguments: <redacted value>"
        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {message}\n")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog="lake-discover",
        description="Read-only dataset discovery in object storage and local files: scan one root by names, "
        "inspect selected Parquet files or Hive datasets by footer metadata, export Ossie model drafts offline.",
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
    p = commands.add_parser("export", help="build a model draft offline from findings; no source is contacted")
    p.add_argument("kind", choices=("ossie",), help="target format")
    p.add_argument("findings", nargs="+", help="local inspection v1 documents (YAML or JSON)")
    p.add_argument("--model", required=True, help="name of the semantic model")
    _output_arguments(p, formats=("yaml",))
    return parser


def _scan(args: argparse.Namespace) -> int:
    spec = plan_root(
        args.root, endpoint_url=args.endpoint_url, allow_http=args.allow_http, connection_ref=args.connection_ref
    )
    limits = _limits(args)
    validate_budget(**limits)
    documents.check_target(args.out, spec.local)
    inventory = asyncio.run(
        scan(
            args.root,
            connection_ref=args.connection_ref,
            endpoint_url=args.endpoint_url,
            allow_http=args.allow_http,
            **limits,
        )
    )
    documents.write_output(
        args.out, documents.dump_json(inventory) if args.format == "json" else documents.dump_yaml(inventory), source=spec.local
    )
    return 3 if inventory["status"] == "incomplete" else 0


def _inspect(args: argparse.Namespace) -> int:
    spec = plan_root(
        args.root, endpoint_url=args.endpoint_url, allow_http=args.allow_http, connection_ref=args.connection_ref
    )
    limits = _limits(args, "max_footer_bytes")
    validate_budget(**limits)
    documents.check_target(args.out, spec.local)
    inventory = documents.load_document(args.inventory)
    finding = asyncio.run(
        inspect(
            args.root, inventory, path=args.path, name=args.name,
            connection_ref=args.connection_ref, endpoint_url=args.endpoint_url, allow_http=args.allow_http, **limits,
        )
    )
    documents.write_output(
        args.out, documents.dump_json(finding) if args.format == "json" else documents.dump_yaml(finding), source=spec.local
    )
    return 3 if finding["status"] != "verified" else 0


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
        sys.exit({"scan": _scan, "inspect": _inspect, "export": _export}[args.command](args))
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
