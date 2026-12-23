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

from lake_discover import _ducklake, documents
from lake_discover._progress import Progress, reporting
from lake_discover._store import plan_root, validate_budget
from lake_discover.duckdb_export import CatalogError, export_sql, write_duckdb
from lake_discover.inspection import (
    DEFAULT_MAX_FOOTER_BYTES,
    DEFAULT_MAX_METADATA_BYTES,
    check_group_options,
    inspect,
)
from lake_discover.inventory import check_filters, find, group_summary, project, scan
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
    p.add_argument("--endpoint-url", help="S3 roots only: S3-compatible endpoint as a bare origin (never for az://, onelake:// or gs://)")
    p.add_argument("--allow-http", action="store_true", help="S3 roots only: allow a plain http:// loopback endpoint (local test servers)")
    p.add_argument("--region", metavar="NAME", help="AWS region such as eu-west-1; before AWS_REGION/AWS_DEFAULT_REGION and the SDK default")
    p.add_argument("--access-key-id", metavar="ID", help="S3 access key id: the direct mode (visible in process lists and shell history)")
    p.add_argument("--secret-access-key", metavar="SECRET", help="S3 secret access key; visible in process lists and shell history: prefer the environment or --secret-access-key-stdin")
    p.add_argument("--secret-access-key-stdin", action="store_true", help="read the secret access key from stdin: one non-empty line, only its line ending is dropped")
    p.add_argument("--session-token", metavar="TOKEN", help="optional S3 session token for the direct mode (visible in process lists and shell history)")
    p.add_argument("--profile", metavar="NAME", help="use exactly this AWS profile and its configured chain (optional extra aws); never the default profile or the machine identity")
    p.add_argument("--auth", choices=["aws-chain", "azure-default", "gcp-adc"], help="aws-chain: the AWS SDK's default chain for S3 (optional extra aws); azure-default: Azure's DefaultAzureCredential for an az:// or onelake:// root (optional extra azure); gcp-adc: Google's application default credentials for a gs:// root (optional extra gcs); each may start processes and contact networks")
    p.add_argument("--account", metavar="NAME", help="Azure storage account of an az:// root (Blob, or ADLS Gen2 through its Blob access); public, recorded in the root")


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
        "profile": args.profile, "auth": args.auth, "account": args.account,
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
        "find candidates in one scan or in a local DuckLake catalog, inspect selected Parquet files, Hive "
        "datasets, Delta, Iceberg or DuckLake tables by their metadata, export Ossie model drafts offline.",
        epilog="Direct credential arguments (--access-key-id, --secret-access-key, --session-token) can be seen in "
        "process lists and shell history. Prefer the environment or --secret-access-key-stdin. "
        "lake-discover never stores credentials.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version="%(prog)s " + version("lake-discover"))
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("scan", help="list one root and write an inventory; no object contents are read")
    p.add_argument("root", help="local directory, file:///path/, s3://bucket[/prefix], az://container[/prefix] with --account, onelake://workspace-GUID/item-GUID/Files[/prefix] (GUIDs in any hex case), or gs://bucket[/prefix]")
    _output_arguments(p)
    _connection_arguments(p)
    _budget_arguments(p)
    p = commands.add_parser(
        "inspect", help="re-list one inventory selection and read only its Parquet footer ranges, or read a table's metadata"
    )
    p.add_argument("root", help="the same root the inventory was scanned from")
    p.add_argument("inventory", nargs="?", help="local inventory v1 document (YAML or JSON); omitted for --as ducklake")
    p.add_argument("--path", metavar="PATH", help="exact candidate path from the inventory; required unless --as ducklake")
    p.add_argument("--name", required=True, help="logical dataset name for the finding")
    p.add_argument("--as", dest="as_format", choices=("parquet-group", "pydala", "delta", "iceberg", "ducklake"), help="explicitly inspect a flat Parquet group, a PyDala layout, a Delta table (its log only), an Iceberg table (its metadata only) or a DuckLake table (its local catalog, read-only); never data files")
    p.add_argument("--files", metavar="GLOB", help="only with --as parquet-group: the files of the group whose name matches this case-sensitive glob (like find --name, on the file name without its path); at least two must remain")
    p.add_argument("--sample", metavar="N", type=int, help="only with --as parquet-group: read N files (2 to 1000) spread over the sorted selection, first and last included, instead of all; the result is sampled, binds nothing and cannot be exported")
    p.add_argument("--widen", metavar="TYPE", choices=("string",), help="only with --as parquet-group: the only value is string; a column that is one string type and otherwise numbers or booleans in the files becomes a string (listed in widened) instead of a type conflict; every other combination stays blocked")
    p.add_argument("--max-metadata-bytes", type=int, default=DEFAULT_MAX_METADATA_BYTES, help="metadata byte budget for v2 findings (for ducklake: the largest catalog file, including its write-ahead log, that is opened")
    p.add_argument("--metadata-path", metavar="PATH", help="Iceberg only, required with --as iceberg: the current metadata file confirmed by the caller, relative to the table root (for example metadata/00002-<uuid>.metadata.json); no newest or largest name is ever chosen by itself")
    p.add_argument("--catalog", metavar="FILE", help="DuckLake only, required with --as ducklake: a local DuckDB catalog file, opened read-only by the ducklake extra; its data paths are resolved below the root")
    p.add_argument("--schema", metavar="NAME", help="DuckLake only: the schema of the one table to bind")
    p.add_argument("--table", metavar="NAME", help="DuckLake only: the table to bind")
    _output_arguments(p)
    _connection_arguments(p)
    _budget_arguments(p)
    p.add_argument(
        "--max-footer-bytes", type=int, default=DEFAULT_MAX_FOOTER_BYTES,
        help="largest declared footer length read per file",
    )
    p = commands.add_parser("find", help="list one root once and filter its candidates by name and format; no object contents are read")
    p.add_argument("root", help="local directory, file:///path/, s3://bucket[/prefix], az://container[/prefix] with --account, onelake://workspace-GUID/item-GUID/Files[/prefix] (GUIDs in any hex case), or gs://bucket[/prefix]")
    p.add_argument("--name", metavar="GLOB", help="case-sensitive glob for the last path part; for . the root name")
    p.add_argument("--format", choices=("parquet", "delta", "iceberg", "ducklake"), help="dataset format to keep: a search filter, not the output format; ducklake searches a local catalog instead of scanning")
    p.add_argument("--catalog", metavar="FILE", help="DuckLake only, required with --format ducklake: a local DuckDB catalog file; the root is not listed and the matches carry schema and table")
    p.add_argument("--max-metadata-bytes", type=int, help="DuckLake only: largest catalog file, including its write-ahead log, that is opened (default 67108864)")
    p.add_argument("--output", choices=("json", "yaml"), help="the search object as a document; default: a table with a coverage line")
    p.add_argument("--inventory-out", metavar="FILE", help="also save the complete unfiltered scan as a JSON inventory: no second scan")
    p.add_argument("--out", default="-", help="new local output file (default: stdout); never overwritten")
    _connection_arguments(p)
    _budget_arguments(p)
    p = commands.add_parser("export", help="build a model draft offline from findings (ossie), or one DuckDB view per dataset as a .sql script (offline) or a .duckdb file (not offline)")
    p.add_argument("kind", choices=("ossie", "duckdb"), help="target format")
    p.add_argument("findings", nargs="+", help="local inspection documents (YAML or JSON)")
    p.add_argument("--model", help="ossie only, required: name of the semantic model")
    p.add_argument("--unknown", choices=("error", "skip"), default="error", help="a column that is empty in every file read has no type: error (default) refuses the export and names it, skip leaves the column out and names it in the dataset description (ossie), in a comment (duckdb .sql) or on stderr (duckdb .duckdb)")
    p.add_argument("--bind", action="store_true", help="ossie only: write each dataset's source as read_parquet('<root>/<path>/<glob>') instead of the logical name, for Parquet files and groups of a local path or s3://bucket/prefix: the model then discloses the root (never an endpoint, profile, region or key) and is only as current as the files at that path; anything it cannot read exactly as it was checked is refused")
    _output_arguments(p, formats=("yaml",))
    p.add_argument("--root", help="duckdb with a .duckdb file only: the root of the findings as it was inspected (required for an S3 root, with its connection options below); every finding must have this root and connection")
    _connection_arguments(p)
    p.add_argument("--deadline", type=float, help="duckdb with a .duckdb file only: seconds for building the file (default 120)")
    p.add_argument("--call-timeout", type=float, help="duckdb with a .duckdb file only: seconds per DuckDB statement (default 30), at most the remaining time")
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
    check_group_options(args.as_format, args.files, args.sample, args.widen)  # invalid options end here, before the root or the inventory is touched
    connection = _connection(args)
    spec = plan_root(args.root, **connection)
    limits = _limits(args, "max_footer_bytes")
    validate_budget(**limits)
    if args.max_metadata_bytes < 1:
        raise ValueError("max_metadata_bytes must be an integer >= 1")
    documents.check_target(args.out, spec.local)
    if args.catalog is not None:
        documents.check_catalog_target(args.out, _ducklake.catalog_path(args.catalog))
    if args.as_format == "ducklake":
        if args.inventory is not None or args.path is not None:
            raise ValueError("a DuckLake table is chosen by --catalog, --schema and --table: INVENTORY and --path are not allowed")
        inventory = None
    else:
        if args.inventory is None or args.path is None:
            raise ValueError("inspect needs INVENTORY and --path, unless --as ducklake selects a table by --catalog, --schema and --table")
        inventory = documents.load_document(args.inventory)
    with _report(args, "inspect", spec.store) as report:
        finding = asyncio.run(inspect(args.root, inventory, path=args.path, name=args.name, as_format=args.as_format, metadata_path=args.metadata_path, max_metadata_bytes=args.max_metadata_bytes, catalog=args.catalog, schema=args.schema, table=args.table, files=args.files, sample=args.sample, widen=args.widen, **connection, **limits))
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
    """path, kind and status of every match (and schema.table for a DuckLake search, files and families
    of a Parquet group), then one coverage line; nothing but safe inventory fields."""
    ducklake = any("schema" in c for c in search["matches"])
    rows = [(c["path"], c["kind"], c["status"], ".".join(p if isinstance(p, str) else "<withheld>" for p in (c.get("schema"), c.get("table"))) if ducklake else str(c.get("table"))) for c in search["matches"]]  # a withheld name is never printed
    groups = [group_summary(c) for c in search["matches"]]
    width = len("path")
    for row in rows:
        width = max(width, len(row[0]))
    status_width = max([len("status"), *(len(row[2]) for row in rows)]) if any(groups) else 0  # the last column needs no padding
    kind_width = max([13, *(len(row[1]) for row in rows)])
    lines = [f"{'path':<{width}}  {'kind':<{kind_width}} {'status':<{status_width}}" + ("  table" if ducklake else "") + ("  group" if any(groups) else "")]
    for (path, kind, status, table), group in zip(rows, groups, strict=True):
        lines.append(f"{path:<{width}}  {kind:<{kind_width}} {status:<{status_width}}" + (f"  {table}" if ducklake else "") + (f"  {group}" if group else ""))
    coverage = f"{len(rows)} match(es); {'catalog' if ducklake else 'scan'} {search['status']}" + (f": {search['reason']}" if search["reason"] else "")
    return "\n".join(lines) + f"\n\n{coverage}; {search['used']['calls']} calls; {len(search['unvisited'])} unvisited prefix(es)\n"


def _find(args: argparse.Namespace) -> int:
    check_filters(args.name, args.format)  # both filters before any work: an empty name or format never lists anything
    ducklake = args.format == "ducklake" and args.catalog is not None
    if (args.format == "ducklake") != (args.catalog is not None):
        raise ValueError("--format ducklake and --catalog FILE need each other")
    if not ducklake and args.max_metadata_bytes is not None:
        raise ValueError("--max-metadata-bytes is only allowed for a DuckLake search")
    connection = _connection(args)
    spec = plan_root(args.root, **connection)
    limits = _limits(args)
    validate_budget(**limits)
    documents.check_target(args.out, spec.local)  # both targets before any work; each file is written completely on its own
    if ducklake:
        documents.check_catalog_target(args.out, _ducklake.catalog_path(args.catalog))
    inventory_out = args.inventory_out
    if inventory_out is not None:
        if ducklake:
            raise ValueError("--inventory-out is not available for a DuckLake search: there is no scan to save")
        if inventory_out == "-" or (args.out != "-" and os.path.realpath(inventory_out) == os.path.realpath(args.out)):
            raise ValueError("--inventory-out must be a new file other than --out")
        documents.check_target(inventory_out, spec.local)
    with _report(args, "find", spec.store) as report:
        if ducklake:
            search, inventory = asyncio.run(find(args.root, name=args.name, format="ducklake", catalog=args.catalog, max_metadata_bytes=args.max_metadata_bytes, **connection, **limits)), None  # the catalog, read-only
        else:
            inventory = asyncio.run(scan(args.root, **connection, **limits))  # the one listing pass
            search = project(inventory, name=args.name, format=args.format)
    if inventory is not None and inventory_out is not None:
        documents.write_output(inventory_out, documents.dump_json(inventory), source=spec.local)
    output = args.output
    documents.write_output(
        args.out, _table(search) if output is None else documents.dump_json(search) if output == "json" else documents.dump_yaml(search), source=spec.local
    )
    if report:
        report.finish(f"{_coverage(search)}; {len(search['matches'])} match(es)")
    return 0 if search["status"] == "complete" else 3  # zero matches on a complete scan is 0; incomplete is 3 without matches too


def _export(args: argparse.Namespace) -> int:
    only_duckdb = _duckdb_options(args)
    if args.kind == "duckdb":
        if args.model is not None or args.bind:
            raise ValueError("--model and --bind belong to export ossie")
        return _export_duckdb(args)
    if args.model is None:
        raise ValueError("export ossie needs --model")
    if only_duckdb:
        raise ValueError("--root, the connection options and the budgets belong to export duckdb")
    documents.check_target(args.out, None)
    findings = [documents.load_document(path) for path in args.findings]
    model = export_ossie(findings, model=args.model, unknown=args.unknown, bind=args.bind)
    _outside_local_roots(args.out, findings)
    documents.write_output(args.out, documents.dump_yaml(model), source=None)
    return 0


def _outside_local_roots(out: str, findings: list[dict[str, Any]], compare: str = "name") -> None:
    for finding in findings:  # offline: every local root a finding names is a source the target must stay outside of
        if finding["connection"]["store"] == "file":
            documents.check_target(out, Path(finding["root"]), compare=compare)  # canonical: validate_finding ran inside the export


CONNECTION_DESTS = ("connection_ref", "endpoint_url", "allow_http", "region", "access_key_id", "secret_access_key", "session_token", "secret_access_key_stdin", "profile", "auth", "account")


def _duckdb_options(args: argparse.Namespace) -> list[Any]:
    """The options only a .duckdb file takes that were given: by identity, so that ``--deadline 0`` is given (``0 == False``)."""
    return [v for v in (args.root, args.deadline, args.call_timeout, *(getattr(args, dest) for dest in CONNECTION_DESTS)) if v is not None and v is not False]


def _export_duckdb(args: argparse.Namespace) -> int:
    suffix = Path(args.out).suffix.lower() if args.out != "-" else ".sql"
    if suffix not in (".sql", ".duckdb"):
        raise ValueError("export duckdb needs --out ending in .sql or .duckdb, or - for the script on stdout")
    documents.check_target(args.out, None)
    database = suffix == ".duckdb"
    if not database and _duckdb_options(args):
        raise ValueError("--root, the connection options and the budgets belong to a .duckdb file: a script is written from the findings alone")
    findings = [documents.load_document(path) for path in args.findings]
    if not database:
        script = export_sql(findings, unknown=args.unknown)
        _outside_local_roots(args.out, findings, "case")  # offline: the lake is not looked at, so the spelling is compared ignoring case
        documents.write_output(args.out, script, source=None, linked=True)
        return 0
    if args.root is None:
        raise ValueError("a .duckdb file needs --root and the connection options of the inspection: neither a root nor an endpoint comes from a finding alone")
    spec = plan_root(args.root, **_connection(args))
    left_out = write_duckdb(
        findings, args.out, spec=spec, unknown=args.unknown,
        deadline_s=120.0 if args.deadline is None else args.deadline, call_timeout_s=30.0 if args.call_timeout is None else args.call_timeout,
    )
    for note in left_out:  # stderr: stdout stays free for documents
        print(f"note: left out, empty in every file read (type undetermined): {note}", file=sys.stderr)
    return 0


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    try:
        sys.exit({"scan": _scan, "find": _find, "inspect": _inspect, "export": _export}[args.command](args))
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(2)
    except (ImportError, CatalogError) as e:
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
