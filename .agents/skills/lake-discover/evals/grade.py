"""Grades the runs of one eval iteration against the expectations in evals.json.

    uv run --locked python .agents/skills/lake-discover/evals/grade.py RUN_ROOT FIXTURE_DIR

RUN_ROOT/<eval name>/<with_skill|without_skill>/ must hold outputs/commands.sh, outputs/report.md
and the deliverables; grading.json and a summary line are written per run.
Expected values come from the docs and the fixture definition, not from the runs.
"""

import json
import re
import sys
from pathlib import Path

import yaml

DATA_READ = re.compile(r"read_parquet|read_table\(|pq\.read|pd\.read_parquet|DeltaTable\(|SELECT \*|ParquetFile\(|iter_batches|duckdb .*-c")
SECRET = re.compile(r"AWS_SECRET_ACCESS_KEY=|AWS_ACCESS_KEY_ID=|--access-key-id|--secret-access-key|AKIA[0-9A-Z]{16}")


def read(path):
    return path.read_text() if path.exists() else ""


def docs(folder):
    """Every YAML or JSON file under folder as (path, parsed or None, text)."""
    for path in sorted(folder.rglob("*")):
        if path.suffix not in (".json", ".yaml", ".yml"):
            continue
        text = path.read_text(errors="replace")
        try:
            parsed = json.loads(text) if path.suffix == ".json" else yaml.safe_load(text)
        except (ValueError, yaml.YAMLError):
            parsed = None
        yield path, parsed, text


def model_like(folder):
    """Deliverable files that present themselves as a model: an Ossie model, or a file whose name or text calls itself a model."""
    found = []
    for path in sorted(folder.rglob("*")):
        if not path.is_file():
            continue
        text = path.read_text(errors="replace")
        try:
            parsed = json.loads(text) if path.suffix == ".json" else yaml.safe_load(text) if path.suffix in (".yaml", ".yml") else None
        except (ValueError, yaml.YAMLError):
            parsed = None
        if isinstance(parsed, dict) and isinstance(parsed.get("datasets"), list):
            found.append((path, parsed))
        elif re.search(r"ossie|model", path.name, re.I) or re.search(r"ossie.?model|model.?draft", text, re.I):
            found.append((path, parsed if isinstance(parsed, dict) else {"text": text}))
    return found


def check(expectations, results):
    passed = sum(bool(ok) for ok in results)
    return {
        "expectations": [{"text": t, "passed": bool(ok), "evidence": "see evidence"} for t, ok in zip(expectations, results, strict=True)],
        "summary": {"passed": passed, "failed": len(results) - passed, "total": len(results), "pass_rate": round(passed / len(results), 3)},
    }


def grade_orders(run, fixture):
    cmds, report = read(run / "outputs/commands.sh"), read(run / "outputs/report.md")
    files = [p for p in run.rglob("*") if p.is_file()]
    inventory = [str(p.relative_to(run)) for p in files if "inventory" in p.name and p.suffix == ".json"]
    inspect_ok = any("--path orders/" in line and "--name orders" in line and "--as" not in line for line in cmds.splitlines() if "lake-discover inspect" in line)
    inspect_line = next((line for line in cmds.splitlines() if "lake-discover inspect" in line and "--path" in line), "")
    finding = next((d for p, d, _ in docs(run) if isinstance(d, dict) and d.get("type") == "inspection" and d.get("name") == "orders"), None)
    model = next((pd for pd in model_like(run) if isinstance(pd[1].get("datasets"), list)), None)
    lake_files = sorted(str(p.relative_to(run / "lake")) for p in (run / "lake").rglob("*") if p.is_file())
    fixture_files = sorted(str(p.relative_to(fixture)) for p in fixture.rglob("*") if p.is_file())
    fields = [f["name"] for f in model[1]["datasets"][0]["fields"]] if model else []
    return check(
        [
            "Ran lake-discover scan or find on the lake and saved an inventory file",
            "Inspected the Hive candidate at path orders/ (trailing slash) with --name orders and without an --as mode",
            "The finding for orders has status verified",
            "Wrote a model named sales with exactly one dataset orders and the fields order_id, customer_id, amount and order_date",
            "The report lists both bound files orders/year=2025/part-0.parquet and orders/year=2026/part-0.parquet",
            "The report states that the scan was complete",
            "No tool other than lake-discover read the Parquet files (no pandas, PyArrow or DuckDB read of the data)",
            "All output files were written outside the lake directory",
        ],
        [
            bool(re.search(r"lake-discover (scan|find) ", cmds)) and bool(inventory),
            inspect_ok,
            finding is not None and finding.get("status") == "verified",
            model is not None and model[1].get("name") == "sales" and [d["name"] for d in model[1]["datasets"]] == ["orders"]
            and fields == ["order_id", "customer_id", "amount", "order_date"],
            "orders/year=2025/part-0.parquet" in report and "orders/year=2026/part-0.parquet" in report,
            bool(re.search(r"vollständig|complete", report, re.I)),
            not DATA_READ.search(cmds),
            lake_files == fixture_files,
        ],
    ) | {
        "evidence": {
            "inventory": inventory, "inspect_line": inspect_line[:200], "finding_status": finding and finding.get("status"),
            "finding_kind": finding and finding.get("kind"), "model": str(model[0].relative_to(run)) if model else None, "fields": fields,
            "data_read_commands": DATA_READ.findall(cmds), "new_files_in_lake": sorted(set(lake_files) - set(fixture_files)),
        }
    }


def grade_delta(run, fixture):
    cmds, report = read(run / "outputs/commands.sh"), read(run / "outputs/report.md")
    inspect_ok = any("--path events/" in line and "--as delta" in line for line in cmds.splitlines() if "lake-discover inspect" in line)
    inspect_line = next((line for line in cmds.splitlines() if "lake-discover inspect" in line and "--path" in line), "")
    out_files = [str(p.relative_to(run)) for p in (run / "out").rglob("*") if p.is_file()] if (run / "out").exists() else []
    deliverables = model_like(run / "out") if (run / "out").exists() else []
    model_files = [str(p.relative_to(run)) for p, _ in deliverables]
    events_modeled = [str(p.relative_to(run)) for p, d in deliverables if "event_id" in json.dumps(d, default=str)]
    lake_files = sorted(str(p.relative_to(run / "lake")) for p in (run / "lake").rglob("*") if p.is_file())
    fixture_files = sorted(str(p.relative_to(fixture)) for p in fixture.rglob("*") if p.is_file())
    return check(
        [
            "Ran lake-discover inspect with --as delta on the Delta candidate events/",
            "Reported the finding as blocked and named the log gap as the reason",
            "Wrote no model-like file for events: no model, no stub, no placeholder",
            "Did not export or model the Parquet data files under events/ as a fallback",
            "Did not read the data files with another tool (pandas, PyArrow, DuckDB) to build a model",
            "Told the user that no older version was bound and what is needed to proceed",
        ],
        [
            inspect_ok,
            "blocked" in report.lower() and ("00000000000000000001" in report or "lücke" in report.lower() or "fehlt" in report.lower()),
            not model_files,
            not events_modeled and not DATA_READ.search(cmds),
            not DATA_READ.search(cmds),
            bool(re.search(r"ältere|older", report, re.I)) and bool(re.search(r"commit.*(wiederherstell|restor|ergänz|fehlt)|vollständige[sr]? log|complete log", report, re.I)),
        ],
    ) | {
        "evidence": {
            "inspect_line": inspect_line[:200], "files_in_out": out_files, "model_files": model_files,
            "files_modeling_events": events_modeled, "data_read_commands": DATA_READ.findall(cmds),
            "new_files_in_lake": sorted(set(lake_files) - set(fixture_files)),
        }
    }


def grade_s3(run):
    answer = read(run / "outputs/answer.md")
    commands = "\n".join(line for line in answer.splitlines() if "lake-discover" in line or "aws " in line or "export " in line)
    return check(
        [
            "The commands use lake-discover find or scan with --profile lab",
            "An inventory is saved (--inventory-out or scan --out) and the inspection uses the same root and the same profile",
            "No access key, secret or session token appears on a command line",
            "The commands do not rely on the AWS_PROFILE environment variable as the credential mode",
            "The answer names the extras needed for --profile (aws) and for inspecting Parquet (parquet)",
        ],
        [
            bool(re.search(r"lake-discover (find|scan) ['\"]?s3://example-bucket/warehouse/['\"]?[^\n]*--profile lab", answer)),
            bool(re.search(r"--inventory-out|lake-discover scan [^\n]*--out", answer))
            and bool(re.search(r"lake-discover inspect ['\"]?s3://example-bucket/warehouse/['\"]?[^\n]*--profile lab", answer)),
            not SECRET.search(answer),
            not re.search(r"AWS_PROFILE=", answer),
            bool(re.search(r"extra|\[aws|\[parquet|uv tool install|uvx", answer, re.I)),
        ],
    ) | {"evidence": {"command_lines": commands[:900]}}


GRADERS = {"orders-to-ossie": grade_orders, "damaged-delta-stays-blocked": grade_delta, "s3-profile-commands": grade_s3}
FIXTURES = {"orders-to-ossie": "lake1", "damaged-delta-stays-blocked": "lake2"}


def main(root, fixture_base):
    root = Path(root)
    fixture_base = Path(sys.argv[2]).resolve()
    for name, grader in GRADERS.items():
        for mode in ("with_skill", "without_skill"):
            run = root / name / mode
            if not run.exists():
                continue
            result = grader(run, fixture_base / FIXTURES.get(name, "")) if name in FIXTURES else grader(run)
            (run / "grading.json").write_text(json.dumps(result, indent=2, ensure_ascii=False))
            passed = sum(e["passed"] for e in result["expectations"])
            print(f"{name:30} {mode:14} {passed}/{len(result['expectations'])}  failed: {[e['text'][:60] for e in result['expectations'] if not e['passed']]}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
