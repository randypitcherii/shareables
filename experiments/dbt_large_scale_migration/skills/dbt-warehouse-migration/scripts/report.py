# /// script
# requires-python = ">=3.11"
# dependencies = ["sqlglot==30.40.0", "jinja2>=3.1,<4"]
# ///
"""Offline migration ledger. Keep state local; only aggregate results enter HTML."""

import argparse
import json
import logging
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from pathlib import Path

import sqlglot as sg
from jinja2 import Environment, FileSystemLoader, StrictUndefined
from sqlglot import exp

LABELS = {
    "unchanged": "Unchanged SQL",
    "rewrite": "Automatic rewrite",
    "host": "Network function",
    "lost_limit": "Lost LIMIT",
    "infinity": "Infinity predicate",
    "review": "Other warnings / errors",
    "unknown": "Not assessed",
}


class Warnings(logging.Handler):
    def emit(self, record):
        self.seen = True


def classify(code):
    if not code:
        return "unknown"
    log = logging.getLogger("sqlglot")
    handler = Warnings(logging.WARNING)
    log.addHandler(handler)
    try:
        statements = sg.parse(code, read="bigquery", error_level=sg.ErrorLevel.RAISE)
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            return "review"
        src = statements[0]
        text = src.sql("databricks", unsupported_level=sg.ErrorLevel.RAISE)
        dst = sg.parse_one(text, read="databricks")
        if getattr(handler, "seen", False):
            return "review"
        if len(list(src.find_all(exp.Limit))) > len(list(dst.find_all(exp.Limit))):
            return "lost_limit"
        if src.find(exp.NetFunc):
            return "host"
        if src.find(exp.IsInf):
            return "infinity"
        return "unchanged" if code.strip() == text else "rewrite"
    except (sg.errors.SqlglotError, RecursionError):
        return "review"
    finally:
        log.removeHandler(handler)


def read(path):
    return json.loads(path.read_text())


def assess(manifest, workers):
    if manifest["metadata"].get("adapter_type") != "bigquery":
        raise ValueError("Expected a BigQuery source manifest")
    nodes = {
        key: n
        for key, n in manifest["nodes"].items()
        if n["resource_type"] in ("model", "test")
    }
    if not any(n["resource_type"] == "model" for n in nodes.values()):
        raise ValueError("No models")
    codes = [
        n.get("compiled_code") if n.get("language", "sql") == "sql" else None
        for n in nodes.values()
    ]
    with ProcessPoolExecutor(max_workers=workers) as pool:
        buckets = dict(
            zip(nodes, pool.map(classify, codes, chunksize=100), strict=True)
        )
    project = manifest["metadata"]["project_name"]
    macros = sum(
        m.get("package_name") == project for m in manifest.get("macros", {}).values()
    )
    return {
        "project": project,
        "buckets": buckets,
        "macros": macros,
        "runs": [],
        "statuses": {},
        "history": [],
    }


def record(state, manifest, results, stage):
    meta = manifest["metadata"]
    invocation = results["metadata"]["invocation_id"]
    if (
        not invocation
        or invocation != meta["invocation_id"]
        or meta["adapter_type"] != "databricks"
        or meta["project_name"] != state["project"]
    ):
        raise ValueError("Use paired Databricks artifacts for this project")
    if invocation in state["runs"]:
        return False
    if results["args"]["which"] not in ("build", "retry"):
        raise ValueError("Expected build or retry results")
    timestamp = datetime.fromisoformat(results["metadata"]["generated_at"])
    if state.get("latest") and timestamp <= datetime.fromisoformat(state["latest"]):
        raise ValueError("Results predate the latest checkpoint")
    models = {k for k in state["buckets"] if k.startswith("model.")}
    if models != {k for k in manifest["nodes"] if k.startswith("model.")}:
        raise ValueError("Model scope changed. Assess into a new directory.")
    rows = results["results"]
    if not any(r["unique_id"] in state["buckets"] for r in rows):
        raise ValueError("No assessed nodes in results")
    if any(
        r["unique_id"].startswith("model.") and r["unique_id"] not in models
        for r in rows
    ):
        raise ValueError("Unrecognized model result")
    update(state, rows, stage, results["elapsed_time"])
    state["latest"] = timestamp.isoformat()
    state["runs"].append(invocation)
    return True


def update(state, rows, stage, seconds):
    status = state["statuses"]
    previous = {k for k, v in status.items() if v == "ok"}
    for row in rows:
        key = row["unique_id"]
        result = row["status"]
        if key.startswith(("model.", "test.")):
            status[key] = (
                "ok"
                if result in ("success", "pass")
                else ("pending" if result == "skipped" else "failed")
            )
    good = {k for k, v in status.items() if v == "ok"}
    state["history"].append(
        {
            "stage": stage,
            "seconds": round(seconds, 3),
            "attempted": sum(r["status"] != "skipped" for r in rows),
            "passed": sum(k.startswith("model.") for k in good),
            "failed": sum(
                k.startswith("model.") and v == "failed" for k, v in status.items()
            ),
            "tests": sum(k.startswith("test.") for k in good),
            "new": sum(k.startswith("model.") for k in good - previous),
            "regressed": sum(k.startswith("model.") for k in previous - good),
        }
    )


def replay(matrix, out):
    inv = matrix["01"]
    runs = matrix["02"]["runs"]
    state = {
        "demo": True,
        "counts": inv["counts"]["model"],
        "macros": inv["macros"],
        "test_counts": inv["counts"]["test"],
        "history": [],
        "statuses": {},
        "scope": sum(k.startswith("model.") for k in runs[-1]["success"]),
    }
    if len(runs) != 4:
        raise ValueError("Expected the four-run experiment")
    render(state, out / "assessment.html")
    for i, run in enumerate(runs):
        rows = [{"unique_id": k, "status": "success"} for k in run["success"]]
        if run["failed"]:
            rows.append(
                {"unique_id": "model.bench." + run["failed"], "status": "error"}
            )
        update(
            state,
            rows,
            ["First build", "Host fix · retry", "Macro fix · retry", "Full rebuild"][i],
            run["seconds"],
        )
        render(state, out / f"{i + 1:03}.html")
    render(state, out / "report.html")


def render(state, path):
    if state.get("demo"):
        counts = state["counts"]
        tests = state["test_counts"]
        scope = state["scope"]
    else:
        counts = Counter(
            v for k, v in state["buckets"].items() if k.startswith("model.")
        )
        tests = Counter(v for k, v in state["buckets"].items() if k.startswith("test."))
        scope = sum(counts.values())
    total = sum(counts.values())
    easy = counts.get("unchanged", 0) + counts.get("rewrite", 0)
    env = Environment(
        loader=FileSystemLoader(Path(__file__).parent),
        autoescape=True,
        undefined=StrictUndefined,
    )
    html = env.get_template("report.html.j2").render(
        counts=counts,
        labels=LABELS,
        passed_by_bucket=Counter(
            bucket
            for key, bucket in state.get("buckets", {}).items()
            if key.startswith("model.") and state["statuses"].get(key) == "ok"
        ),
        total=total,
        easy=easy,
        scope=scope,
        tests=sum(tests.values()),
        test_unknown=tests.get("unknown", 0),
        macros=state["macros"],
        history=state["history"],
        demo=state.get("demo", False),
        test_issues=sum(
            k.startswith("test.") and v == "failed"
            for k, v in state["statuses"].items()
        ),
    )
    write(path, html)


def write(path, text):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", required=True, type=Path)
    commands = p.add_subparsers(dest="command", required=True)
    start = commands.add_parser("assess")
    start.add_argument("manifest", type=Path)
    start.add_argument("--workers", type=int, default=4)
    add = commands.add_parser("record")
    add.add_argument("target", type=Path)
    add.add_argument("--stage", required=True, choices=["build", "retry", "rebuild"])
    commands.add_parser("replay").add_argument("matrix", type=Path)
    args = p.parse_args()
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    ledger = out / "state.json"
    if args.command != "record" and any(out.iterdir()):
        p.error("Use an empty output directory for a new assessment or replay")
    if args.command == "replay":
        replay(read(args.matrix), out)
        return
    if args.command == "assess":
        state = assess(read(args.manifest), args.workers)
    else:
        state = read(ledger)
        record(
            state,
            read(args.target / "manifest.json"),
            read(args.target / "run_results.json"),
            args.stage,
        )
    write(ledger, json.dumps(state, indent=2))
    render(state, out / f"{len(state['history']):03}.html")
    render(state, out / "report.html")


if __name__ == "__main__":
    main()
