"""Multi-model raw-vs-metric-view sweep runner with Pareto frontier computation.

Runs the identical benchmark dataset sequentially across every requested model via
Unity Gateway Responses API (so shared-warehouse latency is apples-to-apples), writes a
single self-contained `results.json` (plus optional Markdown summary table and PNG charts).

Example:
    cd databricks/demos/dbt
    make metric-views-sweep
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient

from .agent import ApiMode, make_openai_client
from .benchmark import SPEND_QUESTION_SPECS, build_eval_dataset, default_date_window
from .pricing import DEFAULT_SWEEP_MODELS, display_name_for_model, lookup_model_pricing, provider_for_model
from .run_eval import DEFAULT_METRIC_VIEW, configure_mlflow, run_model_evaluation
from .sql_client import DatabricksSqlClient, resolve_warehouse_id


def compute_pareto_frontier(points: list[tuple[str, float, float]]) -> set[str]:
    """Return keys on the Pareto frontier minimizing x (cost/latency) and maximizing y (accuracy)."""
    keep: set[str] = set()
    for key, x, y in points:
        dominated = any(
            (x2 <= x and y2 >= y) and (x2 < x or y2 > y)
            for key2, x2, y2 in points
            if key2 != key
        )
        if not dominated:
            keep.add(key)
    return keep


def annotate_pareto_flags(results: dict[str, Any]) -> dict[str, Any]:
    """Compute and attach `pareto_cost` and `pareto_latency` flags across all models/layers."""
    models = results.get("models", {})
    for metric_name, summary_key in (("cost", "mean_cost_usd"), ("latency", "mean_latency_s")):
        pts: list[tuple[str, float, float]] = []
        for model, mdata in models.items():
            for mode, run in mdata.get("runs", {}).items():
                summary = run.get("summary", {})
                if summary_key in summary and "accuracy" in summary:
                    pts.append((f"{model}|{mode}", float(summary[summary_key]), float(summary["accuracy"])))
        frontier = compute_pareto_frontier(pts)
        for model, mdata in models.items():
            for mode, run in mdata.get("runs", {}).items():
                run.setdefault("summary", {})[f"pareto_{metric_name}"] = f"{model}|{mode}" in frontier
    return results


def format_sweep_markdown(results: dict[str, Any]) -> str:
    """Render an equivalent Markdown data table summarizing all models × both data layers."""
    window = results.get("window", {})
    n_q = results.get("question_count", 12)
    lines: list[str] = [
        f"## Multi-Model Sweep Results ({n_q} questions, `{window.get('start')}`..`{window.get('end')}`)",
        "",
        "| Model | Layer | Accuracy | Cost / q | Suite cost | SQL calls | Errors | Avg latency | Pareto |",
        "|---|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for model, mdata in results.get("models", {}).items():
        short = display_name_for_model(model)
        for mode, layer_label in (("raw_system_tables", "Raw `system.*`"), ("metric_views", "**dbt Metric View**")):
            run = mdata["runs"][mode]
            s = run["summary"]
            tags: list[str] = []
            if s.get("pareto_cost"):
                tags.append("Cost")
            if s.get("pareto_latency"):
                tags.append("Latency")
            pareto_str = ", ".join(tags) if tags else "—"
            acc_str = f"{s['accuracy'] * 100:.1f}% ({s['n_correct']}/{s['n_questions']})"
            if mode == "metric_views":
                acc_str = f"**{acc_str}**"
            lines.append(
                f"| {short} | {layer_label} | {acc_str} | "
                f"${s['mean_cost_usd']:.4f} | ${s['suite_cost_usd']:.4f} | "
                f"{s['mean_sql_calls']:.2f} | {s['suite_sql_errors']} | "
                f"{s['mean_latency_s']:.1f}s | {pareto_str} |"
            )
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a multi-model raw-vs-metric-view sweep via Databricks Unity Gateway and render charts."
    )
    parser.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE", "DEFAULT"))
    parser.add_argument(
        "--warehouse-id",
        default=os.environ.get("DBT_HTTP_PATH") or os.environ.get("MLFLOW_TRACING_SQL_WAREHOUSE_ID"),
    )
    parser.add_argument(
        "--models",
        default=",".join(DEFAULT_SWEEP_MODELS),
        help="Comma-separated list of Unity Gateway model IDs.",
    )
    parser.add_argument(
        "--api-mode",
        choices=("responses", "chat"),
        default=os.environ.get("EVAL_API_MODE", "responses"),
    )
    parser.add_argument("--base-url", default=os.environ.get("EVAL_BASE_URL"))
    parser.add_argument("--metric-view", default=os.environ.get("EVAL_METRIC_VIEW", DEFAULT_METRIC_VIEW))
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--start-date", default=None)
    parser.add_argument("--end-date", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--max-turns", type=int, default=8)
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--experiment-name", default=os.environ.get("EVAL_EXPERIMENT_NAME"))
    parser.add_argument("--uc-trace-schema", default=os.environ.get("EVAL_UC_TRACE_SCHEMA"))
    parser.add_argument("--local-tracking-uri", default=None)
    parser.add_argument(
        "--output-dir",
        default="evals/metric_views_spend/artifacts/sweep",
        help="Directory for results.json, summary.md, and rendered PNG charts.",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Load existing results.json in --output-dir and skip models already recorded.",
    )
    parser.add_argument(
        "--skip-charts",
        action="store_true",
        help="Write results.json and summary.md without rendering PNG charts.",
    )
    parser.add_argument(
        "--public-safe-footer",
        action="store_true",
        help="Use generic public-safe provenance labels in chart footers (no workspace/schema IDs).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
    os.environ.setdefault("MLFLOW_GENAI_EVAL_MAX_WORKERS", str(args.max_workers))

    models = [m.strip() for m in args.models.split(",") if m.strip()]
    ws = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()
    warehouse_id = resolve_warehouse_id(ws, args.warehouse_id)
    sql_client = DatabricksSqlClient(ws, warehouse_id)
    openai_client = make_openai_client(ws, api_mode=args.api_mode, base_url=args.base_url)

    start_date, end_date = (
        (args.start_date, args.end_date)
        if args.start_date and args.end_date
        else default_date_window(days=args.days)
    )
    specs = SPEND_QUESTION_SPECS[: args.limit] if args.limit else SPEND_QUESTION_SPECS

    print(f"Warehouse:   {warehouse_id}")
    print(f"Base URL:    {openai_client.base_url} (api_mode={args.api_mode})")
    print(f"Metric view: {args.metric_view}")
    print(f"Window:      {start_date} .. {end_date} ({len(specs)} specs)")
    print(f"Models ({len(models)}): {', '.join(models)}", flush=True)

    eval_data = build_eval_dataset(
        sql_client,
        metric_view_fqn=args.metric_view,
        start_date=start_date,
        end_date=end_date,
        specs=specs,
        max_workers=args.max_workers,
    )
    print(f"Built {len(eval_data)} active evaluation cases.", flush=True)

    exp_id, exp_name = configure_mlflow(
        workspace_client=ws,
        profile=args.profile,
        warehouse_id=warehouse_id,
        experiment_name=args.experiment_name,
        uc_trace_schema=args.uc_trace_schema,
        local_tracking_uri=args.local_tracking_uri,
    )
    print(f"MLflow experiment: {exp_name} (id={exp_id})", flush=True)

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    results_path = out_dir / "results.json"

    results: dict[str, Any] = {
        "api_mode": args.api_mode,
        "question_count": len(eval_data),
        "window": {"start": start_date, "end": end_date},
        "pricing_source": "Databricks Standard Pay-Per-Token list pricing ($0.07/DBU)",
        "models": {},
    }
    if args.resume and results_path.exists():
        loaded = json.loads(results_path.read_text())
        results["models"] = loaded.get("models", {})
        print(f"Resumed {len(results['models'])} completed models from {results_path}", flush=True)
    if not args.public_safe_footer:
        results["experiment_id"] = exp_id
        results["metric_view"] = args.metric_view
        results["warehouse_id"] = warehouse_id

    for idx, model in enumerate(models, start=1):
        if model in results["models"]:
            print(f"\n================ [{idx}/{len(models)}] {model} (resumed, skipping) ================", flush=True)
            continue
        print(f"\n================ [{idx}/{len(models)}] {model} ================", flush=True)
        # Re-authenticate per model in case OAuth token nears expiry on long sweeps.
        client = make_openai_client(ws, api_mode=args.api_mode, base_url=args.base_url)
        reasoning_effort = "low" if "sol" in model.lower() else None
        outcome = run_model_evaluation(
            model=model,
            eval_data=eval_data,
            openai_client=client,
            sql_client=sql_client,
            metric_view_fqn=args.metric_view,
            start_date=start_date,
            end_date=end_date,
            max_turns=args.max_turns,
            api_mode=args.api_mode,
            reasoning_effort=reasoning_effort,
        )
        pricing = lookup_model_pricing(model)
        results["models"][model] = {
            "display_name": display_name_for_model(model),
            "provider": provider_for_model(model),
            "pricing_usd_per_mtok": (
                {"input": pricing.input_usd_per_mtok, "output": pricing.output_usd_per_mtok}
                if pricing is not None
                else None
            ),
            "reasoning_effort": reasoning_effort,
            "runs": outcome["summary"]["runs"],
        }
        # Persist incremental progress after every model finishes.
        annotate_pareto_flags(results)
        results_path.write_text(json.dumps(results, indent=2))
        print(f"Saved progress to {results_path}", flush=True)

    summary_md = format_sweep_markdown(results)
    (out_dir / "summary.md").write_text(summary_md)
    print("\n" + summary_md)

    if not args.skip_charts:
        from .charts import render_all_charts

        chart_paths = render_all_charts(
            results,
            out_dir,
            public_safe=args.public_safe_footer,
        )
        for p in chart_paths:
            print(f"Rendered chart: {p}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
