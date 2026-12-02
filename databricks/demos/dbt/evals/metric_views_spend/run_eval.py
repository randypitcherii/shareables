"""CLI entrypoint: run the raw-system-tables vs metric-views MLflow agent evaluation.

Example:
    cd databricks/demos/dbt
    make metric-views-eval

Or directly:
    uv run --extra eval python -m evals.metric_views_spend.run_eval \
        --model databricks-claude-sonnet-5-5 \
        --metric-view rpw_prod.metric_views.billing_usage_metrics
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

import mlflow
from databricks.sdk import WorkspaceClient
from mlflow.entities.trace_location import UnityCatalog

from .agent import ApiMode, SpendSqlAgent, make_openai_client
from .benchmark import SPEND_QUESTION_SPECS, build_eval_dataset, default_date_window
from .pricing import compute_cost_usd
from .scorers import ALL_SCORERS, SCORER_DIRECTIONS, entities_match, numbers_match
from .sql_client import DatabricksSqlClient, resolve_warehouse_id

DEFAULT_MODEL = "databricks-claude-sonnet-5-5"
DEFAULT_METRIC_VIEW = "rpw_prod.metric_views.billing_usage_metrics"


def configure_mlflow(
    *,
    workspace_client: WorkspaceClient,
    profile: str | None,
    warehouse_id: str,
    experiment_name: str | None,
    uc_trace_schema: str | None,
    local_tracking_uri: str | None,
) -> tuple[str, str]:
    """Configure MLflow tracking URI + experiment (Databricks UC traces when requested, or workspace)."""
    if local_tracking_uri:
        mlflow.set_tracking_uri(local_tracking_uri)
        exp_name = experiment_name or "dbt-metric-views-spend-eval"
        exp = mlflow.set_experiment(experiment_name=exp_name)
        return exp.experiment_id, exp.name

    tracking_uri = f"databricks://{profile}" if profile else "databricks"
    mlflow.set_tracking_uri(tracking_uri)
    os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = warehouse_id

    if not experiment_name:
        user_email = workspace_client.current_user.me().user_name
        experiment_name = f"/Users/{user_email}/dbt-metric-views-spend-eval"

    if uc_trace_schema:
        catalog, schema = uc_trace_schema.split(".", 1)
        exp = mlflow.set_experiment(
            experiment_name=experiment_name,
            trace_location=UnityCatalog(catalog_name=catalog, schema_name=schema),
        )
    else:
        exp = mlflow.set_experiment(experiment_name=experiment_name)
    return exp.experiment_id, exp.name


def format_comparison_markdown(
    *,
    model: str,
    metric_view_fqn: str,
    start_date: str,
    end_date: str,
    raw_metrics: dict[str, float],
    mv_metrics: dict[str, float],
    comparison_df: Any | None,
    per_case_rows: list[dict[str, Any]],
) -> str:
    """Render a crisp, skimmable Markdown report contrasting raw system tables vs metric views."""
    lines: list[str] = [
        "# Metric Views vs Raw System Tables — Spend Agent Eval",
        "",
        f"- **Model:** `{model}`",
        f"- **Metric view:** `{metric_view_fqn}`",
        f"- **Billing window:** `{start_date}` to `{end_date}` (inclusive, {len(per_case_rows)} questions)",
        "",
        "## Headline scorecard",
        "",
        "| Metric | Raw `system.*` tables | dbt Metric View | Delta | p-value |",
        "|---|---:|---:|---:|---:|",
    ]

    p_values: dict[str, str] = {}
    if comparison_df is not None and not comparison_df.empty:
        for _, row in comparison_df.iterrows():
            pv = row.get("p_value")
            p_values[str(row["scorer"])] = f"{pv:.4f}" if pv is not None and pv == pv else "n/a"

    display_specs = [
        ("answer_correct", "Answer accuracy", "pct"),
        ("numeric_accurate", "Numeric accuracy (<=1% err)", "pct"),
        ("entity_accurate", "Entity accuracy", "pct"),
        ("zero_sql_errors", "Zero SQL errors rate", "pct"),
        ("sql_call_count", "Avg SQL calls / question", "float"),
        ("sql_error_count", "Avg SQL errors / question", "float"),
        ("llm_turn_count", "Avg LLM turns / question", "float"),
        ("total_tokens", "Avg tokens / question", "int"),
        ("cost_usd", "Avg cost / question (USD)", "usd"),
        ("latency_seconds", "Avg latency (s)", "float"),
    ]

    for key, label, fmt in display_specs:
        raw_val = raw_metrics.get(f"{key}/mean")
        mv_val = mv_metrics.get(f"{key}/mean")
        if raw_val is None or mv_val is None:
            continue
        delta = mv_val - raw_val
        if fmt == "pct":
            raw_s = f"{raw_val * 100:.1f}%"
            mv_s = f"{mv_val * 100:.1f}%"
            delta_s = f"{delta * 100:+.1f} pp"
        elif fmt == "int":
            raw_s = f"{raw_val:,.0f}"
            mv_s = f"{mv_val:,.0f}"
            delta_s = f"{delta:+,.0f}"
        elif fmt == "usd":
            raw_s = f"${raw_val:.4f}"
            mv_s = f"${mv_val:.4f}"
            pct = (delta / raw_val * 100.0) if raw_val > 0 else 0.0
            delta_s = f"${delta:+.4f} ({pct:+.0f}%)"
        else:
            raw_s = f"{raw_val:.2f}"
            mv_s = f"{mv_val:.2f}"
            delta_s = f"{delta:+.2f}"
        lines.append(f"| {label} | {raw_s} | {mv_s} | {delta_s} | {p_values.get(key, 'n/a')} |")

    lines.extend(
        [
            "",
            "## Per-question breakdown",
            "",
            "| Case | Category | Expected | Raw tables | Metric view | Raw SQL calls (err) | MV SQL calls (err) |",
            "|---|---|---|---|---|---:|---:|",
        ]
    )

    for row in per_case_rows:
        exp_parts = []
        if row.get("expected_entity"):
            exp_parts.append(str(row["expected_entity"]))
        if row.get("expected_number") is not None:
            exp_parts.append(f"{row['expected_number']:,.2f}")
        exp_str = " / ".join(exp_parts)
        raw_mark = "PASS" if row["raw_correct"] else "FAIL"
        mv_mark = "PASS" if row["mv_correct"] else "FAIL"
        raw_detail = f"{raw_mark} ({row['raw_answer']})"
        mv_detail = f"{mv_mark} ({row['mv_answer']})"
        lines.append(
            f"| `{row['case_id']}` | {row['category']} | {exp_str} | "
            f"{raw_detail} | {mv_detail} | "
            f"{row['raw_sql_calls']} ({row['raw_sql_errors']}) | "
            f"{row['mv_sql_calls']} ({row['mv_sql_errors']}) |"
        )

    return "\n".join(lines) + "\n"


def _compact_answer(output: dict[str, Any] | None) -> str:
    if not isinstance(output, dict):
        return "none"
    parts: list[str] = []
    if output.get("primary_entity"):
        parts.append(str(output["primary_entity"]))
    if output.get("primary_number") is not None:
        try:
            parts.append(f"{float(output['primary_number']):,.2f}")
        except (TypeError, ValueError):
            parts.append(str(output["primary_number"]))
    return " / ".join(parts) if parts else "none"


def _maybe_json_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            return {}
    return {}


def _extract_answer_correct(row: Any) -> bool:
    direct = row.get("answer_correct/value")
    if direct is not None:
        return bool(direct in (True, "yes", 1))
    assessments = row.get("assessments")
    if isinstance(assessments, list):
        for item in assessments:
            if not isinstance(item, dict):
                continue
            if item.get("assessment_name") == "answer_correct":
                fb = item.get("feedback")
                if isinstance(fb, dict):
                    return bool(fb.get("value") in (True, "yes", 1))
    return False


def _extract_per_case_rows(
    eval_data: list[dict[str, Any]],
    raw_df: Any,
    mv_df: Any,
    *,
    raw_outputs: dict[str, dict[str, Any]] | None = None,
    mv_outputs: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Align per-case results from both evaluation DataFrames (with in-memory fallback for async trace lag)."""

    def _index(df: Any) -> dict[str, dict[str, Any]]:
        indexed: dict[str, dict[str, Any]] = {}
        if df is None or df.empty:
            return indexed
        for _, row in df.iterrows():
            req = _maybe_json_dict(row.get("request"))
            case_id = req.get("case_id")
            if not case_id:
                continue
            resp = _maybe_json_dict(row.get("response"))
            indexed[str(case_id)] = {
                "response": resp,
                "correct": _extract_answer_correct(row),
            }
        return indexed

    raw_map = _index(raw_df)
    mv_map = _index(mv_df)
    rows: list[dict[str, Any]] = []
    for item in eval_data:
        cid = item["inputs"]["case_id"]
        exp = item["expectations"]
        r = raw_map.get(cid, {})
        m = mv_map.get(cid, {})
        r_resp = r.get("response") or (raw_outputs or {}).get(cid, {})
        m_resp = m.get("response") or (mv_outputs or {}).get(cid, {})

        def _score_fallback(entry: dict[str, Any], resp: dict[str, Any]) -> bool:
            if "correct" in entry:
                return bool(entry["correct"])
            num_ok, _ = numbers_match(
                resp.get("primary_number"),
                exp.get("expected_number"),
                rel_tol=float(exp.get("tolerance_rel", 0.01)),
            )
            ent_ok = entities_match(resp.get("primary_entity"), exp.get("expected_entity"))
            return bool(num_ok and ent_ok)

        rows.append(
            {
                "case_id": cid,
                "category": exp["category"],
                "expected_entity": exp.get("expected_entity"),
                "expected_number": exp.get("expected_number"),
                "raw_correct": _score_fallback(r, r_resp),
                "mv_correct": _score_fallback(m, m_resp),
                "raw_answer": _compact_answer(r_resp),
                "mv_answer": _compact_answer(m_resp),
                "raw_sql_calls": int(r_resp.get("sql_calls", 0)),
                "raw_sql_errors": int(r_resp.get("sql_errors", 0)),
                "mv_sql_calls": int(m_resp.get("sql_calls", 0)),
                "mv_sql_errors": int(m_resp.get("sql_errors", 0)),
            }
        )
    return rows


def build_case_record(
    *,
    model: str,
    item: dict[str, Any],
    output: dict[str, Any],
    input_usd_per_mtok: float | None = None,
    output_usd_per_mtok: float | None = None,
) -> dict[str, Any]:
    """Build one complete, authoritative per-case metrics record from an in-memory agent output."""
    cid = item["inputs"]["case_id"]
    exp = item["expectations"]
    rel_tol = float(exp.get("tolerance_rel", 0.01))
    num_ok, _ = numbers_match(output.get("primary_number"), exp.get("expected_number"), rel_tol=rel_tol)
    ent_ok = entities_match(output.get("primary_entity"), exp.get("expected_entity"))
    pt = int(output.get("prompt_tokens", 0))
    ct = int(output.get("completion_tokens", 0))
    cost = output.get("cost_usd")
    if cost is None:
        cost = compute_cost_usd(
            model,
            prompt_tokens=pt,
            completion_tokens=ct,
            input_usd_per_mtok=input_usd_per_mtok,
            output_usd_per_mtok=output_usd_per_mtok,
        )
    return {
        "case_id": cid,
        "category": exp["category"],
        "answer_correct": bool(num_ok and ent_ok),
        "numeric_accurate": bool(num_ok),
        "entity_accurate": bool(ent_ok),
        "expected_number": exp.get("expected_number"),
        "expected_entity": exp.get("expected_entity"),
        "primary_number": output.get("primary_number"),
        "primary_entity": output.get("primary_entity"),
        "prompt_tokens": pt,
        "completion_tokens": ct,
        "total_tokens": pt + ct,
        "cost_usd": round(float(cost), 8) if cost is not None else 0.0,
        "sql_calls": int(output.get("sql_calls", 0)),
        "sql_errors": int(output.get("sql_errors", 0)),
        "llm_turns": int(output.get("llm_turns", 0)),
        "latency_s": round(int(output.get("elapsed_ms", 0)) / 1000.0, 3),
    }


def summarize_cases(cases: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute exact run-level summary statistics across a list of case records."""
    n = len(cases)
    if n == 0:
        return {"n_questions": 0, "n_correct": 0, "accuracy": 0.0}
    n_ok = sum(1 for c in cases if c["answer_correct"])
    return {
        "n_questions": n,
        "n_correct": n_ok,
        "accuracy": n_ok / n,
        "mean_cost_usd": sum(c["cost_usd"] for c in cases) / n,
        "suite_cost_usd": sum(c["cost_usd"] for c in cases),
        "mean_total_tokens": sum(c["total_tokens"] for c in cases) / n,
        "suite_prompt_tokens": sum(c["prompt_tokens"] for c in cases),
        "suite_completion_tokens": sum(c["completion_tokens"] for c in cases),
        "mean_sql_calls": sum(c["sql_calls"] for c in cases) / n,
        "suite_sql_errors": sum(c["sql_errors"] for c in cases),
        "mean_llm_turns": sum(c["llm_turns"] for c in cases) / n,
        "mean_latency_s": sum(c["latency_s"] for c in cases) / n,
    }


def run_model_evaluation(
    *,
    model: str,
    eval_data: list[dict[str, Any]],
    openai_client: Any,
    sql_client: DatabricksSqlClient,
    metric_view_fqn: str,
    start_date: str,
    end_date: str,
    max_turns: int = 8,
    api_mode: ApiMode = "responses",
    temperature: float | None = None,
    reasoning_effort: str | None = None,
    input_usd_per_mtok: float | None = None,
    output_usd_per_mtok: float | None = None,
) -> dict[str, Any]:
    """Run baseline (raw_system_tables) vs candidate (metric_views) evaluation for one model."""
    raw_agent = SpendSqlAgent(
        mode="raw_system_tables",
        model=model,
        openai_client=openai_client,
        sql_client=sql_client,
        metric_view_fqn=metric_view_fqn,
        max_turns=max_turns,
        api_mode=api_mode,
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        input_usd_per_mtok=input_usd_per_mtok,
        output_usd_per_mtok=output_usd_per_mtok,
    )
    mv_agent = SpendSqlAgent(
        mode="metric_views",
        model=model,
        openai_client=openai_client,
        sql_client=sql_client,
        metric_view_fqn=metric_view_fqn,
        max_turns=max_turns,
        api_mode=api_mode,
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        input_usd_per_mtok=input_usd_per_mtok,
        output_usd_per_mtok=output_usd_per_mtok,
    )

    common_params: dict[str, Any] = {
        "model": model,
        "api_mode": api_mode,
        "metric_view": metric_view_fqn,
        "start_date": start_date,
        "end_date": end_date,
        "question_count": len(eval_data),
        "max_turns": max_turns,
    }
    if reasoning_effort is not None:
        common_params["reasoning_effort"] = reasoning_effort

    raw_outputs: dict[str, dict[str, Any]] = {}
    mv_outputs: dict[str, dict[str, Any]] = {}

    def _raw_predict(case_id: str, question: str) -> dict[str, Any]:
        out = raw_agent.ask(question, case_id=case_id)
        raw_outputs[case_id] = out
        return out

    def _mv_predict(case_id: str, question: str) -> dict[str, Any]:
        out = mv_agent.ask(question, case_id=case_id)
        mv_outputs[case_id] = out
        return out

    print(f"\n--- Evaluating baseline: raw_system_tables ({model}) ---", flush=True)
    with mlflow.start_run(run_name=f"raw_system_tables__{model}") as raw_run:
        mlflow.log_params({**common_params, "mode": "raw_system_tables"})
        raw_result = mlflow.genai.evaluate(
            data=eval_data,
            predict_fn=_raw_predict,
            scorers=ALL_SCORERS,
        )
        raw_run_id = raw_run.info.run_id

    print(f"\n--- Evaluating candidate: metric_views ({model}) ---", flush=True)
    with mlflow.start_run(run_name=f"metric_views__{model}") as mv_run:
        mlflow.log_params({**common_params, "mode": "metric_views"})
        mv_result = mlflow.genai.evaluate(
            data=eval_data,
            predict_fn=_mv_predict,
            scorers=ALL_SCORERS,
        )
        mv_run_id = mv_run.info.run_id

    mlflow.flush_trace_async_logging()

    comparison_df = None
    try:
        comparison = mlflow.genai.compare_evaluations(
            candidate_run_id=mv_run_id,
            baseline_run_id=raw_run_id,
            greater_is_better=SCORER_DIRECTIONS,
        )
        comparison_df = comparison.summary()
    except Exception as exc:  # noqa: BLE001 - still emit summary if statistical compare fails
        print(f"Warning: mlflow.genai.compare_evaluations failed: {exc}", file=sys.stderr)

    per_case_rows = _extract_per_case_rows(
        eval_data,
        raw_result.result_df,
        mv_result.result_df,
        raw_outputs=raw_outputs,
        mv_outputs=mv_outputs,
    )
    report = format_comparison_markdown(
        model=model,
        metric_view_fqn=metric_view_fqn,
        start_date=start_date,
        end_date=end_date,
        raw_metrics=raw_result.metrics,
        mv_metrics=mv_result.metrics,
        comparison_df=comparison_df,
        per_case_rows=per_case_rows,
    )

    raw_cases = [
        build_case_record(
            model=model,
            item=item,
            output=raw_outputs.get(item["inputs"]["case_id"], {}),
            input_usd_per_mtok=input_usd_per_mtok,
            output_usd_per_mtok=output_usd_per_mtok,
        )
        for item in eval_data
    ]
    mv_cases = [
        build_case_record(
            model=model,
            item=item,
            output=mv_outputs.get(item["inputs"]["case_id"], {}),
            input_usd_per_mtok=input_usd_per_mtok,
            output_usd_per_mtok=output_usd_per_mtok,
        )
        for item in eval_data
    ]

    summary_payload = {
        "model": model,
        "api_mode": api_mode,
        "metric_view": metric_view_fqn,
        "start_date": start_date,
        "end_date": end_date,
        "baseline_run_id": raw_run_id,
        "candidate_run_id": mv_run_id,
        "raw_metrics": raw_result.metrics,
        "metric_view_metrics": mv_result.metrics,
        "per_case": per_case_rows,
        "runs": {
            "raw_system_tables": {
                "run_id": raw_run_id,
                "mode": "raw_system_tables",
                "summary": summarize_cases(raw_cases),
                "cases": raw_cases,
            },
            "metric_views": {
                "run_id": mv_run_id,
                "mode": "metric_views",
                "summary": summarize_cases(mv_cases),
                "cases": mv_cases,
            },
        },
    }

    try:
        with mlflow.start_run(run_id=mv_run_id):
            mlflow.log_text(report, "comparison_report.md")
            mlflow.log_text(json.dumps(summary_payload, indent=2), "comparison_summary.json")
    except Exception as exc:  # noqa: BLE001
        print(f"Warning: could not attach comparison artifacts to run: {exc}", file=sys.stderr)

    return {
        "report": report,
        "summary": summary_payload,
        "raw_run_id": raw_run_id,
        "mv_run_id": mv_run_id,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run MLflow GenAI eval comparing raw system tables vs dbt metric views."
    )
    parser.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE", "DEFAULT"))
    parser.add_argument(
        "--warehouse-id",
        default=os.environ.get("DBT_HTTP_PATH") or os.environ.get("MLFLOW_TRACING_SQL_WAREHOUSE_ID"),
        help="Databricks SQL warehouse ID (or DBT_HTTP_PATH). Auto-discovers if omitted.",
    )
    parser.add_argument(
        "--model",
        default=os.environ.get("EVAL_MODEL", DEFAULT_MODEL),
        help=f"Databricks Unity Gateway / Foundation Model name (default: {DEFAULT_MODEL}).",
    )
    parser.add_argument(
        "--api-mode",
        choices=("responses", "chat"),
        default=os.environ.get("EVAL_API_MODE", "responses"),
        help="API protocol: 'responses' via Unity Gateway (default) or legacy 'chat' completions.",
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("EVAL_BASE_URL"),
        help="Optional explicit OpenAI-compatible base URL (defaults to workspace Unity Gateway).",
    )
    parser.add_argument(
        "--temperature",
        type=float,
        default=None,
        help="Optional sampling temperature (omitted by default so models that forbid it succeed).",
    )
    parser.add_argument(
        "--reasoning-effort",
        default=None,
        help="Optional reasoning effort passed to reasoning-capable models (e.g. low, medium).",
    )
    parser.add_argument(
        "--metric-view",
        default=os.environ.get("EVAL_METRIC_VIEW", DEFAULT_METRIC_VIEW),
        help=f"Fully qualified billing_usage_metrics view (default: {DEFAULT_METRIC_VIEW}).",
    )
    parser.add_argument(
        "--days", type=int, default=7, help="Number of settled billing days (default: 7)."
    )
    parser.add_argument("--start-date", default=None, help="Explicit inclusive YYYY-MM-DD start date.")
    parser.add_argument("--end-date", default=None, help="Explicit inclusive YYYY-MM-DD end date.")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limit number of questions (useful for a fast check; full suite is 12 questions).",
    )
    parser.add_argument(
        "--max-turns",
        type=int,
        default=8,
        help="Maximum LLM turns per question (default: 8).",
    )
    parser.add_argument(
        "--experiment-name",
        default=os.environ.get("EVAL_EXPERIMENT_NAME"),
        help="MLflow experiment path (default: /Users/<you>/dbt-metric-views-spend-eval).",
    )
    parser.add_argument(
        "--uc-trace-schema",
        default=os.environ.get("EVAL_UC_TRACE_SCHEMA"),
        help="Optional catalog.schema for Unity Catalog trace storage (e.g. rpw_dev.dbt_user).",
    )
    parser.add_argument(
        "--local-tracking-uri",
        default=None,
        help="Optional local MLflow tracking URI (e.g. sqlite:///mlflow.db) instead of Databricks.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Concurrent eval workers for mlflow.genai.evaluate (default: 4).",
    )
    parser.add_argument(
        "--report-path",
        default=None,
        help="Optional path to write the Markdown comparison report.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
    os.environ.setdefault("MLFLOW_GENAI_EVAL_MAX_WORKERS", str(args.max_workers))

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
    print(f"Model:       {args.model} (api_mode={args.api_mode})")
    print(f"Base URL:    {openai_client.base_url}")
    print(f"Metric view: {args.metric_view}")
    print(f"Window:      {start_date} .. {end_date} ({len(specs)} specs)")
    print("Computing live ground truth against workspace...", flush=True)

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
    print(f"MLflow experiment: {exp_name} (id={exp_id})")

    outcome = run_model_evaluation(
        model=args.model,
        eval_data=eval_data,
        openai_client=openai_client,
        sql_client=sql_client,
        metric_view_fqn=args.metric_view,
        start_date=start_date,
        end_date=end_date,
        max_turns=args.max_turns,
        api_mode=args.api_mode,
        temperature=args.temperature,
        reasoning_effort=args.reasoning_effort,
    )

    print("\n" + outcome["report"])
    print(f"Baseline run ID (raw_system_tables): {outcome['raw_run_id']}")
    print(f"Candidate run ID (metric_views):     {outcome['mv_run_id']}")

    host = ws.config.host.rstrip("/")
    if not args.local_tracking_uri:
        print(f"MLflow Experiment UI: {host}/ml/experiments/{exp_id}")

    if args.report_path:
        out_path = Path(args.report_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(outcome["report"])
        print(f"Wrote Markdown report to {out_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
