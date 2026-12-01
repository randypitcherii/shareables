# Metric Views vs. Raw `system.*` Tables — MLflow Spend Agent Eval

An A/B MLflow GenAI evaluation that runs the **exact same LLM, prompt structure, tool loop, and Databricks SQL warehouse** on 12 common Databricks FinOps / spend questions across two data layers:

1. **Baseline (`raw_system_tables`)**: queries raw `system.billing.*`, `system.compute.*`, `system.lakeflow.*`, `system.access.*`, and `system.serving.*` tables directly.
2. **Candidate (`metric_views`)**: queries the dbt-managed Unity Catalog metric view (`models/metric_views/billing_usage_metrics.sql`).

## Why this eval exists

Raw Databricks system tables encode non-trivial semantics that SQL agents routinely get wrong:
- **List-price history fan-out**: joining `system.billing.list_prices` without exact point-in-time bounds (`price_start_time` / `price_end_time`) and `cloud`/`usage_unit` predicates causes double-counting or wrong rates.
- **SCD Type-2 dimension joins**: `system.lakeflow.jobs`, `system.lakeflow.pipelines`, `system.compute.warehouses`, and `system.compute.clusters` require `LEAD(change_time)` effective-window joins.
- **Multi-hop flake joins**: answering cluster hardware questions (e.g., worker vCPU >= 16) requires joining `usage -> SCD clusters -> system.compute.node_types`.
- **Ratio & product-scoping traps**: weighted cost per DBU is `SUM(cost) / SUM(usage_quantity)`, not `AVG(price)`.

The dbt metric view encodes those joins and measures once under version control. This eval quantifies the accuracy, SQL-call, token, and latency impact in MLflow.

## Quick start

```bash
cd databricks/demos/dbt
make metric-views-eval
```

Override defaults via `EVAL_ARGS`:

```bash
# Run on a specific workspace profile, date window, and UC trace schema
DATABRICKS_CONFIG_PROFILE=DEFAULT make metric-views-eval \
  EVAL_ARGS="--profile DEFAULT --model databricks-claude-sonnet-4-6 \
             --metric-view rpw_prod.metric_views.billing_usage_metrics \
             --start-date 2026-11-23 --end-date 2026-11-29 \
             --uc-trace-schema <catalog>.<schema> \
             --report-path /tmp/metric_views_eval_report.md"

# Fast 3-question check against a local SQLite MLflow store
make metric-views-eval EVAL_ARGS="--limit 3 --local-tracking-uri sqlite:///mlflow_eval.db"
```

## Verified live run (`databricks-claude-sonnet-4-6`, 7-day window `2026-11-23`..`2026-11-29`)

Executed against `rpw_prod.metric_views.billing_usage_metrics` with Databricks-hosted MLflow experiment tracking and Unity Catalog trace persistence:

| Metric | Raw `system.*` tables | dbt Metric View | Delta | p-value |
|---|---:|---:|---:|---:|
| Answer accuracy | 58.3% (7/12) | **91.7% (11/12)** | **+33.3 pp** | 0.3750 |
| Numeric accuracy (<=1% err) | 58.3% | **91.7%** | **+33.3 pp** | 0.3750 |
| Entity accuracy | 83.3% | **100.0%** | **+16.7 pp** | 1.0000 |
| Avg SQL calls / question | 6.17 | **2.67** | **-3.50 (-57%)** | **0.0020** |
| Avg LLM turns / question | 5.17 | **3.67** | **-1.50** | 0.0938 |
| Avg tokens / question | 21,276 | **9,839** | **-11,438 (-54%)** | **0.0049** |
| Avg latency (s) | 49.15 | **39.83** | **-9.32 s** | 0.6377 |

Where the raw-tables agent failed (5/12):
- `q01_total_list_cost`: missed `cloud` / `usage_unit` predicates on `list_prices` (+3.78% overcount).
- `q04_top_job_spend`: undercounted by 49.94% on SCD job attribution.
- `q05_top_warehouse_name` & `q09_large_worker_cluster_spend`: exhausted all 8 turns running 9–14 exploratory SQL queries without converging on an answer.
- `q07_top_cluster_owner`: returned the wrong cluster owner (-24.65% spend mismatch) on SCD cluster attribution.

## Architecture

- `benchmark.py`: 12 spend question specs (`SPEND_QUESTION_SPECS`) + `build_eval_dataset()`, which computes ground truth live against the deployed metric view so nothing workspace-specific is hardcoded.
- `agent.py`: `SpendSqlAgent` (`raw_system_tables` vs `metric_views`), read-only `run_sql` + `submit_answer` tool loop, strict cross-layer isolation guard, and `@mlflow.trace` spans (`AGENT` -> `LLM` + `TOOL`).
- `scorers.py`: deterministic `@mlflow.genai.scorer` functions (`answer_correct`, `numeric_accurate`, `entity_accurate`, `zero_sql_errors`, `sql_call_count`, `sql_error_count`, `llm_turn_count`, `total_tokens`, `latency_seconds`) and `SCORER_DIRECTIONS`.
- `sql_client.py`: read-only SQL validator, forbidden-reference isolation check, running-warehouse auto-discovery, and `DatabricksSqlClient`.
- `run_eval.py`: CLI entrypoint running `mlflow.genai.evaluate()` for both modes, `mlflow.genai.compare_evaluations()`, Markdown comparison report output, and MLflow run artifact logging (`comparison_report.md`, `comparison_summary.json`).
