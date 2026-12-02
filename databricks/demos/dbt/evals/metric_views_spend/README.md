# Metric Views vs. Raw `system.*` Tables — MLflow Spend Agent Eval

An A/B MLflow GenAI evaluation that runs the **exact same LLM, prompt structure, tool loop, and Databricks SQL warehouse** on 12 common Databricks FinOps / spend questions across two data layers:

1. **Baseline (`raw_system_tables`)**: queries raw `system.billing.*`, `system.compute.*`, `system.lakeflow.*`, `system.access.*`, and `system.serving.*` tables directly.
2. **Candidate (`metric_views`)**: queries the dbt-managed Unity Catalog metric view (`models/metric_views/billing_usage_metrics.sql`).

Requests route through **Databricks Unity Gateway** (`https://<workspace_id>.ai-gateway.cloud.databricks.com/mlflow/v1`) using the **OpenAI Responses API** by default — one unified tool-calling interface across Anthropic and OpenAI Foundation Models, including Unity-Gateway-only models like `system.ai.gpt-6-2-sol` (legacy `/serving-endpoints` `/chat/completions` remains available via `--api-mode chat`).

## Why this eval exists

Raw Databricks system tables encode non-trivial semantics that SQL agents routinely get wrong:
- **List-price history fan-out**: joining `system.billing.list_prices` without exact point-in-time bounds (`price_start_time` / `price_end_time`) and `cloud`/`usage_unit` predicates causes double-counting or wrong rates.
- **SCD Type-2 dimension joins**: `system.lakeflow.jobs`, `system.lakeflow.pipelines`, `system.compute.warehouses`, and `system.compute.clusters` require `LEAD(change_time)` effective-window joins.
- **Multi-hop flake joins**: answering cluster hardware questions (e.g., worker vCPU >= 16) requires joining `usage -> SCD clusters -> system.compute.node_types`.
- **Ratio & product-scoping traps**: weighted cost per DBU is `SUM(cost) / SUM(usage_quantity)`, not `AVG(price)`.

The dbt metric view encodes those joins and measures once under version control. This eval quantifies accuracy, USD token cost, SQL calls, and latency in MLflow.

## 6-Model Unity Gateway Results (`2026-11-23`..`2026-11-29`, 12 questions)

Every model was evaluated sequentially against the same SQL warehouse via Databricks Unity Gateway (Responses API). **All 6 models reach 100% (12/12) accuracy on dbt Metric Views** (+8.3 to +33.3 pp lift over raw `system.*` tables), with **zero SQL errors** across every Metric View run and **no raw-table configuration making the cost-vs-accuracy Pareto frontier**.

![Cost vs. accuracy Pareto frontier across 6 Foundation Models and 2 data layers](charts/01_pareto_cost_vs_accuracy.png)

![Accuracy lift dumbbell per model from raw system tables to dbt metric views](charts/02_accuracy_dumbbell_by_model.png)

![Efficiency small multiples: cost per question, SQL calls, and latency](charts/03_efficiency_small_multiples.png)

![Per-question pass/fail matrix grouped by semantic trap](charts/04_question_difficulty_heatmap.png)

![Latency vs. accuracy Pareto frontier](charts/05_pareto_latency_vs_accuracy.png)

### Equivalent Data Table

| Model | Layer | Accuracy | Cost / q | Suite cost (12q) | SQL calls / q | SQL errors | Avg latency | Pareto |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Claude Haiku 5.5 | Raw `system.*` | 66.7% (8/12) | $0.0036 | $0.0433 | 5.25 | 2 | 44.3s | — |
| Claude Haiku 5.5 | **dbt Metric View** | **100.0% (12/12)** | **$0.0014** | **$0.0164** | **2.17** | **0** | **32.7s** | — |
| Claude Sonnet 5.5 | Raw `system.*` | 91.7% (11/12) | $0.0348 | $0.4181 | 4.00 | 0 | 35.8s | — |
| Claude Sonnet 5.5 | **dbt Metric View** | **100.0% (12/12)** | **$0.0223** | **$0.2677** | **2.00** | **0** | **29.6s** | **Latency** |
| Claude Opus 5.5 | Raw `system.*` | 83.3% (10/12) | $0.0566 | $0.6792 | 2.25 | 0 | 33.2s | — |
| Claude Opus 5.5 | **dbt Metric View** | **100.0% (12/12)** | **$0.0456** | **$0.5477** | **2.00** | **0** | **32.7s** | — |
| GPT-6 Luna | Raw `system.*` | 75.0% (9/12) | $0.0017 | $0.0203 | 4.58 | 1 | 37.4s | — |
| GPT-6 Luna | **dbt Metric View** | **100.0% (12/12)** | **$0.0008** | **$0.0090** | **2.58** | **0** | 49.7s | **Cost** |
| GPT-6.1 Terra | Raw `system.*` | 75.0% (9/12) | $0.0197 | $0.2362 | 5.83 | 0 | 68.4s | — |
| GPT-6.1 Terra | **dbt Metric View** | **100.0% (12/12)** | **$0.0126** | **$0.1508** | **2.08** | **0** | **34.9s** | — |
| GPT-6.2 Sol | Raw `system.*` | 75.0% (9/12) | $0.0100 | $0.1200 | 1.67 | 0 | 24.4s | Latency |
| GPT-6.2 Sol | **dbt Metric View** | **100.0% (12/12)** | $0.0110 | $0.1322 | 2.08 | **0** | 32.7s | — |

### Key Takeaways

- **The semantic layer dominates model size:** `GPT-6 Luna + Metric View` hits **100% (12/12) at $0.0008/question** (less than a penny for the whole 12-question suite) — beating `Claude Opus 5.5 + Raw system.*` (83.3% at $0.0566/question) at **1/71st the cost**.
- **Best overall production balance:** `Claude Haiku 5.5 + Metric View` delivers **100% (12/12) at $0.0014/question and 32.7s/question** (-61% cost, -59% SQL calls, -26% latency vs. Haiku Raw).
- **Fastest 100% configuration:** `Claude Sonnet 5.5 + Metric View` hits **100% (12/12) at 29.6s/question** with exactly 2.00 SQL calls/question (`DESCRIBE` + single `MEASURE(...)` query).
- **The multi-hop flake trap (`q09_large_worker_cluster_spend`):** **0/6 models** pass on raw `system.*` tables (`usage -> SCD clusters -> node_types`); **6/6 models** pass on the dbt Metric View.

## Quick start

### Single-model A/B evaluation

```bash
cd databricks/demos/dbt
make metric-views-eval
```

Override defaults via `EVAL_ARGS`:

```bash
# Run any Unity Gateway model (including Unity-Gateway-only models like system.ai.gpt-6-2-sol)
DATABRICKS_CONFIG_PROFILE=DEFAULT make metric-views-eval \
  EVAL_ARGS="--profile DEFAULT --model system.ai.gpt-6-2-sol --reasoning-effort low \
             --metric-view <catalog>.metric_views.billing_usage_metrics \
             --start-date 2026-11-23 --end-date 2026-11-29 \
             --uc-trace-schema <catalog>.<schema> \
             --report-path /tmp/metric_views_eval_report.md"

# Fast 3-question check against a local SQLite MLflow store
make metric-views-eval EVAL_ARGS="--limit 3 --local-tracking-uri sqlite:///mlflow_eval.db"

# Legacy /serving-endpoints Chat Completions fallback
make metric-views-eval EVAL_ARGS="--api-mode chat --model databricks-claude-sonnet-4-6"
```

### Multi-model sweep & Pareto charts

```bash
cd databricks/demos/dbt
make metric-views-sweep \
  SWEEP_ARGS="--metric-view <catalog>.metric_views.billing_usage_metrics \
              --start-date 2026-11-23 --end-date 2026-11-29 \
              --output-dir evals/metric_views_spend/artifacts/my_sweep"
```

Pass `--resume` to resume an interrupted sweep from `results.json`, or re-render charts from any existing `results.json`:

```bash
uv run --extra eval python -m evals.metric_views_spend.charts \
  --results evals/metric_views_spend/artifacts/my_sweep/results.json \
  --output-dir evals/metric_views_spend/artifacts/my_sweep
```

## Architecture

- `benchmark.py`: 12 spend question specs (`SPEND_QUESTION_SPECS`) + `build_eval_dataset()`, which computes ground truth live against the deployed metric view so nothing workspace-specific is hardcoded.
- `agent.py`: `SpendSqlAgent` (`raw_system_tables` vs `metric_views`), Unity Gateway Responses API client (`derive_unity_gateway_url` + `make_openai_client`, with `--api-mode chat` fallback), read-only `run_sql` + `submit_answer` tool loop, strict cross-layer isolation guard, and `@mlflow.trace` spans (`AGENT` -> `LLM` + `TOOL`).
- `pricing.py`: Databricks Standard Pay-Per-Token list pricing (`$0.07/DBU`), display/provider metadata, and `compute_cost_usd()`.
- `scorers.py`: deterministic `@mlflow.genai.scorer` functions (`answer_correct`, `numeric_accurate`, `entity_accurate`, `zero_sql_errors`, `sql_call_count`, `sql_error_count`, `llm_turn_count`, `total_tokens`, `cost_usd`, `latency_seconds`) and `SCORER_DIRECTIONS`.
- `sql_client.py`: read-only SQL validator, forbidden-reference isolation check, running-warehouse auto-discovery, and `DatabricksSqlClient`.
- `run_eval.py`: single-model CLI entrypoint running `mlflow.genai.evaluate()` for both modes, `mlflow.genai.compare_evaluations()`, Markdown comparison report output, and MLflow run artifact logging (`comparison_report.md`, `comparison_summary.json`).
- `sweep.py`: sequential multi-model sweep runner with incremental `results.json` persistence (`--resume`), Pareto frontier calculation, and Markdown summary output.
- `charts.py`: dataviz-compliant 220 dpi Matplotlib chart generator (validated high-contrast OKLab-separated palette, double-encoded provider shapes + layer fills, conclusion-first headlines, zero-baseline bars, and automatic label collision avoidance).
