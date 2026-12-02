"""Unit tests for the MLflow spend agent eval (raw system tables vs dbt metric views)."""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

# Ensure databricks/demos/dbt is importable when pytest runs from any working directory.
DBT_ROOT = Path(__file__).resolve().parents[1]
if str(DBT_ROOT) not in sys.path:
    sys.path.insert(0, str(DBT_ROOT))

from evals.metric_views_spend.agent import (  # noqa: E402
    RAW_SYSTEM_TABLES,
    SpendSqlAgent,
    build_system_prompt,
    derive_unity_gateway_url,
    forbidden_references_for_mode,
)
from evals.metric_views_spend.benchmark import (  # noqa: E402
    SPEND_QUESTION_SPECS,
    build_eval_dataset,
    default_date_window,
)
from evals.metric_views_spend.charts import render_all_charts  # noqa: E402
from evals.metric_views_spend.pricing import (  # noqa: E402
    compute_cost_usd,
    display_name_for_model,
    lookup_model_pricing,
    provider_for_model,
)
from evals.metric_views_spend.run_eval import (  # noqa: E402
    format_comparison_markdown,
    parse_args,
)
from evals.metric_views_spend.scorers import (  # noqa: E402
    ALL_SCORERS,
    SCORER_DIRECTIONS,
    answer_correct,
    cost_usd,
    entities_match,
    normalize_entity,
    numbers_match,
    zero_sql_errors,
)
from evals.metric_views_spend.sql_client import (  # noqa: E402
    QueryResult,
    resolve_warehouse_id,
    validate_read_only_sql,
)
from evals.metric_views_spend.sweep import (  # noqa: E402
    annotate_pareto_flags,
    compute_pareto_frontier,
    format_sweep_markdown,
)


class _FakeSqlClient:
    """In-memory stub for DatabricksSqlClient."""

    def __init__(self, responses: list[QueryResult]) -> None:
        self._responses = list(responses)
        self.seen_sql: list[tuple[str, tuple[str, ...]]] = []

    def execute(
        self,
        sql: str,
        *,
        forbidden_references: tuple[str, ...] = (),
        max_rows: int | None = None,
    ) -> QueryResult:
        self.seen_sql.append((sql, forbidden_references))
        err = validate_read_only_sql(sql, forbidden_references=forbidden_references)
        if err:
            return QueryResult(
                sql=sql, columns=[], rows=[], row_count=0, truncated=False, elapsed_ms=1, error=err
            )
        return self._responses.pop(0)


def _fake_chat_response(
    *,
    content: str = "",
    tool_calls: list[dict[str, Any]] | None = None,
    prompt_tokens: int = 100,
    completion_tokens: int = 40,
) -> Any:
    tc_objs = []
    for i, tc in enumerate(tool_calls or []):
        tc_objs.append(
            SimpleNamespace(
                id=f"call_{i}",
                function=SimpleNamespace(name=tc["name"], arguments=json.dumps(tc["args"])),
            )
        )
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=content, tool_calls=tc_objs))],
        usage=SimpleNamespace(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
    )


def _fake_responses_api_response(
    *,
    output_text: str = "",
    tool_calls: list[dict[str, Any]] | None = None,
    input_tokens: int = 100,
    output_tokens: int = 40,
) -> Any:
    output = []
    for i, tc in enumerate(tool_calls or []):
        output.append(
            SimpleNamespace(
                type="function_call",
                call_id=f"fc_{i}",
                name=tc["name"],
                arguments=json.dumps(tc["args"]),
            )
        )
    return SimpleNamespace(
        output=output,
        output_text=output_text,
        usage=SimpleNamespace(input_tokens=input_tokens, output_tokens=output_tokens),
    )


class _FakeOpenAI:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []
        self.chat = SimpleNamespace(
            completions=SimpleNamespace(create=self._create),
        )
        self.responses = SimpleNamespace(create=self._create)

    def _create(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return self._responses.pop(0)


def test_validate_read_only_sql_allows_select_with_describe_and_blocks_writes() -> None:
    assert validate_read_only_sql("SELECT 1") is None
    assert validate_read_only_sql("-- comment\nWITH x AS (SELECT 1) SELECT * FROM x;") is None
    assert validate_read_only_sql("DESCRIBE TABLE rpw_prod.metric_views.billing_usage_metrics") is None

    assert validate_read_only_sql("") is not None
    assert validate_read_only_sql("DROP TABLE foo") is not None
    assert validate_read_only_sql("SELECT 1; SELECT 2") is not None
    assert validate_read_only_sql("SELECT * FROM t WHERE x = 1; DELETE FROM t") is not None
    assert (
        validate_read_only_sql(
            "SELECT * FROM rpw_prod.metric_views.billing_usage_metrics",
            forbidden_references=("billing_usage_metrics",),
        )
        is not None
    )


def test_derive_unity_gateway_url_across_clouds() -> None:
    aws_ws = SimpleNamespace(
        get_workspace_id=lambda: 123456789,
        config=SimpleNamespace(host="https://example.cloud.databricks.com"),
    )
    az_ws = SimpleNamespace(
        get_workspace_id=lambda: 987654321,
        config=SimpleNamespace(host="https://adb-987654321.1.azuredatabricks.net"),
    )
    gcp_ws = SimpleNamespace(
        get_workspace_id=lambda: 555555555,
        config=SimpleNamespace(host="https://555555555.gcp.databricks.com"),
    )
    assert derive_unity_gateway_url(aws_ws) == "https://123456789.ai-gateway.cloud.databricks.com/mlflow/v1"  # type: ignore[arg-type]
    assert derive_unity_gateway_url(az_ws) == "https://987654321.ai-gateway.azuredatabricks.net/mlflow/v1"  # type: ignore[arg-type]
    assert derive_unity_gateway_url(gcp_ws) == "https://555555555.ai-gateway.gcp.databricks.com/mlflow/v1"  # type: ignore[arg-type]


def test_mode_prompts_and_isolation_boundaries_are_symmetric_and_disjoint() -> None:
    mv_fqn = "rpw_prod.metric_views.billing_usage_metrics"
    raw_prompt = build_system_prompt("raw_system_tables", metric_view_fqn=mv_fqn)
    mv_prompt = build_system_prompt("metric_views", metric_view_fqn=mv_fqn)

    for tbl in RAW_SYSTEM_TABLES:
        assert tbl in raw_prompt
        assert tbl not in mv_prompt
    assert mv_fqn in mv_prompt
    assert mv_fqn not in raw_prompt

    raw_forbidden = forbidden_references_for_mode("raw_system_tables", metric_view_fqn=mv_fqn)
    mv_forbidden = forbidden_references_for_mode("metric_views", metric_view_fqn=mv_fqn)

    assert validate_read_only_sql(f"SELECT * FROM {mv_fqn}", forbidden_references=raw_forbidden) is not None
    assert (
        validate_read_only_sql(
            "SELECT * FROM system.billing.usage", forbidden_references=mv_forbidden
        )
        is not None
    )


def test_benchmark_specs_are_unique_and_well_formed() -> None:
    case_ids = [s.case_id for s in SPEND_QUESTION_SPECS]
    assert len(case_ids) == len(set(case_ids))
    assert len(case_ids) >= 10
    specs_by_id = {s.case_id: s for s in SPEND_QUESTION_SPECS}
    # Verify q06 prompt + ground-truth SQL are explicitly aligned on SQL product scope.
    assert "SQL billing origin product" in specs_by_id["q06_top_warehouse_size"].question_template
    assert "`Billing Origin Product` = 'SQL'" in specs_by_id["q06_top_warehouse_size"].ground_truth_sql_template
    # Verify q07 explicitly names classic-compute product scope.
    assert "JOBS, ALL_PURPOSE, and DLT" in specs_by_id["q07_top_cluster_owner"].question_template

    for spec in SPEND_QUESTION_SPECS:
        rendered_q = spec.question_template.format(start_date="2026-11-23", end_date="2026-11-29")
        rendered_sql = spec.ground_truth_sql_template.format(
            metric_view="cat.sch.billing_usage_metrics",
            start_date="2026-11-23",
            end_date="2026-11-29",
        )
        assert "2026-11-23" in rendered_q and "2026-11-29" in rendered_q
        assert "MEASURE(" in rendered_sql
        assert validate_read_only_sql(rendered_sql) is None


def test_default_date_window_ends_yesterday() -> None:
    start, end = default_date_window(days=7, reference_date=date(2026, 11, 30))
    assert (start, end) == ("2026-11-23", "2026-11-29")


def test_build_eval_dataset_skips_empty_questions_and_parses_values() -> None:
    specs = SPEND_QUESTION_SPECS[:3]
    fake_sql = _FakeSqlClient(
        [
            QueryResult("sql1", ["expected_number"], [["1234.56"]], 1, False, 10),
            QueryResult("sql2", ["expected_entity", "expected_number"], [["SQL", "500.00"]], 1, False, 10),
            QueryResult("sql3", ["expected_entity", "expected_number"], [], 0, False, 10),
        ]
    )
    rows = build_eval_dataset(
        fake_sql,  # type: ignore[arg-type]
        metric_view_fqn="rpw_prod.metric_views.billing_usage_metrics",
        start_date="2026-11-23",
        end_date="2026-11-29",
        specs=specs,
    )
    assert len(rows) == 2
    assert rows[0]["expectations"]["expected_number"] == pytest.approx(1234.56)
    assert "expected_entity" not in rows[0]["expectations"]
    assert all(v is not None for row in rows for v in row["expectations"].values())
    assert rows[1]["expectations"]["expected_entity"] == "SQL"
    assert rows[1]["expectations"]["expected_number"] == pytest.approx(500.0)


def test_pricing_and_cost_usd_helpers() -> None:
    p = lookup_model_pricing("system.ai.gpt-6-2-sol")
    assert p is not None
    assert p.input_usd_per_mtok == 2.0
    assert p.output_usd_per_mtok == 10.0
    assert display_name_for_model("system.ai.gpt-6-2-sol") == "GPT-6.2 Sol"
    assert provider_for_model("system.ai.gpt-6-2-sol") == "openai"
    assert provider_for_model("databricks-claude-sonnet-5-5") == "anthropic"

    c = compute_cost_usd("databricks-claude-haiku-5-5", prompt_tokens=10_000, completion_tokens=2_000)
    assert c == pytest.approx(0.002)
    assert compute_cost_usd("unknown-model", prompt_tokens=100, completion_tokens=50) is None
    assert cost_usd(outputs={"cost_usd": 0.012345}) == pytest.approx(0.012345)


def test_scorers_numeric_entity_and_composite() -> None:
    assert normalize_entity("  `SQL` ") == "sql"
    assert entities_match("Serverless Starter Warehouse", "serverless starter warehouse")
    assert not entities_match("JOBS", "SQL")

    ok, err = numbers_match(100.5, 100.0, rel_tol=0.01)
    assert ok and err is not None and err < 0.01
    ok_bad, _ = numbers_match(300.0, 100.0, rel_tol=0.01)
    assert not ok_bad
    ok_missing, err_missing = numbers_match(None, 100.0)
    assert not ok_missing and err_missing is None

    fb_pass = answer_correct(
        outputs={"primary_entity": "APPS", "primary_number": 1453872.0},
        expectations={"expected_entity": "APPS", "expected_number": 1453872.77, "tolerance_rel": 0.01},
    )
    assert fb_pass.value is True

    fb_fail = answer_correct(
        outputs={"primary_entity": "APPS", "primary_number": 4500000.0},
        expectations={"expected_entity": "APPS", "expected_number": 1453872.77, "tolerance_rel": 0.01},
    )
    assert fb_fail.value is False

    fb_zero = zero_sql_errors(outputs={"sql_errors": 0, "sql_calls": 2})
    assert fb_zero.value is True
    fb_err = zero_sql_errors(outputs={"sql_errors": 2, "sql_calls": 4})
    assert fb_err.value is False

    scorer_names = {s.name for s in ALL_SCORERS}
    assert scorer_names == set(SCORER_DIRECTIONS.keys())


def test_agent_responses_api_loop_tracks_cost_and_errors() -> None:
    mv_fqn = "rpw_prod.metric_views.billing_usage_metrics"
    fake_sql = _FakeSqlClient(
        [
            QueryResult(
                f"SELECT MEASURE(`List Cost (USD)`) FROM {mv_fqn}",
                ["cost"],
                [["3710597.75"]],
                1,
                False,
                25,
            )
        ]
    )
    fake_llm = _FakeOpenAI(
        [
            # Turn 1: tries forbidden system table (caught by isolation guard -> 1 SQL error)
            _fake_responses_api_response(
                tool_calls=[
                    {"name": "run_sql", "args": {"sql": "SELECT COUNT(*) FROM system.billing.usage"}}
                ],
                input_tokens=1_000,
                output_tokens=100,
            ),
            # Turn 2: queries the metric view cleanly
            _fake_responses_api_response(
                tool_calls=[
                    {
                        "name": "run_sql",
                        "args": {"sql": f"SELECT MEASURE(`List Cost (USD)`) FROM {mv_fqn}"},
                    }
                ],
                input_tokens=2_000,
                output_tokens=200,
            ),
            # Turn 3: submits structured answer
            _fake_responses_api_response(
                tool_calls=[
                    {
                        "name": "submit_answer",
                        "args": {
                            "answer_summary": "Total spend was $3,710,597.75.",
                            "primary_number": 3710597.75,
                            "primary_entity": None,
                            "final_sql": f"SELECT MEASURE(`List Cost (USD)`) FROM {mv_fqn}",
                        },
                    }
                ],
                input_tokens=3_000,
                output_tokens=300,
            ),
        ]
    )
    agent = SpendSqlAgent(
        mode="metric_views",
        model="system.ai.gpt-6-2-sol",
        openai_client=fake_llm,  # type: ignore[arg-type]
        sql_client=fake_sql,  # type: ignore[arg-type]
        metric_view_fqn=mv_fqn,
        api_mode="responses",
        reasoning_effort="low",
    )
    out = agent.ask("What was total spend?", case_id="q01_total_list_cost")
    assert out["primary_number"] == pytest.approx(3710597.75)
    assert out["primary_entity"] is None
    assert out["sql_calls"] == 2
    assert out["sql_errors"] == 1
    assert out["llm_turns"] == 3
    assert out["prompt_tokens"] == 6_000
    assert out["completion_tokens"] == 600
    assert out["total_tokens"] == 6_600
    # 6000 in @ $2/M + 600 out @ $10/M = $0.012 + $0.006 = $0.018
    assert out["cost_usd"] == pytest.approx(0.018)
    assert "temperature" not in fake_llm.calls[0]
    assert fake_llm.calls[0]["reasoning"] == {"effort": "low"}


def test_agent_chat_fallback_loop_tracks_sql_errors_and_submits_structured_answer() -> None:
    mv_fqn = "rpw_prod.metric_views.billing_usage_metrics"
    fake_sql = _FakeSqlClient(
        [
            QueryResult(
                f"SELECT MEASURE(`List Cost (USD)`) FROM {mv_fqn}",
                ["cost"],
                [["3710597.75"]],
                1,
                False,
                25,
            )
        ]
    )
    fake_llm = _FakeOpenAI(
        [
            _fake_chat_response(
                tool_calls=[
                    {"name": "run_sql", "args": {"sql": "SELECT COUNT(*) FROM system.billing.usage"}}
                ],
                prompt_tokens=200,
                completion_tokens=30,
            ),
            _fake_chat_response(
                tool_calls=[
                    {
                        "name": "run_sql",
                        "args": {"sql": f"SELECT MEASURE(`List Cost (USD)`) FROM {mv_fqn}"},
                    }
                ],
                prompt_tokens=300,
                completion_tokens=40,
            ),
            _fake_chat_response(
                tool_calls=[
                    {
                        "name": "submit_answer",
                        "args": {
                            "answer_summary": "Total spend was $3,710,597.75.",
                            "primary_number": 3710597.75,
                            "primary_entity": None,
                            "final_sql": f"SELECT MEASURE(`List Cost (USD)`) FROM {mv_fqn}",
                        },
                    }
                ],
                prompt_tokens=350,
                completion_tokens=50,
            ),
        ]
    )
    agent = SpendSqlAgent(
        mode="metric_views",
        model="databricks-claude-sonnet-4-6",
        openai_client=fake_llm,  # type: ignore[arg-type]
        sql_client=fake_sql,  # type: ignore[arg-type]
        metric_view_fqn=mv_fqn,
        api_mode="chat",
    )
    out = agent.ask("What was total spend?", case_id="q01_total_list_cost")
    assert out["primary_number"] == pytest.approx(3710597.75)
    assert out["sql_calls"] == 2
    assert out["sql_errors"] == 1
    assert out["llm_turns"] == 3
    assert out["total_tokens"] == 200 + 30 + 300 + 40 + 350 + 50


def test_resolve_warehouse_id_prefers_running_non_mlflow_warehouse() -> None:
    fake_ws = SimpleNamespace(
        warehouses=SimpleNamespace(
            list=lambda: [
                SimpleNamespace(id="wh_mlflow", name="MLflow Managed Warehouse", state="RUNNING"),
                SimpleNamespace(id="wh_stopped", name="dbt_wh", state="STOPPED"),
                SimpleNamespace(id="wh_running", name="Analytics WH", state="RUNNING"),
            ]
        )
    )
    assert resolve_warehouse_id(fake_ws) == "wh_running"  # type: ignore[arg-type]
    assert resolve_warehouse_id(fake_ws, "/sql/1.0/warehouses/abc123") == "abc123"  # type: ignore[arg-type]


def test_extract_per_case_rows_handles_json_encoded_trace_columns() -> None:
    import pandas as pd

    from evals.metric_views_spend.run_eval import _extract_per_case_rows

    eval_data = [
        {
            "inputs": {"case_id": "q01", "question": "Total spend?"},
            "expectations": {
                "category": "price_join",
                "expected_number": 100.0,
            },
        }
    ]
    raw_df = pd.DataFrame(
        [
            {
                "request": json.dumps({"case_id": "q01", "question": "Total spend?"}),
                "response": json.dumps(
                    {"primary_number": 300.0, "sql_calls": 5, "sql_errors": 1}
                ),
                "assessments": [
                    {"assessment_name": "answer_correct", "feedback": {"value": False}}
                ],
            }
        ]
    )
    mv_df = pd.DataFrame(
        [
            {
                "request": json.dumps({"case_id": "q01", "question": "Total spend?"}),
                "response": json.dumps(
                    {"primary_number": 100.0, "sql_calls": 2, "sql_errors": 0}
                ),
                "assessments": [
                    {"assessment_name": "answer_correct", "feedback": {"value": True}}
                ],
            }
        ]
    )
    rows = _extract_per_case_rows(eval_data, raw_df, mv_df)
    assert len(rows) == 1
    assert rows[0]["raw_correct"] is False
    assert rows[0]["mv_correct"] is True
    assert rows[0]["raw_sql_calls"] == 5
    assert rows[0]["raw_sql_errors"] == 1
    assert rows[0]["mv_sql_calls"] == 2
    assert rows[0]["mv_answer"] == "100.00"


def test_pareto_frontier_and_chart_rendering(tmp_path: Path) -> None:
    front = compute_pareto_frontier(
        [
            ("a", 0.001, 0.80),
            ("b", 0.005, 0.75),  # dominated by a
            ("c", 0.010, 1.00),
            ("d", 0.020, 1.00),  # dominated by c
        ]
    )
    assert front == {"a", "c"}

    sample_cases_raw = [
        {"case_id": "q01_total_list_cost", "category": "price_join", "answer_correct": True},
        {"case_id": "q09_large_worker_cluster_spend", "category": "multi_hop_flake", "answer_correct": False},
    ]
    sample_cases_mv = [
        {"case_id": "q01_total_list_cost", "category": "price_join", "answer_correct": True},
        {"case_id": "q09_large_worker_cluster_spend", "category": "multi_hop_flake", "answer_correct": True},
    ]
    results: dict[str, Any] = {
        "api_mode": "responses",
        "question_count": 2,
        "window": {"start": "2026-11-23", "end": "2026-11-29"},
        "models": {
            "databricks-claude-haiku-5-5": {
                "display_name": "Claude Haiku 5.5",
                "provider": "anthropic",
                "runs": {
                    "raw_system_tables": {
                        "summary": {
                            "n_questions": 2, "n_correct": 1, "accuracy": 0.5,
                            "mean_cost_usd": 0.004, "suite_cost_usd": 0.008,
                            "mean_sql_calls": 5.0, "suite_sql_errors": 2,
                            "mean_latency_s": 40.0,
                        },
                        "cases": sample_cases_raw,
                    },
                    "metric_views": {
                        "summary": {
                            "n_questions": 2, "n_correct": 2, "accuracy": 1.0,
                            "mean_cost_usd": 0.0015, "suite_cost_usd": 0.003,
                            "mean_sql_calls": 2.0, "suite_sql_errors": 0,
                            "mean_latency_s": 25.0,
                        },
                        "cases": sample_cases_mv,
                    },
                },
            },
            "system.ai.gpt-6-2-sol": {
                "display_name": "GPT-6.2 Sol",
                "provider": "openai",
                "runs": {
                    "raw_system_tables": {
                        "summary": {
                            "n_questions": 2, "n_correct": 1, "accuracy": 0.5,
                            "mean_cost_usd": 0.02, "suite_cost_usd": 0.04,
                            "mean_sql_calls": 4.0, "suite_sql_errors": 1,
                            "mean_latency_s": 35.0,
                        },
                        "cases": sample_cases_raw,
                    },
                    "metric_views": {
                        "summary": {
                            "n_questions": 2, "n_correct": 2, "accuracy": 1.0,
                            "mean_cost_usd": 0.012, "suite_cost_usd": 0.024,
                            "mean_sql_calls": 2.0, "suite_sql_errors": 0,
                            "mean_latency_s": 22.0,
                        },
                        "cases": sample_cases_mv,
                    },
                },
            },
        },
    }
    annotate_pareto_flags(results)
    assert results["models"]["databricks-claude-haiku-5-5"]["runs"]["metric_views"]["summary"]["pareto_cost"] is True
    assert results["models"]["system.ai.gpt-6-2-sol"]["runs"]["metric_views"]["summary"]["pareto_latency"] is True

    md = format_sweep_markdown(results)
    assert "Claude Haiku 5.5" in md and "GPT-6.2 Sol" in md

    paths = render_all_charts(results, tmp_path, public_safe=True)
    assert len(paths) == 5
    for p in paths:
        assert p.exists() and p.stat().st_size > 10_000


def test_format_comparison_markdown_and_cli_args() -> None:
    args = parse_args(["--model", "system.ai.gpt-6-2-sol", "--api-mode", "responses", "--days", "14", "--limit", "4"])
    assert args.model == "system.ai.gpt-6-2-sol"
    assert args.api_mode == "responses"
    assert args.days == 14
    assert args.limit == 4

    md = format_comparison_markdown(
        model="system.ai.gpt-6-2-sol",
        metric_view_fqn="rpw_prod.metric_views.billing_usage_metrics",
        start_date="2026-11-23",
        end_date="2026-11-29",
        raw_metrics={"answer_correct/mean": 0.25, "sql_call_count/mean": 4.5, "cost_usd/mean": 0.02},
        mv_metrics={"answer_correct/mean": 1.0, "sql_call_count/mean": 2.0, "cost_usd/mean": 0.01},
        comparison_df=None,
        per_case_rows=[
            {
                "case_id": "q01_total_list_cost",
                "category": "price_join",
                "expected_entity": None,
                "expected_number": 3710597.75,
                "raw_correct": False,
                "mv_correct": True,
                "raw_answer": "11,986,048.24",
                "mv_answer": "3,710,597.75",
                "raw_sql_calls": 4,
                "raw_sql_errors": 1,
                "mv_sql_calls": 2,
                "mv_sql_errors": 0,
            }
        ],
    )
    assert "25.0%" in md and "100.0%" in md and "+75.0 pp" in md
    assert "$0.0200" in md and "$0.0100" in md
    assert "q01_total_list_cost" in md
