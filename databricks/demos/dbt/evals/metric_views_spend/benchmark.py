"""Common Databricks spend questions and live ground-truth SQL builder.

Every question has a verified reference SQL query against the deployed
`billing_usage_metrics` metric view so ground truth is computed live for any
Databricks workspace and date window (nothing workspace-specific is hardcoded).
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

from .sql_client import DatabricksSqlClient


@dataclass(frozen=True)
class SpendQuestionSpec:
    """Definition of one spend-analytics eval case."""

    case_id: str
    category: str
    failure_mode_tested: str
    question_template: str
    ground_truth_sql_template: str
    answer_type: str  # "number" | "entity_and_number" | "entity"
    unit: str = "USD"
    tolerance_rel: float = 0.01  # 1% relative numeric tolerance


# 12 common Databricks FinOps / spend questions ordered from foundational to multi-hop SCD joins.
SPEND_QUESTION_SPECS: tuple[SpendQuestionSpec, ...] = (
    SpendQuestionSpec(
        case_id="q01_total_list_cost",
        category="price_join",
        failure_mode_tested=(
            "Point-in-time list_prices join (missing price window causes ~3x fan-out) "
            "+ effective_list.default"
        ),
        question_template=(
            "What was our total Databricks list-price spend in USD from {start_date} "
            "through {end_date} (inclusive)?"
        ),
        ground_truth_sql_template=(
            "SELECT ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}'"
        ),
        answer_type="number",
    ),
    SpendQuestionSpec(
        case_id="q02_top_product_spend",
        category="product_attribution",
        failure_mode_tested="Correct billing_origin_product rollup with non-fanout list_prices join",
        question_template=(
            "Which Databricks product (billing origin product) had the highest list-price spend "
            "in USD from {start_date} through {end_date} (inclusive), and what was its total spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Billing Origin Product` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Billing Origin Product` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q03_top_workspace_spend",
        category="workspace_enrichment",
        failure_mode_tested=(
            "Joining system.access.workspaces_latest for human workspace name "
            "without dropping or duplicating rows"
        ),
        question_template=(
            "Which workspace (by human-readable workspace name, not workspace ID) had the highest "
            "list-price spend in USD from {start_date} through {end_date} (inclusive), "
            "and how much did it spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Workspace Name` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Workspace Name` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q04_top_job_spend",
        category="scd_join",
        failure_mode_tested=(
            "SCD Type-2 lead() window join on system.lakeflow.jobs + JOBS product scope "
            "+ usage_metadata.job_id"
        ),
        question_template=(
            "Which Databricks job (by job name) incurred the highest list-price spend in USD "
            "from {start_date} through {end_date} (inclusive), and what was its spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Job Name` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Job Name` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q05_top_warehouse_name",
        category="scd_join",
        failure_mode_tested="SCD Type-2 join on system.compute.warehouses via usage_metadata.warehouse_id",
        question_template=(
            "Which SQL warehouse name had the highest list-price spend in USD "
            "from {start_date} through {end_date} (inclusive), and what was its spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Warehouse Name` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Warehouse Name` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q06_top_warehouse_size",
        category="scd_join",
        failure_mode_tested=(
            "Point-in-time warehouse_size attribution when warehouses resize over time "
            "+ SQL product scope"
        ),
        question_template=(
            "Within the SQL billing origin product, which SQL warehouse size "
            "(e.g., SMALL, MEDIUM, LARGE, 4X_LARGE) accounted for the highest list-price spend "
            "in USD from {start_date} through {end_date} (inclusive), and what was its spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Warehouse Size` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Billing Origin Product` = 'SQL' "
            "AND `Warehouse Size` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q07_top_cluster_owner",
        category="scd_join",
        failure_mode_tested=(
            "SCD join on system.compute.clusters + classic-product filter (JOBS/ALL_PURPOSE/DLT)"
        ),
        question_template=(
            "Across classic-compute products (JOBS, ALL_PURPOSE, and DLT), which cluster owner "
            "incurred the highest list-price spend in USD from {start_date} through {end_date} "
            "(inclusive), and how much was that spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Cluster Owner` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Cluster Owner` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q08_top_pipeline_spend",
        category="scd_join",
        failure_mode_tested=(
            "SCD join on system.lakeflow.pipelines via usage_metadata.dlt_pipeline_id "
            "+ DLT product filter"
        ),
        question_template=(
            "Which Lakeflow / DLT pipeline (by pipeline name) had the highest list-price spend "
            "in USD from {start_date} through {end_date} (inclusive), and what was its spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `Pipeline Name` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Pipeline Name` IS NOT NULL "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q09_large_worker_cluster_spend",
        category="multi_hop_flake",
        failure_mode_tested=(
            "2-hop flake join: usage -> SCD clusters -> system.compute.node_types "
            "for worker core count"
        ),
        question_template=(
            "What was the total list-price spend in USD from {start_date} through {end_date} "
            "(inclusive) on clusters whose worker node type has at least 16 vCPU cores?"
        ),
        ground_truth_sql_template=(
            "SELECT ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Cluster Worker Cores` >= 16"
        ),
        answer_type="number",
    ),
    SpendQuestionSpec(
        case_id="q10_top_sql_sku",
        category="product_attribution",
        failure_mode_tested="Filtering billing_origin_product='SQL' + point-in-time list_prices join by sku_name",
        question_template=(
            "Within the SQL billing origin product, which SKU had the highest list-price spend "
            "in USD from {start_date} through {end_date} (inclusive), and what was its spend?"
        ),
        ground_truth_sql_template=(
            "SELECT `SKU` AS expected_entity, "
            "ROUND(MEASURE(`List Cost (USD)`), 2) AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Billing Origin Product` = 'SQL' "
            "GROUP BY ALL ORDER BY expected_number DESC LIMIT 1"
        ),
        answer_type="entity_and_number",
    ),
    SpendQuestionSpec(
        case_id="q11_jobs_effective_rate",
        category="ratio_measure",
        failure_mode_tested="Weighted average cost per DBU = SUM(cost) / SUM(usage_quantity), not AVG(price)",
        question_template=(
            "What was the weighted average list-price cost per DBU (in USD per DBU, to 4 decimal "
            "places) for the JOBS billing origin product from {start_date} through {end_date} "
            "(inclusive)?"
        ),
        ground_truth_sql_template=(
            "SELECT ROUND(MEASURE(`List Cost (USD)`) / NULLIF(MEASURE(`Usage Quantity`), 0), 4) "
            "AS expected_number "
            "FROM {metric_view} "
            "WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "AND `Billing Origin Product` = 'JOBS'"
        ),
        answer_type="number",
        unit="USD/DBU",
        tolerance_rel=0.01,
    ),
    SpendQuestionSpec(
        case_id="q12_sql_vs_jobs_ratio",
        category="ratio_measure",
        failure_mode_tested="Cross-product spend comparison without double-counting price history",
        question_template=(
            "From {start_date} through {end_date} (inclusive), how many times larger was SQL "
            "list-price spend compared to JOBS list-price spend (SQL spend divided by JOBS spend)?"
        ),
        ground_truth_sql_template=(
            "WITH by_prod AS ("
            "  SELECT `Billing Origin Product` AS prod, MEASURE(`List Cost (USD)`) AS cost "
            "  FROM {metric_view} "
            "  WHERE `Usage Date` BETWEEN '{start_date}' AND '{end_date}' "
            "  AND `Billing Origin Product` IN ('SQL', 'JOBS') "
            "  GROUP BY ALL"
            ") "
            "SELECT ROUND("
            "  MAX(CASE WHEN prod = 'SQL' THEN cost END) / "
            "  NULLIF(MAX(CASE WHEN prod = 'JOBS' THEN cost END), 0), "
            "  2"
            ") AS expected_number FROM by_prod"
        ),
        answer_type="number",
        unit="ratio",
        tolerance_rel=0.02,
    ),
)


def default_date_window(days: int = 7, reference_date: date | None = None) -> tuple[str, str]:
    """Return an inclusive (start_date, end_date) window ending yesterday (settled billing data)."""
    end = (reference_date or date.today()) - timedelta(days=1)
    start = end - timedelta(days=max(days - 1, 0))
    return start.isoformat(), end.isoformat()


def build_eval_dataset(
    sql_client: DatabricksSqlClient,
    *,
    metric_view_fqn: str,
    start_date: str,
    end_date: str,
    specs: tuple[SpendQuestionSpec, ...] = SPEND_QUESTION_SPECS,
    max_workers: int = 4,
) -> list[dict[str, Any]]:
    """Compute live ground truth for each benchmark question and return MLflow eval rows.

    Questions whose ground-truth query returns NULL/empty on a given workspace (for example,
    a workspace with zero DLT pipeline spend in the window) are skipped cleanly.
    """

    def _compute_one(spec: SpendQuestionSpec) -> dict[str, Any] | None:
        question = spec.question_template.format(start_date=start_date, end_date=end_date)
        gt_sql = spec.ground_truth_sql_template.format(
            metric_view=metric_view_fqn,
            start_date=start_date,
            end_date=end_date,
        )
        res = sql_client.execute(gt_sql, max_rows=5)
        if res.error:
            raise RuntimeError(
                f"Ground-truth SQL failed for {spec.case_id}: {res.error}\nSQL: {gt_sql}"
            )
        if not res.rows:
            return None

        row_map = dict(zip(res.columns, res.rows[0], strict=False))
        expected_entity = row_map.get("expected_entity")
        raw_number = row_map.get("expected_number")
        expected_number = float(raw_number) if raw_number is not None else None

        if spec.answer_type == "number" and expected_number is None:
            return None
        if spec.answer_type == "entity_and_number" and (
            expected_entity is None or expected_number is None
        ):
            return None

        expectations: dict[str, Any] = {
            "case_id": spec.case_id,
            "category": spec.category,
            "failure_mode_tested": spec.failure_mode_tested,
            "answer_type": spec.answer_type,
            "unit": spec.unit,
            "tolerance_rel": spec.tolerance_rel,
            "ground_truth_sql": gt_sql,
            "start_date": start_date,
            "end_date": end_date,
        }
        # MLflow Expectation assessments reject None values, so only attach non-null targets.
        if expected_entity is not None:
            expectations["expected_entity"] = str(expected_entity)
        if expected_number is not None:
            expectations["expected_number"] = expected_number

        return {
            "inputs": {
                "case_id": spec.case_id,
                "question": question,
            },
            "expectations": expectations,
        }

    worker_count = max(1, min(max_workers, len(specs))) if specs else 1
    if worker_count == 1:
        computed = [_compute_one(spec) for spec in specs]
    else:
        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            computed = list(pool.map(_compute_one, specs))
    rows = [row for row in computed if row is not None]

    if not rows:
        raise RuntimeError(
            f"No benchmark questions produced non-empty ground truth for {start_date}..{end_date} "
            f"against {metric_view_fqn}."
        )
    return rows
