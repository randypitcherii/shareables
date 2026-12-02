"""Deterministic MLflow GenAI scorers for comparing raw system tables vs metric views."""

from __future__ import annotations

import math
import re
from typing import Any

from mlflow.entities import Feedback
from mlflow.genai.scorers import scorer


def normalize_entity(value: str | None) -> str:
    """Normalize entity names for fair comparison (case, whitespace, backticks/quotes)."""
    if not value:
        return ""
    cleaned = value.strip().strip("`'\" ").lower()
    return re.sub(r"\s+", " ", cleaned)


def entities_match(actual: str | None, expected: str | None) -> bool:
    """True when expected entity matches actual (normalized exact match)."""
    if expected is None:
        return True
    norm_exp = normalize_entity(expected)
    norm_act = normalize_entity(actual)
    if not norm_exp:
        return True
    return norm_act == norm_exp


def numbers_match(
    actual: float | None,
    expected: float | None,
    *,
    rel_tol: float = 0.01,
    abs_tol: float = 0.05,
) -> tuple[bool, float | None]:
    """Check whether actual numeric answer matches expected within tolerance.

    Returns (is_match, relative_error_fraction).
    """
    if expected is None:
        return True, 0.0
    if actual is None or not math.isfinite(actual):
        return False, None
    diff = abs(actual - expected)
    denom = max(abs(expected), 1e-9)
    rel_err = diff / denom
    ok = diff <= abs_tol or rel_err <= rel_tol
    return ok, rel_err


@scorer
def answer_correct(outputs: dict[str, Any], expectations: dict[str, Any]) -> Feedback:
    """Primary accuracy metric: both entity (when asked) and numeric value match live SQL ground truth."""
    expected_num = expectations.get("expected_number")
    expected_ent = expectations.get("expected_entity")
    rel_tol = float(expectations.get("tolerance_rel", 0.01))

    actual_num = outputs.get("primary_number")
    actual_ent = outputs.get("primary_entity")

    num_ok, rel_err = numbers_match(actual_num, expected_num, rel_tol=rel_tol)
    ent_ok = entities_match(actual_ent, expected_ent)
    passed = num_ok and ent_ok

    parts: list[str] = []
    if expected_ent is not None:
        parts.append(
            f"entity={'OK' if ent_ok else 'MISMATCH'} (got={actual_ent!r}, want={expected_ent!r})"
        )
    if expected_num is not None:
        err_pct = f"{rel_err * 100:.2f}%" if rel_err is not None else "missing"
        parts.append(
            f"number={'OK' if num_ok else 'MISMATCH'} "
            f"(got={actual_num}, want={expected_num}, rel_err={err_pct})"
        )
    return Feedback(value=passed, rationale="; ".join(parts) or "Checked")


@scorer
def numeric_accurate(outputs: dict[str, Any], expectations: dict[str, Any]) -> Feedback:
    """Whether the reported numeric spend/rate matches live ground truth within tolerance."""
    expected_num = expectations.get("expected_number")
    rel_tol = float(expectations.get("tolerance_rel", 0.01))
    actual_num = outputs.get("primary_number")
    ok, rel_err = numbers_match(actual_num, expected_num, rel_tol=rel_tol)
    err_pct = f"{rel_err * 100:.2f}%" if rel_err is not None else "missing"
    return Feedback(
        value=ok,
        rationale=f"got={actual_num}, want={expected_num}, rel_err={err_pct}, tol={rel_tol * 100:.1f}%",
    )


@scorer
def entity_accurate(outputs: dict[str, Any], expectations: dict[str, Any]) -> Feedback:
    """Whether the identified entity (product, workspace, job, warehouse, owner, SKU) matches ground truth."""
    expected_ent = expectations.get("expected_entity")
    actual_ent = outputs.get("primary_entity")
    ok = entities_match(actual_ent, expected_ent)
    return Feedback(
        value=ok,
        rationale=f"got={actual_ent!r}, want={expected_ent!r}",
    )


@scorer
def zero_sql_errors(outputs: dict[str, Any]) -> Feedback:
    """Whether the agent completed the question with zero SQL execution errors."""
    errors = int(outputs.get("sql_errors", 0))
    calls = int(outputs.get("sql_calls", 0))
    return Feedback(
        value=errors == 0,
        rationale=f"{errors} SQL errors across {calls} SQL calls",
    )


@scorer
def sql_call_count(outputs: dict[str, Any]) -> int:
    """Total SQL queries executed to answer the question (lower is more efficient)."""
    return int(outputs.get("sql_calls", 0))


@scorer
def sql_error_count(outputs: dict[str, Any]) -> int:
    """Total SQL execution errors encountered while answering the question (lower is better)."""
    return int(outputs.get("sql_errors", 0))


@scorer
def llm_turn_count(outputs: dict[str, Any]) -> int:
    """Total LLM reasoning turns required (lower is faster and cheaper)."""
    return int(outputs.get("llm_turns", 0))


@scorer
def total_tokens(outputs: dict[str, Any]) -> int:
    """Total LLM tokens consumed across all turns for the question (lower is cheaper)."""
    return int(outputs.get("total_tokens", 0))


@scorer
def latency_seconds(outputs: dict[str, Any]) -> float:
    """End-to-end wall-clock seconds to answer the question (lower is faster)."""
    return round(float(outputs.get("elapsed_ms", 0)) / 1000.0, 2)


@scorer
def cost_usd(outputs: dict[str, Any]) -> float:
    """Estimated USD token spend for the question based on published list pricing (lower is cheaper)."""
    val = outputs.get("cost_usd")
    return round(float(val), 8) if val is not None else 0.0


# Direction map for mlflow.genai.compare_evaluations(..., greater_is_better=...).
SCORER_DIRECTIONS: dict[str, bool] = {
    "answer_correct": True,
    "numeric_accurate": True,
    "entity_accurate": True,
    "zero_sql_errors": True,
    "sql_call_count": False,
    "sql_error_count": False,
    "llm_turn_count": False,
    "total_tokens": False,
    "cost_usd": False,
    "latency_seconds": False,
}

ALL_SCORERS = [
    answer_correct,
    numeric_accurate,
    entity_accurate,
    zero_sql_errors,
    sql_call_count,
    sql_error_count,
    llm_turn_count,
    total_tokens,
    cost_usd,
    latency_seconds,
]
