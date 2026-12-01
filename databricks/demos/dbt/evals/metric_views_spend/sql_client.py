"""Read-only Databricks SQL warehouse client with scope enforcement for the spend eval."""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

# Statements allowed in read-only agent exploration.
_ALLOWED_LEADING_KEYWORDS = ("SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN")

# Tokens that should never appear as standalone SQL statements from an analytics agent.
_FORBIDDEN_SQL_PATTERN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|TRUNCATE|GRANT|REVOKE|COPY|PUT|REMOVE)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class QueryResult:
    """Normalized output of a single SQL warehouse execution."""

    sql: str
    columns: list[str]
    rows: list[list[Any]]
    row_count: int
    truncated: bool
    elapsed_ms: int
    error: str | None = None

    def to_tool_payload(self) -> str:
        """Render a compact JSON string suitable for returning from a tool call."""
        if self.error:
            return json.dumps({"error": self.error, "elapsed_ms": self.elapsed_ms})
        return json.dumps(
            {
                "columns": self.columns,
                "rows": self.rows,
                "row_count": self.row_count,
                "truncated": self.truncated,
                "elapsed_ms": self.elapsed_ms,
            },
            default=str,
        )


def strip_sql_comments(sql: str) -> str:
    """Remove -- line comments and /* ... */ block comments for safety inspection."""
    no_block = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    no_line = re.sub(r"--[^\n]*", " ", no_block)
    return no_line.strip()


def validate_read_only_sql(
    sql: str,
    *,
    forbidden_references: tuple[str, ...] = (),
) -> str | None:
    """Return an error string if the SQL is not read-only or crosses the mode boundary."""
    cleaned = strip_sql_comments(sql)
    if not cleaned:
        return "Empty SQL query."

    # Disallow multi-statement batches separated by semicolons.
    body = cleaned.rstrip(";").strip()
    if ";" in body:
        return "Only a single SQL statement per tool call is allowed."

    first_word = body.split(None, 1)[0].upper()
    if first_word not in _ALLOWED_LEADING_KEYWORDS:
        return (
            f"Only read-only queries ({', '.join(_ALLOWED_LEADING_KEYWORDS)}) are allowed; "
            f"got leading keyword {first_word!r}."
        )

    match = _FORBIDDEN_SQL_PATTERN.search(body)
    if match:
        return f"Disallowed write/DDL keyword in read-only mode: {match.group(1).upper()}."

    lowered = body.lower()
    for ref in forbidden_references:
        if ref.lower() in lowered:
            return (
                f"Query references {ref!r}, which is outside the allowed tables for this eval mode."
            )

    return None


def resolve_warehouse_id(
    client: WorkspaceClient,
    explicit_warehouse_id: str | None = None,
    preferred_name: str = "dbt_wh",
) -> str:
    """Resolve a SQL warehouse ID from explicit input, HTTP path, or accessible workspace warehouses."""
    if explicit_warehouse_id:
        # Accept either a bare ID or a /sql/1.0/warehouses/<id> HTTP path.
        return explicit_warehouse_id.rstrip("/").split("/")[-1]

    warehouses = list(client.warehouses.list())
    if not warehouses:
        raise RuntimeError(
            "No SQL warehouses found in the authenticated workspace. "
            "Pass --warehouse-id or set DBT_HTTP_PATH."
        )

    # Prefer a running non-MLflow-managed warehouse (or preferred_name if running), then preferred_name.
    def _rank(wh: Any) -> tuple[int, int, int]:
        name = (wh.name or "").strip()
        state = str(getattr(wh, "state", "") or "").upper()
        is_running = 0 if "RUNNING" in state else 1
        is_preferred = 0 if name == preferred_name else 1
        is_managed_mlflow = 1 if "mlflow managed" in name.lower() else 0
        return (is_managed_mlflow, is_running, is_preferred)

    warehouses.sort(key=_rank)
    chosen = warehouses[0]
    if not chosen.id:
        raise RuntimeError("Resolved warehouse has no ID.")
    return chosen.id


class DatabricksSqlClient:
    """Thin wrapper around the Databricks SQL Statement Execution API."""

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        warehouse_id: str,
        *,
        max_rows: int = 50,
        wait_timeout: str = "50s",
    ) -> None:
        self.workspace_client = workspace_client
        self.warehouse_id = warehouse_id
        self.max_rows = max_rows
        self.wait_timeout = wait_timeout

    def execute(
        self,
        sql: str,
        *,
        forbidden_references: tuple[str, ...] = (),
        max_rows: int | None = None,
    ) -> QueryResult:
        """Validate and execute a single read-only SQL query."""
        started = time.perf_counter()
        validation_error = validate_read_only_sql(sql, forbidden_references=forbidden_references)
        if validation_error:
            return QueryResult(
                sql=sql,
                columns=[],
                rows=[],
                row_count=0,
                truncated=False,
                elapsed_ms=int((time.perf_counter() - started) * 1000),
                error=validation_error,
            )

        row_limit = max_rows or self.max_rows
        try:
            response = self.workspace_client.statement_execution.execute_statement(
                statement=sql,
                warehouse_id=self.warehouse_id,
                wait_timeout=self.wait_timeout,
                row_limit=row_limit,
            )
            state = response.status.state if response.status else None
            # Poll briefly if warehouse was waking up and execute_statement returned PENDING/RUNNING.
            poll_deadline = time.monotonic() + 90.0
            while state in (StatementState.PENDING, StatementState.RUNNING) and response.statement_id:
                if time.monotonic() >= poll_deadline:
                    return QueryResult(
                        sql=sql,
                        columns=[],
                        rows=[],
                        row_count=0,
                        truncated=False,
                        elapsed_ms=int((time.perf_counter() - started) * 1000),
                        error="SQL query timed out waiting for warehouse execution.",
                    )
                time.sleep(2.0)
                response = self.workspace_client.statement_execution.get_statement(
                    response.statement_id
                )
                state = response.status.state if response.status else None

            elapsed_ms = int((time.perf_counter() - started) * 1000)
            if state != StatementState.SUCCEEDED:
                err_msg = (
                    response.status.error.message
                    if response.status and response.status.error and response.status.error.message
                    else f"Query ended in state {state}"
                )
                return QueryResult(
                    sql=sql,
                    columns=[],
                    rows=[],
                    row_count=0,
                    truncated=False,
                    elapsed_ms=elapsed_ms,
                    error=err_msg,
                )

            columns: list[str] = []
            if response.manifest and response.manifest.schema and response.manifest.schema.columns:
                columns = [
                    c.name or f"col_{i}"
                    for i, c in enumerate(response.manifest.schema.columns)
                ]
            rows = (
                list(response.result.data_array)
                if (response.result and response.result.data_array)
                else []
            )
            truncated = bool(response.manifest and response.manifest.truncated)
            return QueryResult(
                sql=sql,
                columns=columns,
                rows=rows,
                row_count=len(rows),
                truncated=truncated,
                elapsed_ms=elapsed_ms,
            )
        except Exception as exc:  # noqa: BLE001 - capture warehouse/SDK errors for agent & scorer
            return QueryResult(
                sql=sql,
                columns=[],
                rows=[],
                row_count=0,
                truncated=False,
                elapsed_ms=int((time.perf_counter() - started) * 1000),
                error=str(exc),
            )
