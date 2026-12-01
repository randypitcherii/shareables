"""Two-mode Databricks SQL analytics agent instrumented with MLflow tracing.

Both modes run the exact same LLM, system-prompt structure, tool loop, and warehouse:
- `raw_system_tables`: agent discovers and queries raw `system.*` billing/compute/lakeflow tables.
- `metric_views`: agent discovers and queries the dbt-managed Unity Catalog metric view.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, Literal

import mlflow
from databricks.sdk import WorkspaceClient
from mlflow.entities import SpanType
from openai import OpenAI

from .sql_client import DatabricksSqlClient

AgentMode = Literal["raw_system_tables", "metric_views"]

RAW_SYSTEM_TABLES: tuple[str, ...] = (
    "system.billing.usage",
    "system.billing.list_prices",
    "system.access.workspaces_latest",
    "system.compute.clusters",
    "system.compute.node_types",
    "system.compute.instance_pools",
    "system.compute.warehouses",
    "system.lakeflow.jobs",
    "system.lakeflow.pipelines",
    "system.serving.served_entities",
)

SQL_TOOL_SCHEMA: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "run_sql",
            "description": (
                "Execute a single read-only Databricks SQL query (SELECT, WITH, DESCRIBE, SHOW) "
                "and return up to 50 rows as JSON. Use DESCRIBE TABLE to inspect schemas if needed."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "A single read-only Databricks SQL statement.",
                    },
                },
                "required": ["sql"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "submit_answer",
            "description": (
                "Submit the final structured answer once you have queried the data and verified "
                "your result. Always call this tool to finish."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "answer_summary": {
                        "type": "string",
                        "description": "Concise 1-2 sentence answer directly answering the question.",
                    },
                    "primary_number": {
                        "type": ["number", "null"],
                        "description": (
                            "The single numeric value requested by the question (in USD, USD/DBU, "
                            "or ratio as asked), as a plain float without currency symbols or commas."
                        ),
                    },
                    "primary_entity": {
                        "type": ["string", "null"],
                        "description": (
                            "The winning entity name requested by the question (product, workspace "
                            "name, job name, warehouse name/size, cluster owner, pipeline name, SKU), "
                            "or null if the question asks only for a number."
                        ),
                    },
                    "final_sql": {
                        "type": "string",
                        "description": "The final SQL query that produced the answer.",
                    },
                },
                "required": ["answer_summary", "primary_number", "primary_entity", "final_sql"],
            },
        },
    },
]


def build_system_prompt(mode: AgentMode, *, metric_view_fqn: str) -> str:
    """Build a fair, symmetric system prompt differing only in the exposed data layer."""
    common_rules = (
        "You are a Databricks FinOps SQL analyst answering spend questions accurately and concisely.\n"
        "Workflow:\n"
        "1. Inspect schemas with `DESCRIBE TABLE` via `run_sql` if you are unsure of column names or types.\n"
        "2. Run a read-only SQL query via `run_sql` to compute the exact answer.\n"
        "3. Finish by calling `submit_answer` with the structured `primary_number`, `primary_entity`, "
        "`answer_summary`, and `final_sql`.\n"
        "Rules:\n"
        "- Stay strictly within the tables listed below.\n"
        "- Use exact date bounds from the user's question (inclusive BETWEEN).\n"
        "- Never guess or fabricate numbers; always derive them from `run_sql` output."
    )

    if mode == "raw_system_tables":
        table_list = "\n".join(f"- `{t}`" for t in RAW_SYSTEM_TABLES)
        return (
            f"{common_rules}\n\n"
            "Available raw Databricks system tables (query ONLY these tables):\n"
            f"{table_list}\n\n"
            "Do NOT query any metric views or pre-aggregated mart tables."
        )

    return (
        f"{common_rules}\n\n"
        "Available Unity Catalog metric view (query ONLY this metric view):\n"
        f"- `{metric_view_fqn}`\n\n"
        "Metric view SQL syntax reminder:\n"
        f"- Run `DESCRIBE TABLE EXTENDED {metric_view_fqn}` or `DESCRIBE TABLE {metric_view_fqn}` "
        "to see available dimensions and measures.\n"
        "- Reference measures inside `MEASURE(`Measure Name`)` and dimensions with backticks "
        "(e.g., `Usage Date`, `Billing Origin Product`), paired with `GROUP BY ALL` when grouping."
    )


def forbidden_references_for_mode(mode: AgentMode, *, metric_view_fqn: str) -> tuple[str, ...]:
    """Enforce clean A/B isolation so neither mode leaks into the other layer."""
    if mode == "raw_system_tables":
        mv_short = metric_view_fqn.split(".")[-1]
        return (metric_view_fqn, mv_short, "metric_views", "int_usage_priced", "cost_daily")
    return (
        "system.billing.",
        "system.compute.",
        "system.lakeflow.",
        "system.access.",
        "system.serving.",
    )


@dataclass
class AgentRunResult:
    """Structured output returned by SpendSqlAgent.ask()."""

    mode: AgentMode
    question: str
    answer_summary: str
    primary_number: float | None
    primary_entity: str | None
    final_sql: str
    sql_calls: int
    sql_errors: int
    llm_turns: int
    total_tokens: int
    prompt_tokens: int
    completion_tokens: int
    elapsed_ms: int
    executed_queries: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "answer_summary": self.answer_summary,
            "primary_number": self.primary_number,
            "primary_entity": self.primary_entity,
            "final_sql": self.final_sql,
            "sql_calls": self.sql_calls,
            "sql_errors": self.sql_errors,
            "llm_turns": self.llm_turns,
            "total_tokens": self.total_tokens,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "elapsed_ms": self.elapsed_ms,
            "executed_queries": self.executed_queries,
        }


def make_openai_client(workspace_client: WorkspaceClient) -> OpenAI:
    """Create an OpenAI-compatible client pointed at the workspace's Serving Endpoints."""
    headers = workspace_client.config.authenticate()
    auth = headers.get("Authorization", "")
    token = auth.split(" ", 1)[1] if " " in auth else auth
    base_url = f"{workspace_client.config.host.rstrip('/')}/serving-endpoints"
    return OpenAI(api_key=token, base_url=base_url)


class SpendSqlAgent:
    """Tool-calling SQL agent parameterized by data layer (`raw_system_tables` vs `metric_views`)."""

    def __init__(
        self,
        *,
        mode: AgentMode,
        model: str,
        openai_client: OpenAI,
        sql_client: DatabricksSqlClient,
        metric_view_fqn: str,
        max_turns: int = 8,
        temperature: float = 0.0,
    ) -> None:
        self.mode = mode
        self.model = model
        self.openai_client = openai_client
        self.sql_client = sql_client
        self.metric_view_fqn = metric_view_fqn
        self.max_turns = max_turns
        self.temperature = temperature
        self.system_prompt = build_system_prompt(mode, metric_view_fqn=metric_view_fqn)
        self.forbidden_refs = forbidden_references_for_mode(mode, metric_view_fqn=metric_view_fqn)

    @mlflow.trace(name="run_sql_tool", span_type=SpanType.TOOL)
    def _execute_sql_tool(self, sql: str) -> dict[str, Any]:
        result = self.sql_client.execute(sql, forbidden_references=self.forbidden_refs)
        return {
            "sql": sql,
            "row_count": result.row_count,
            "elapsed_ms": result.elapsed_ms,
            "error": result.error,
            "payload": result.to_tool_payload(),
        }

    @mlflow.trace(name="llm_step", span_type=SpanType.LLM)
    def _call_llm(self, messages: list[dict[str, Any]]) -> Any:
        return self.openai_client.chat.completions.create(
            model=self.model,
            messages=messages,
            tools=SQL_TOOL_SCHEMA,
            tool_choice="auto",
            temperature=self.temperature,
            max_tokens=1500,
        )

    @mlflow.trace(name="spend_sql_agent", span_type=SpanType.AGENT)
    def ask(self, question: str, *, case_id: str | None = None) -> dict[str, Any]:
        """Answer a single spend question and return a structured result dict."""
        started = time.perf_counter()
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_attribute("agent.mode", self.mode)
            span.set_attribute("agent.model", self.model)
            if case_id:
                span.set_attribute("eval.case_id", case_id)

        messages: list[dict[str, Any]] = [
            {"role": "system", "content": self.system_prompt},
            {"role": "user", "content": question},
        ]

        sql_calls = 0
        sql_errors = 0
        llm_turns = 0
        prompt_tokens = 0
        completion_tokens = 0
        executed_queries: list[dict[str, Any]] = []
        last_good_sql = ""

        answer_summary = ""
        primary_number: float | None = None
        primary_entity: str | None = None
        final_sql = ""

        for turn in range(self.max_turns):
            llm_turns += 1
            resp = self._call_llm(messages)
            if resp.usage:
                prompt_tokens += int(resp.usage.prompt_tokens or 0)
                completion_tokens += int(resp.usage.completion_tokens or 0)

            choice = resp.choices[0]
            msg = choice.message
            tool_calls = msg.tool_calls or []

            assistant_msg: dict[str, Any] = {"role": "assistant", "content": msg.content or ""}
            if tool_calls:
                assistant_msg["tool_calls"] = [
                    {
                        "id": tc.id,
                        "type": "function",
                        "function": {
                            "name": tc.function.name,
                            "arguments": tc.function.arguments,
                        },
                    }
                    for tc in tool_calls
                ]
            messages.append(assistant_msg)

            if not tool_calls:
                # Model answered in prose without calling submit_answer; nudge once if turns remain.
                answer_summary = (msg.content or "").strip()
                if turn + 1 < self.max_turns:
                    messages.append(
                        {
                            "role": "user",
                            "content": (
                                "Please call the `submit_answer` tool with your verified "
                                "`primary_number`, `primary_entity`, `answer_summary`, and `final_sql`."
                            ),
                        }
                    )
                    continue
                break

            submitted = False
            for tc in tool_calls:
                fn_name = tc.function.name
                try:
                    args = json.loads(tc.function.arguments or "{}")
                except json.JSONDecodeError:
                    args = {}

                if fn_name == "run_sql":
                    sql = str(args.get("sql", "")).strip()
                    sql_calls += 1
                    tool_out = self._execute_sql_tool(sql)
                    if tool_out["error"]:
                        sql_errors += 1
                    else:
                        last_good_sql = sql
                    executed_queries.append(
                        {
                            "sql": sql,
                            "row_count": tool_out["row_count"],
                            "elapsed_ms": tool_out["elapsed_ms"],
                            "error": tool_out["error"],
                        }
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.id,
                            "content": tool_out["payload"],
                        }
                    )
                elif fn_name == "submit_answer":
                    answer_summary = str(args.get("answer_summary") or "").strip()
                    raw_num = args.get("primary_number")
                    if raw_num is not None and raw_num != "":
                        try:
                            primary_number = float(raw_num)
                        except (TypeError, ValueError):
                            primary_number = None
                    raw_ent = args.get("primary_entity")
                    primary_entity = str(raw_ent).strip() if raw_ent not in (None, "") else None
                    final_sql = str(args.get("final_sql") or last_good_sql).strip()
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.id,
                            "content": json.dumps({"status": "accepted"}),
                        }
                    )
                    submitted = True
                else:
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.id,
                            "content": json.dumps({"error": f"Unknown tool: {fn_name}"}),
                        }
                    )

            if submitted:
                break

        elapsed_ms = int((time.perf_counter() - started) * 1000)
        result = AgentRunResult(
            mode=self.mode,
            question=question,
            answer_summary=answer_summary,
            primary_number=primary_number,
            primary_entity=primary_entity,
            final_sql=final_sql or last_good_sql,
            sql_calls=sql_calls,
            sql_errors=sql_errors,
            llm_turns=llm_turns,
            total_tokens=prompt_tokens + completion_tokens,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            elapsed_ms=elapsed_ms,
            executed_queries=executed_queries,
        )
        return result.to_dict()
