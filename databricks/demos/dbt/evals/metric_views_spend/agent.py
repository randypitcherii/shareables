"""Two-mode Databricks SQL analytics agent instrumented with MLflow tracing.

Both modes run the exact same LLM, system-prompt structure, tool loop, and warehouse:
- `raw_system_tables`: agent discovers and queries raw `system.*` billing/compute/lakeflow tables.
- `metric_views`: agent discovers and queries the dbt-managed Unity Catalog metric view.

By default, requests route through **Databricks Unity Gateway** using the **OpenAI Responses API**
(`https://<workspace_id>.ai-gateway.cloud.databricks.com/mlflow/v1`), which provides one unified
tool-calling interface across Anthropic and OpenAI Foundation Models — including Unity-Gateway-only
models such as `system.ai.gpt-6-2-sol`. Legacy `/serving-endpoints` `/chat/completions` remains
available via `api_mode="chat"`.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, Literal
from urllib.parse import urlparse

import mlflow
from databricks.sdk import WorkspaceClient
from mlflow.entities import SpanType
from openai import OpenAI

from .pricing import compute_cost_usd
from .sql_client import DatabricksSqlClient

AgentMode = Literal["raw_system_tables", "metric_views"]
ApiMode = Literal["responses", "chat"]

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

# Tool schemas in OpenAI Chat Completions format (nested under `function`).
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

# Equivalent Responses API tool schemas (flat top-level name/description/parameters).
RESPONSES_TOOL_SCHEMA: list[dict[str, Any]] = [
    {
        "type": "function",
        "name": tool["function"]["name"],
        "description": tool["function"]["description"],
        "parameters": tool["function"]["parameters"],
    }
    for tool in SQL_TOOL_SCHEMA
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


def derive_unity_gateway_url(workspace_client: WorkspaceClient) -> str:
    """Derive the workspace's Unity Gateway OpenAI-compatible base URL.

    Standard Databricks cloud domains:
      - AWS:   https://<workspace_id>.ai-gateway.cloud.databricks.com/mlflow/v1
      - Azure: https://<workspace_id>.ai-gateway.azuredatabricks.net/mlflow/v1
      - GCP:   https://<workspace_id>.ai-gateway.gcp.databricks.com/mlflow/v1
    """
    workspace_id = workspace_client.get_workspace_id()
    hostname = (urlparse(workspace_client.config.host).hostname or "").lower()
    if hostname.endswith(".azuredatabricks.net"):
        domain = "ai-gateway.azuredatabricks.net"
    elif hostname.endswith(".gcp.databricks.com"):
        domain = "ai-gateway.gcp.databricks.com"
    else:
        domain = "ai-gateway.cloud.databricks.com"
    return f"https://{workspace_id}.{domain}/mlflow/v1"


def make_openai_client(
    workspace_client: WorkspaceClient,
    *,
    api_mode: ApiMode = "responses",
    base_url: str | None = None,
) -> OpenAI:
    """Create an OpenAI client pointed at Unity Gateway (default) or legacy Serving Endpoints."""
    headers = workspace_client.config.authenticate()
    auth = headers.get("Authorization", "")
    token = auth.split(" ", 1)[1] if " " in auth else auth
    if base_url:
        resolved_url = base_url.rstrip("/")
    elif api_mode == "responses":
        resolved_url = derive_unity_gateway_url(workspace_client)
    else:
        resolved_url = f"{workspace_client.config.host.rstrip('/')}/serving-endpoints"
    return OpenAI(api_key=token, base_url=resolved_url)


@dataclass
class AgentRunResult:
    """Structured output returned by SpendSqlAgent.ask()."""

    mode: AgentMode
    model: str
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
    cost_usd: float | None
    elapsed_ms: int
    executed_queries: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "model": self.model,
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
            "cost_usd": self.cost_usd,
            "elapsed_ms": self.elapsed_ms,
            "executed_queries": self.executed_queries,
        }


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
        api_mode: ApiMode = "responses",
        max_output_tokens: int = 1500,
        temperature: float | None = None,
        reasoning_effort: str | None = None,
        input_usd_per_mtok: float | None = None,
        output_usd_per_mtok: float | None = None,
    ) -> None:
        self.mode = mode
        self.model = model
        self.openai_client = openai_client
        self.sql_client = sql_client
        self.metric_view_fqn = metric_view_fqn
        self.max_turns = max_turns
        self.api_mode = api_mode
        self.max_output_tokens = max_output_tokens
        self.temperature = temperature
        self.reasoning_effort = reasoning_effort
        self.input_usd_per_mtok = input_usd_per_mtok
        self.output_usd_per_mtok = output_usd_per_mtok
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
    def _call_responses(self, items: list[dict[str, Any]]) -> Any:
        kwargs: dict[str, Any] = {
            "model": self.model,
            "input": items,
            "tools": RESPONSES_TOOL_SCHEMA,
            "tool_choice": "auto",
            "max_output_tokens": self.max_output_tokens,
        }
        if self.temperature is not None:
            kwargs["temperature"] = self.temperature
        if self.reasoning_effort is not None:
            kwargs["reasoning"] = {"effort": self.reasoning_effort}
        return self.openai_client.responses.create(**kwargs)

    @mlflow.trace(name="llm_step", span_type=SpanType.LLM)
    def _call_chat(self, messages: list[dict[str, Any]]) -> Any:
        kwargs: dict[str, Any] = {
            "model": self.model,
            "messages": messages,
            "tools": SQL_TOOL_SCHEMA,
            "tool_choice": "auto",
            "max_tokens": self.max_output_tokens,
        }
        if self.temperature is not None:
            kwargs["temperature"] = self.temperature
        if self.reasoning_effort is not None:
            kwargs["reasoning_effort"] = self.reasoning_effort
        return self.openai_client.chat.completions.create(**kwargs)

    def _ask_responses(self, question: str) -> dict[str, Any]:
        items: list[dict[str, Any]] = [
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
            resp = self._call_responses(items)
            if getattr(resp, "usage", None):
                prompt_tokens += int(getattr(resp.usage, "input_tokens", 0) or 0)
                completion_tokens += int(getattr(resp.usage, "output_tokens", 0) or 0)

            output_items = list(getattr(resp, "output", None) or [])
            tool_calls = [item for item in output_items if getattr(item, "type", None) == "function_call"]

            if not tool_calls:
                text = (getattr(resp, "output_text", None) or "").strip()
                if text:
                    answer_summary = text
                    items.append({"role": "assistant", "content": text})
                if turn + 1 < self.max_turns:
                    items.append(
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
                items.append(
                    {
                        "type": "function_call",
                        "call_id": tc.call_id,
                        "name": tc.name,
                        "arguments": tc.arguments or "{}",
                    }
                )
                try:
                    args = json.loads(tc.arguments or "{}")
                except json.JSONDecodeError:
                    args = {}

                if tc.name == "run_sql":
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
                    items.append(
                        {
                            "type": "function_call_output",
                            "call_id": tc.call_id,
                            "output": tool_out["payload"],
                        }
                    )
                elif tc.name == "submit_answer":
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
                    items.append(
                        {
                            "type": "function_call_output",
                            "call_id": tc.call_id,
                            "output": json.dumps({"status": "accepted"}),
                        }
                    )
                    submitted = True
                else:
                    items.append(
                        {
                            "type": "function_call_output",
                            "call_id": tc.call_id,
                            "output": json.dumps({"error": f"Unknown tool: {tc.name}"}),
                        }
                    )

            if submitted:
                break

        return {
            "answer_summary": answer_summary,
            "primary_number": primary_number,
            "primary_entity": primary_entity,
            "final_sql": final_sql or last_good_sql,
            "sql_calls": sql_calls,
            "sql_errors": sql_errors,
            "llm_turns": llm_turns,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "executed_queries": executed_queries,
        }

    def _ask_chat(self, question: str) -> dict[str, Any]:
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
            resp = self._call_chat(messages)
            if getattr(resp, "usage", None):
                prompt_tokens += int(getattr(resp.usage, "prompt_tokens", 0) or 0)
                completion_tokens += int(getattr(resp.usage, "completion_tokens", 0) or 0)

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

        return {
            "answer_summary": answer_summary,
            "primary_number": primary_number,
            "primary_entity": primary_entity,
            "final_sql": final_sql or last_good_sql,
            "sql_calls": sql_calls,
            "sql_errors": sql_errors,
            "llm_turns": llm_turns,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "executed_queries": executed_queries,
        }

    @mlflow.trace(name="spend_sql_agent", span_type=SpanType.AGENT)
    def ask(self, question: str, *, case_id: str | None = None) -> dict[str, Any]:
        """Answer a single spend question and return a structured result dict."""
        started = time.perf_counter()
        span = mlflow.get_current_active_span()
        if span is not None:
            span.set_attribute("agent.mode", self.mode)
            span.set_attribute("agent.model", self.model)
            span.set_attribute("agent.api_mode", self.api_mode)
            if case_id:
                span.set_attribute("eval.case_id", case_id)

        loop_out = self._ask_responses(question) if self.api_mode == "responses" else self._ask_chat(question)
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        prompt_tokens = loop_out["prompt_tokens"]
        completion_tokens = loop_out["completion_tokens"]
        cost_usd = compute_cost_usd(
            self.model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            input_usd_per_mtok=self.input_usd_per_mtok,
            output_usd_per_mtok=self.output_usd_per_mtok,
        )
        if span is not None and cost_usd is not None:
            span.set_attribute("agent.cost_usd", cost_usd)

        result = AgentRunResult(
            mode=self.mode,
            model=self.model,
            question=question,
            answer_summary=loop_out["answer_summary"],
            primary_number=loop_out["primary_number"],
            primary_entity=loop_out["primary_entity"],
            final_sql=loop_out["final_sql"],
            sql_calls=loop_out["sql_calls"],
            sql_errors=loop_out["sql_errors"],
            llm_turns=loop_out["llm_turns"],
            total_tokens=prompt_tokens + completion_tokens,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
            elapsed_ms=elapsed_ms,
            executed_queries=loop_out["executed_queries"],
        )
        return result.to_dict()
