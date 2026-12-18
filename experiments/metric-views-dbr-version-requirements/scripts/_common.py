"""Shared helpers: SSO auth, SQL warehouse execution, public-repo scrubbing, and results I/O.

Fail-closed rules:
- Refuse personal access tokens (`dapi...`) on sight.
- Never infer credentials from a prefix scan; use an explicit allowlist.
- Scrub workspace hosts, user emails, catalog names, and resource IDs before committing
  evidence into `results/matrix_results.json`.
"""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState

EXPERIMENT_ROOT = Path(__file__).resolve().parent.parent
RESULTS_PATH = EXPERIMENT_ROOT / "results" / "matrix_results.json"
RAW_PROBES_PATH = EXPERIMENT_ROOT / "results" / ".live_probes_raw.json"

CREDENTIAL_KEYS = frozenset(
    {
        "DATABRICKS_TOKEN",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "DATABRICKS_PASSWORD",
        "DATABRICKS_CONFIG_PROFILE",
        "DATABRICKS_HOST",
    }
)


def _load_dotenv() -> None:
    env_path = EXPERIMENT_ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip())


_load_dotenv()

PROFILE = os.environ.get("DATABRICKS_CONFIG_PROFILE", "DEFAULT")
CATALOG = os.environ.get("EXPERIMENT_CATALOG", "my_catalog")
SCHEMA = os.environ.get("EXPERIMENT_SCHEMA", "metric_views_dbr_version_requirements")
WAREHOUSE_CURRENT_ID = os.environ.get("EXPERIMENT_WAREHOUSE_CURRENT_ID", "")
WAREHOUSE_PREVIEW_ID = os.environ.get("EXPERIMENT_WAREHOUSE_PREVIEW_ID", "")
NODE_TYPE = os.environ.get("EXPERIMENT_NODE_TYPE", "m5d.xlarge")
DBR_16 = os.environ.get("EXPERIMENT_DBR_16", "16.4.x-scala2.13")
DBR_18 = os.environ.get("EXPERIMENT_DBR_18", "18.x-scala2.13")
DBR_19 = os.environ.get("EXPERIMENT_DBR_19", "19.x-scala2.13")

FQ = f"`{CATALOG}`.`{SCHEMA}`"
VOLUME_NAME = "results_vol"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME_NAME}"

_CLIENT: WorkspaceClient | None = None


def section(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}", flush=True)


def step(msg: str) -> None:
    print(f"  ->  {msg}", flush=True)


def ok(msg: str) -> None:
    print(f"  OK  {msg}", flush=True)


def fail(msg: str) -> None:
    print(f"  !!  {msg}", flush=True)


def refuse_pat(value: str | None, where: str) -> None:
    """Refuse personal access tokens; this experiment is SSO/OAuth-only."""
    if value and value.strip().startswith("dapi"):
        raise SystemExit(
            f"Refusing to run: personal access token supplied via {where}. "
            "Use an SSO/OAuth profile in ~/.databrickscfg instead."
        )


def ambient_credentials() -> list[str]:
    """Allowlisted credential env-var names only — never values, never prefix matches."""
    return sorted(k for k in os.environ if k in CREDENTIAL_KEYS)


def client() -> WorkspaceClient:
    global _CLIENT
    if _CLIENT is not None:
        return _CLIENT
    refuse_pat(os.environ.get("DATABRICKS_TOKEN"), "DATABRICKS_TOKEN")
    w = WorkspaceClient(profile=PROFILE)
    refuse_pat(getattr(w.config, "token", None), f"profile:{PROFILE}")
    _CLIENT = w
    return w


def resolve_warehouses(w: WorkspaceClient) -> dict[str, dict[str, str]]:
    """Resolve Current-channel and Preview-channel serverless SQL warehouses."""
    warehouses = list(w.warehouses.list())
    by_id = {wh.id: wh for wh in warehouses if wh.id}

    def _pick(explicit_id: str, channel_name: str) -> Any:
        if explicit_id:
            if explicit_id not in by_id:
                raise RuntimeError(f"Configured warehouse ID {explicit_id} not found in workspace")
            return by_id[explicit_id]
        for wh in warehouses:
            if not wh.enable_serverless_compute:
                continue
            ch = wh.channel.name.value if wh.channel and wh.channel.name else None
            if ch == channel_name:
                return wh
        raise RuntimeError(f"No serverless SQL warehouse with channel={channel_name} found")

    cur = _pick(WAREHOUSE_CURRENT_ID, "CHANNEL_NAME_CURRENT")
    prev = _pick(WAREHOUSE_PREVIEW_ID, "CHANNEL_NAME_PREVIEW")
    return {
        "dbsql_current": {
            "id": cur.id,
            "name": cur.name or "",
            "channel": cur.channel.name.value if cur.channel and cur.channel.name else "UNKNOWN",
            "serverless": bool(cur.enable_serverless_compute),
        },
        "dbsql_preview": {
            "id": prev.id,
            "name": prev.name or "",
            "channel": prev.channel.name.value if prev.channel and prev.channel.name else "UNKNOWN",
            "serverless": bool(prev.enable_serverless_compute),
        },
    }


@dataclass
class SqlOutcome:
    succeeded: bool
    rows: list[list[Any]]
    columns: list[str]
    error: str | None = None
    error_code: str | None = None

    def to_probe_dict(self) -> dict[str, Any]:
        if self.succeeded:
            return {"ok": True, "columns": self.columns, "rows": self.rows}
        return {"ok": False, "error_code": self.error_code, "error": self.error}


def execute_sql(
    statement: str,
    warehouse_id: str,
    *,
    timeout_s: int = 180,
) -> SqlOutcome:
    """Execute a SQL statement on a SQL Warehouse; never raises on SQL failure."""
    w = client()
    try:
        resp = w.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        )
    except Exception as exc:  # noqa: BLE001
        return SqlOutcome(succeeded=False, rows=[], columns=[], error=str(exc)[:1500])

    stmt_id = resp.statement_id
    deadline = time.time() + timeout_s
    while resp.status and resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.time() > deadline:
            if stmt_id:
                w.statement_execution.cancel_execution(stmt_id)
            return SqlOutcome(
                succeeded=False,
                rows=[],
                columns=[],
                error=f"Statement timed out after {timeout_s}s",
                error_code="TIMEOUT",
            )
        time.sleep(2)
        resp = w.statement_execution.get_statement(stmt_id)

    state = resp.status.state if resp.status else None
    if state == StatementState.SUCCEEDED:
        cols = [c.name for c in (resp.manifest.schema.columns or [])] if resp.manifest and resp.manifest.schema else []
        rows = resp.result.data_array or [] if resp.result else []
        return SqlOutcome(succeeded=True, rows=rows, columns=cols)

    err = resp.status.error if resp.status else None
    err_msg = err.message if err and err.message else f"Statement ended in state {state}"
    err_code = str(err.error_code) if err and err.error_code else str(state)
    return SqlOutcome(succeeded=False, rows=[], columns=[], error=err_msg[:1500], error_code=err_code)


def must_sql(statement: str, warehouse_id: str) -> SqlOutcome:
    out = execute_sql(statement, warehouse_id)
    if not out.succeeded:
        raise RuntimeError(f"SQL failed ({out.error_code}): {out.error}\nStatement:\n{statement}")
    return out


# --------------------------------------------------------------------------
# public-repo scrubbing
# --------------------------------------------------------------------------

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_HOST_RE = re.compile(r"https?://[A-Za-z0-9._-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)")
_USER_PATH_RE = re.compile(r"/Workspace/Users/[^/\s'\"]+")


def scrub_text(text: str, *, catalog: str | None = None, host: str | None = None) -> str:
    """Replace real catalog names, workspace hosts, and user emails with public placeholders."""
    out = text
    cat = catalog or CATALOG
    if cat and cat != "my_catalog":
        out = out.replace(cat, "my_catalog")
    if host:
        out = out.replace(host, "https://<workspace-host>")
    out = _HOST_RE.sub("https://<workspace-host>", out)
    out = _USER_PATH_RE.sub("/Workspace/Users/<user>", out)
    out = _EMAIL_RE.sub("<user>@example.com", out)
    return out


def scrub_value(obj: Any, *, catalog: str | None = None, host: str | None = None) -> Any:
    if isinstance(obj, str):
        return scrub_text(obj, catalog=catalog, host=host)
    if isinstance(obj, list):
        return [scrub_value(v, catalog=catalog, host=host) for v in obj]
    if isinstance(obj, dict):
        return {k: scrub_value(v, catalog=catalog, host=host) for k, v in obj.items()}
    return obj


def extract_error_tag(error_text: str | None) -> str:
    """Extract concise Spark/Databricks error class (e.g. [PARSE_SYNTAX_ERROR]) or first line."""
    if not error_text:
        return ""
    m = re.search(r"\[([A-Z0-9_.\-]+)\]", error_text)
    first_line = error_text.strip().splitlines()[0]
    if m:
        return f"[{m.group(1)}] {first_line[:180]}"
    return first_line[:180]


def load_raw_probes() -> dict[str, Any]:
    if not RAW_PROBES_PATH.exists():
        raise SystemExit(
            f"Raw probe evidence not found at {RAW_PROBES_PATH}. Run `make probes` first."
        )
    data = json.loads(RAW_PROBES_PATH.read_text())
    if not data.get("identity_verified"):
        raise SystemExit("Refusing to score results: raw probe file lacks verified identity provenance.")
    return data


def write_matrix_row(
    row_id: str,
    *,
    question: str,
    claim_source: str,
    status: str,
    finding: str,
    evidence: dict[str, Any],
    environment: dict[str, Any] | None = None,
) -> None:
    """Persist one scrubbed row into results/matrix_results.json."""
    if status not in ("pass", "fail", "partial", "unproven"):
        raise ValueError(f"Invalid row status: {status}")

    existing: dict[str, Any] = {}
    if RESULTS_PATH.exists():
        existing = json.loads(RESULTS_PATH.read_text())

    if environment:
        existing["environment"] = scrub_value(environment)
    rows = existing.setdefault("rows", {})
    rows[row_id] = scrub_value(
        {
            "question": question,
            "claim_source": claim_source,
            "status": status,
            "finding": finding,
            "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "evidence": evidence,
        }
    )
    existing["rows"] = dict(sorted(rows.items(), key=lambda kv: kv[0]))
    RESULTS_PATH.parent.mkdir(parents=True, exist_ok=True)
    RESULTS_PATH.write_text(json.dumps(existing, indent=2, sort_keys=True) + "\n")
    ok(f"Wrote row {row_id} ({status}) -> {RESULTS_PATH.relative_to(EXPERIMENT_ROOT)}")
