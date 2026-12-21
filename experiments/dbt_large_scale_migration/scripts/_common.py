import datetime
import json
import os
import re
import subprocess
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
E = os.environ
WORK = ROOT / ".work"
RESULT = ROOT / "results/matrix_results.json"


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def cli(*args):
    return run("databricks", *args, "-p", E["PROFILE"])


def auth():
    if E.get("DATABRICKS_TOKEN") or not re.fullmatch(
        "[a-zA-Z_][a-zA-Z_0-9]*", E["CATALOG"]
    ):
        raise ValueError("Use CLI OAuth and a simple catalog name")
    if "Authenticated with: databricks-cli" not in cli("auth", "describe"):
        raise RuntimeError("Expected CLI OAuth")
    if (
        run(
            "gcloud",
            "auth",
            "list",
            "--filter=status:ACTIVE",
            "--format=value(account)",
        )
        != E["BQ_USER"]
    ):
        raise RuntimeError("Wrong Google account")


def bq(q):
    return json.loads(
        run(
            "bq",
            "--project_id=" + E["BQ_PROJECT"],
            "--format=json",
            "query",
            "--use_legacy_sql=false",
            "--maximum_bytes_billed=10000000",
            q,
        )
    )


def sql(q):
    d = json.loads(
        cli(
            "api",
            "post",
            "/api/2.0/sql/statements",
            "--json",
            json.dumps(
                {
                    "warehouse_id": E["WAREHOUSE"],
                    "statement": q,
                    "wait_timeout": "50s",
                    "on_wait_timeout": "CANCEL",
                }
            ),
        )
    )
    if d["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(d["status"])
    return d.get("result", {}).get("data_array", [])


class Evidence:
    def __init__(self):
        auth()
        a = bq("SELECT SESSION_USER() AS principal")[0]["principal"]
        b = sql("SELECT current_user()")[0][0]
        if (
            not a
            or not b
            or (a, b) != (E["BQ_USER"], E["DB_USER"])
            or a.lower() == b.lower()
        ):
            raise RuntimeError("Unexpected or duplicate identity")
        print("BigQuery OK:", a, "Databricks SQL SUCCEEDED:", b)
        self.roles = {
            "bigquery": "verified_source",
            "databricks": "verified_destination",
        }

    def save(self, row, **data):
        results = json.loads(RESULT.read_text()) if RESULT.exists() else {}
        results[row] = dict(
            id=row,
            status="partial",
            utc=datetime.datetime.now(datetime.UTC).isoformat(),
            identities=self.roles,
            **data,
        )
        RESULT.with_suffix(".tmp").write_text(
            json.dumps(results, indent=2, sort_keys=True) + "\n"
        )
        RESULT.with_suffix(".tmp").replace(RESULT)
