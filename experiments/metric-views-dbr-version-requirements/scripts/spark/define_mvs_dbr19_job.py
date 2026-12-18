"""Phase 2 (DBR 19): Define canonical metric views (YAML 0.1 + DBR 19+ features + UC relationship)
directly over the DBR 16.4-created Delta tables, plus a DBR 19 CTAS bridge table.

Args: catalog schema volume_path tag
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

for _candidate in (Path.cwd(), Path(sys.argv[0]).resolve().parent):
    if (_candidate / "mv_specs.py").exists() and str(_candidate) not in sys.path:
        sys.path.insert(0, str(_candidate))
import mv_specs
from pyspark.sql import SparkSession

catalog, schema, volume_path, tag = sys.argv[1:5]
spark = SparkSession.builder.getOrCreate()
fq = f"`{catalog}`.`{schema}`"


def write_json(filename: str, payload: dict) -> None:
    out_dir = Path(volume_path) / "out"
    data = json.dumps(payload, indent=2, default=str)
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / filename).write_text(data)
        return
    except Exception as exc:  # noqa: BLE001
        print(f"Path volume write fallback to dbutils.fs.put: {exc}")
    dbutils.fs.put(f"{volume_path}/out/{filename}", data, True)  # noqa: F821


def runtime_info() -> dict:
    row = spark.sql("SELECT current_user(), current_version()").collect()[0]
    ver = row[1]
    ver_dict = ver.asDict(recursive=True) if hasattr(ver, "asDict") else str(ver)
    tag_val = None
    try:
        tag_val = spark.conf.get("spark.databricks.clusterUsageTags.sparkVersion")
    except Exception as exc:  # noqa: BLE001
        print(f"clusterUsageTags.sparkVersion unavailable (expected on serverless): {exc}")
    return {"current_user": str(row[0]), "current_version": ver_dict, "cluster_spark_version": tag_val}


def attempt(stmt: str) -> dict:
    try:
        df = spark.sql(stmt)
        cols = list(df.columns)
        rows = [list(r) for r in df.collect()]
        return {"ok": True, "columns": cols, "rows": rows}
    except Exception as exc:  # noqa: BLE001
        msg = str(exc).split("\nJVM stacktrace")[0][:1500]
        return {"ok": False, "error_class": type(exc).__name__, "error": msg}


def describe_detail(table: str) -> dict:
    row = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0].asDict(recursive=True)
    return {
        "format": row.get("format"),
        "minReaderVersion": row.get("minReaderVersion"),
        "minWriterVersion": row.get("minWriterVersion"),
        "tableFeatures": row.get("tableFeatures"),
    }


# Clean existing views so ALTER VIEW ADD CONSTRAINT never hits a leftover duplicate constraint
for view_name in (
    "orders_mv_rel",
    "orders_mv_v01",
    "customers_mv_v01",
    "tickets_mv_v01",
    "orders_mv_v11_basic",
    "orders_mv_lod",
    "orders_mv_derived",
    "orders_mv_numwin",
):
    spark.sql(f"DROP VIEW IF EXISTS {fq}.{view_name}").collect()

ddl = mv_specs.mv_ddl_statements(fq, suffix="")
ddl_outcomes = {}
for key, stmt in ddl.items():
    ddl_outcomes[key] = attempt(stmt)

# Create canonical DBR 19 CTAS bridge table (materializing a query-time join into a standard Delta table)
ctas_bridge_stmt = f"""
CREATE OR REPLACE TABLE {fq}.ctas_bridge_dbr19 USING DELTA AS
SELECT o.region,
       MEASURE(o.total_sales) AS sales,
       MEASURE(o.order_count) AS order_count,
       MEASURE(t.ticket_count) AS ticket_count
FROM {fq}.orders_mv_v01 o
JOIN {fq}.tickets_mv_v01 t ON o.region = t.region
GROUP BY o.region
""".strip()
ctas_outcome = attempt(ctas_bridge_stmt)
ctas_detail = describe_detail(f"{fq}.ctas_bridge_dbr19") if ctas_outcome["ok"] else None

# Also create a DBR 19 CTAS bridge table from the LOD metric view
ctas_lod_stmt = f"""
CREATE OR REPLACE TABLE {fq}.ctas_bridge_lod_dbr19 USING DELTA AS
SELECT region,
       MEASURE(total_sales) AS sales,
       MEASURE(avg_customer_spend) AS avg_cust_spend
FROM {fq}.orders_mv_lod
GROUP BY region
""".strip()
ctas_lod_outcome = attempt(ctas_lod_stmt)

payload = {
    "phase": "define_mvs_dbr19",
    "tag": tag,
    "runtime": runtime_info(),
    "ddl": ddl_outcomes,
    "ctas_bridge_dbr19": {"outcome": ctas_outcome, "detail": ctas_detail},
    "ctas_bridge_lod_dbr19": {"outcome": ctas_lod_outcome},
}

write_json(f"define_mvs_dbr19_{tag}.json", payload)
print(json.dumps({k: v["ok"] for k, v in ddl_outcomes.items()}))
