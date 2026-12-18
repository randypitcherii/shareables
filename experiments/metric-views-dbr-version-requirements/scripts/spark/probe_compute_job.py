"""Phase 3 (runs in parallel across Classic DBR 16.4, 18, 19, Serverless Env 3, Serverless Env 6):
Tests every DDL, read, query-time join, and CTAS bridge operation on the current compute.

Failures are recorded as structured evidence — never raised — so every matrix cell completes.

Args: catalog schema volume_path tag compute_label
"""

from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path

for _candidate in (Path.cwd(), Path(sys.argv[0]).resolve().parent):
    if (_candidate / "mv_specs.py").exists() and str(_candidate) not in sys.path:
        sys.path.insert(0, str(_candidate))
import mv_specs
from pyspark.sql import SparkSession

catalog, schema, volume_path, tag, compute_label = sys.argv[1:6]
spark = SparkSession.builder.getOrCreate()
fq = f"`{catalog}`.`{schema}`"
suffix = f"_p_{compute_label}"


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


def _clean(val):
    if isinstance(val, Decimal):
        return float(val)
    return val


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
        rows = [[_clean(v) for v in r] for r in df.collect()]
        return {"ok": True, "columns": cols, "rows": rows}
    except Exception as exc:  # noqa: BLE001
        msg = str(exc).split("\nJVM stacktrace")[0][:1500]
        return {"ok": False, "error_class": type(exc).__name__, "error": msg}


# 1. DDL probes (isolated by compute suffix)
ddl_results = {}
for key, stmt in mv_specs.mv_ddl_statements(fq, suffix=suffix).items():
    ddl_results[key] = attempt(stmt)

# Clean up isolated DDL views right away
for view_base in (
    "orders_mv_rel",
    "orders_mv_v01",
    "customers_mv_v01",
    "tickets_mv_v01",
    "orders_mv_v11_basic",
    "orders_mv_lod",
    "orders_mv_derived",
    "orders_mv_numwin",
):
    try:
        spark.sql(f"DROP VIEW IF EXISTS {fq}.{view_base}{suffix}").collect()
    except Exception as exc:  # noqa: BLE001
        print(f"cleanup drop view {view_base}{suffix} skipped: {exc}")

# 2. Read + Query-time Join probes against canonical shared metric views
read_results = {}
for key, stmt in mv_specs.mv_read_queries(fq).items():
    res = attempt(stmt)
    if key == "describe_mv_with_relationship" and res["ok"]:
        # Keep only constraint-related rows so evidence stays concise
        constraint_rows = [
            r for r in res["rows"] if any("relationship" in str(c).lower() or "constraint" in str(c).lower() for c in r)
        ]
        res["constraint_rows"] = constraint_rows
        res["row_count"] = len(res["rows"])
        res.pop("rows", None)
    read_results[key] = res

# 3. CTAS probes + reading the DBR 19 & Serverless SQL materialized bridge tables
ctas_results = {}
for key, stmt in mv_specs.ctas_statements(fq, suffix=suffix).items():
    ctas_results[key] = attempt(stmt)

# Test reading the DBR 19 and DBSQL materialized Delta bridge tables from this compute
bridge_reads = {}
for tbl in ("ctas_bridge_dbr19", "ctas_bridge_lod_dbr19", "ctas_bridge_dbsql"):
    bridge_reads[f"read_{tbl}"] = attempt(f"SELECT * FROM {fq}.{tbl} ORDER BY region")
    # Also test whether this compute can append to a copy of the bridge table (checks Delta writerVersion compat)
    copy_tbl = f"{fq}.{tbl}_wtest{suffix}"
    copy_res = attempt(f"CREATE OR REPLACE TABLE {copy_tbl} DEEP CLONE {fq}.{tbl}")
    if copy_res["ok"]:
        ins_res = attempt(
            f"INSERT INTO {copy_tbl} SELECT * FROM {fq}.{tbl} LIMIT 1"
        )
        bridge_reads[f"write_compat_{tbl}"] = ins_res
        try:
            spark.sql(f"DROP TABLE IF EXISTS {copy_tbl}").collect()
        except Exception as exc:  # noqa: BLE001
            print(f"cleanup drop copy {copy_tbl} skipped: {exc}")
    else:
        bridge_reads[f"write_compat_{tbl}"] = copy_res

# Clean up isolated CTAS tables
for tbl_base in ("ctas_v01", "ctas_rel", "ctas_lod", "ctas_qtj"):
    try:
        spark.sql(f"DROP TABLE IF EXISTS {fq}.{tbl_base}{suffix}").collect()
    except Exception as exc:  # noqa: BLE001
        print(f"cleanup drop table {tbl_base}{suffix} skipped: {exc}")

payload = {
    "phase": "probe_compute",
    "compute_label": compute_label,
    "tag": tag,
    "runtime": runtime_info(),
    "ddl": ddl_results,
    "reads": read_results,
    "ctas": ctas_results,
    "bridge_reads": bridge_reads,
}

write_json(f"probe_{compute_label}_{tag}.json", payload)
print(
    json.dumps(
        {
            "compute": compute_label,
            "ddl_ok": {k: v["ok"] for k, v in ddl_results.items()},
            "reads_ok": {k: v["ok"] for k, v in read_results.items()},
            "ctas_ok": {k: v["ok"] for k, v in ctas_results.items()},
            "bridge_ok": {k: v["ok"] for k, v in bridge_reads.items()},
        }
    )
)
