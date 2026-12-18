"""Phase 1 (DBR 16.4 LTS): Create and populate the underlying Delta tables on classic DBR 16.4 LTS.

Args: catalog schema volume_path tag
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


def describe_detail(table: str) -> dict:
    row = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0].asDict(recursive=True)
    return {
        "format": row.get("format"),
        "minReaderVersion": row.get("minReaderVersion"),
        "minWriterVersion": row.get("minWriterVersion"),
        "tableFeatures": row.get("tableFeatures"),
        "numFiles": row.get("numFiles"),
    }


def _clean(val):
    if isinstance(val, Decimal):
        return float(val)
    return val


results = {"phase": "seed_dbr16", "tag": tag, "runtime": runtime_info(), "statements": [], "tables": {}}

for idx, tmpl in enumerate(mv_specs.SEED_STATEMENTS_TEMPLATE):
    stmt = tmpl.format(fq=fq).strip()
    try:
        spark.sql(stmt).collect()
        results["statements"].append({"index": idx, "ok": True})
    except Exception as exc:
        msg = str(exc).split("\nJVM stacktrace")[0][:1500]
        results["statements"].append({"index": idx, "ok": False, "error": msg})
        write_json(f"seed_dbr16_{tag}.json", results)
        raise

for tbl in ("raw_customers", "raw_orders", "raw_tickets"):
    full = f"{fq}.{tbl}"
    cnt = int(spark.sql(f"SELECT COUNT(*) FROM {full}").collect()[0][0])
    results["tables"][tbl] = {"row_count": cnt, "detail": describe_detail(full)}

# Also record exact baseline aggregates directly from raw tables on DBR 16.4
raw_agg = spark.sql(
    f"SELECT region, SUM(amount) AS sales, COUNT(*) AS orders FROM {fq}.raw_orders GROUP BY region ORDER BY region"
).collect()
results["raw_orders_by_region"] = [[_clean(c) for c in r] for r in raw_agg]

write_json(f"seed_dbr16_{tag}.json", results)
print(json.dumps({"phase": "seed_dbr16", "runtime": results["runtime"], "tables": results["tables"]}))
