"""Phase 5 (DBR 19 & Serverless Env 6): Re-query all DBR 19+ metric views and query-time joins
after Phase 4's DBR 16.4 LTS mutations to verify live freshness.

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


queries = mv_specs.mv_read_queries(fq)
checks = {
    k: attempt(queries[k])
    for k in (
        "read_v01_basic",
        "read_v01_with_relationship",
        "read_lod_finer",
        "read_derived_names",
        "read_numeric_window",
        "query_time_join_v01",
    )
}

payload = {
    "phase": "verify_post_mutation",
    "compute_label": compute_label,
    "tag": tag,
    "runtime": runtime_info(),
    "checks": checks,
}
write_json(f"post_mutation_{compute_label}_{tag}.json", payload)
print(json.dumps({k: v["ok"] for k, v in checks.items()}))
