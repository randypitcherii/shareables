"""Phase 4 (DBR 16.4 LTS): Run ongoing pipeline DML (INSERT, UPDATE, MERGE, DELETE) against the
underlying Delta tables AFTER all DBR 19+ metric views and UC relationship constraints exist.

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


op_names = ["insert_raw_orders", "update_raw_orders", "merge_raw_orders", "delete_raw_tickets"]
ops = {}
for name, tmpl in zip(op_names, mv_specs.MUTATION_STATEMENTS_TEMPLATE, strict=True):
    stmt = tmpl.format(fq=fq).strip()
    try:
        spark.sql(stmt).collect()
        ops[name] = {"ok": True}
    except Exception as exc:  # noqa: BLE001
        msg = str(exc).split("\nJVM stacktrace")[0][:1500]
        ops[name] = {"ok": False, "error_class": type(exc).__name__, "error": msg}

payload = {"phase": "mutate_dbr16", "tag": tag, "runtime": runtime_info(), "operations": ops}
write_json(f"mutate_dbr16_{tag}.json", payload)
print(json.dumps({k: v["ok"] for k, v in ops.items()}))
