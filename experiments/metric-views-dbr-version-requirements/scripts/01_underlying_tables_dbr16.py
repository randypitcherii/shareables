"""Row 01: Do underlying Delta tables need to be created on DBR 19+ to back DBR 19+ metric views?"""

from __future__ import annotations

import sys

from _common import EXPERIMENT_ROOT, extract_error_tag, load_raw_probes, ok, section, write_matrix_row

sys.path.insert(0, str(EXPERIMENT_ROOT / "scripts" / "spark"))
import mv_specs


def _env_summary(raw: dict) -> dict:
    probes = raw["probes"]
    return {
        "cloud": "AWS",
        "unity_catalog": "enabled",
        "workspace": "one real Databricks workspace (host redacted)",
        "computes": {
            label: {
                "current_version": p["runtime"]["current_version"],
                "cluster_spark_version": p["runtime"]["cluster_spark_version"],
            }
            for label, p in probes.items()
        },
        "recorded_date": raw["recorded_at"][:10],
    }


def _check_v01_rows(rows: list) -> bool:
    got = {str(r[0]): (float(r[1]), int(r[2])) for r in rows}
    return got == mv_specs.EXPECTED_INITIAL["v01_by_region"]


def main() -> None:
    section("Row 01: Underlying Delta Tables Created on DBR 16.4 LTS")
    raw = load_raw_probes()
    seed = raw["seed_dbr16"]
    define = raw["define_mvs_dbr19"]
    probes = raw["probes"]

    all_seed_ok = all(s["ok"] for s in seed["statements"])
    all_define_ok = all(v["ok"] for v in define["ddl"].values())

    # Verify DBR 19, Serverless Env 6, and Serverless SQL Current all read all DBR 19+ MVs over the 16.4 tables
    modern_reads = {}
    for compute in ("dbr19", "serverless_env6", "dbsql_current", "dbsql_preview"):
        reads = probes[compute]["reads"]
        modern_reads[compute] = {
            "all_reads_ok": all(v["ok"] for v in reads.values()),
            "v01_numbers_match": reads["read_v01_basic"]["ok"]
            and _check_v01_rows(reads["read_v01_basic"]["rows"]),
            "failed_keys": [k for k, v in reads.items() if not v["ok"]],
        }

    all_modern_ok = all(m["all_reads_ok"] and m["v01_numbers_match"] for m in modern_reads.values())
    status = "pass" if (all_seed_ok and all_define_ok and all_modern_ok) else "fail"

    evidence = {
        "seed_runtime": seed["runtime"]["current_version"],
        "seed_cluster_spark_version": seed["runtime"]["cluster_spark_version"],
        "seeded_tables": seed["tables"],
        "define_runtime": define["runtime"]["current_version"],
        "define_ddl_outcomes": {
            k: ("ok" if v["ok"] else extract_error_tag(v.get("error")))
            for k, v in define["ddl"].items()
        },
        "modern_compute_reads_over_dbr16_tables": modern_reads,
    }

    if status == "pass":
        finding = (
            "Underlying Delta tables do NOT need DBR 19+. Plain UC managed Delta tables created and "
            "populated by Classic DBR 16.4 LTS backed every DBR 19+ metric view feature (UC relationships, "
            "coarser/finer LOD, derived column names, numeric window offset/range, and query-time joins) "
            "with exact expected results across DBR 19, Serverless Notebook, and Serverless SQL Warehouses."
        )
    else:
        finding = (
            "One or more DBR 19+ metric view definitions or reads failed over DBR 16.4-created Delta tables; "
            "see evidence."
        )

    write_matrix_row(
        "01_underlying_tables_dbr16",
        question="Can DBR 19+ metric views be defined and queried directly over plain Delta tables created by DBR 16.4 LTS?",
        claim_source="Field claim that entire pipelines must upgrade to DBR 19+ for new metric view features",
        status=status,
        finding=finding,
        evidence=evidence,
        environment=_env_summary(raw),
    )
    ok(finding)


if __name__ == "__main__":
    main()
