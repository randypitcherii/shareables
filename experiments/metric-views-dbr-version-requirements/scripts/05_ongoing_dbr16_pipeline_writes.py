"""Row 05: Can DBR 16.4 LTS pipelines keep writing (INSERT/UPDATE/MERGE/DELETE) to underlying tables
after DBR 19+ metric views and UC relationship constraints are defined on top of them?"""

from __future__ import annotations

import sys

from _common import EXPERIMENT_ROOT, extract_error_tag, load_raw_probes, ok, section, write_matrix_row

sys.path.insert(0, str(EXPERIMENT_ROOT / "scripts" / "spark"))
import mv_specs


def _verify_post_checks(checks: dict) -> dict:
    out = {}
    for k, res in checks.items():
        if not res["ok"]:
            out[k] = {"ok": False, "error": extract_error_tag(res.get("error"))}
            continue
        rows = res["rows"]
        if k in ("read_v01_basic", "read_v01_with_relationship"):
            got = {str(r[0]): (float(r[1]), int(r[2])) for r in rows}
            out[k] = {"ok": True, "fresh_numbers_match": got == mv_specs.EXPECTED_POST_MUTATION["v01_by_region"], "got": got}
        elif k == "read_lod_finer":
            got = {str(r[0]): (float(r[1]), float(r[2])) for r in rows}
            out[k] = {"ok": True, "fresh_numbers_match": got == mv_specs.EXPECTED_POST_MUTATION["lod_finer"], "got": got}
        elif k == "read_derived_names":
            got = {str(r[0]): float(r[1]) for r in rows}
            exp = {reg: vals[0] for reg, vals in mv_specs.EXPECTED_POST_MUTATION["v01_by_region"].items()}
            out[k] = {"ok": True, "fresh_numbers_match": got == exp, "got": got}
        elif k == "query_time_join_v01":
            got = {
                str(r[0]): (float(r[1]), float(r[2]), int(r[3]), int(r[4]), int(r[5]))
                for r in rows
            }
            out[k] = {"ok": True, "fresh_numbers_match": got == mv_specs.EXPECTED_POST_MUTATION["query_time_join"], "got": got}
        else:
            out[k] = {"ok": True, "row_count": len(rows)}
    return out


def main() -> None:
    section("Row 05: Ongoing DBR 16.4 LTS Pipeline Writes Under DBR 19+ Metric Views")
    raw = load_raw_probes()
    mut = raw["mutate_dbr16"]
    post = raw["post_mutation"]

    dml_ok = all(v["ok"] for v in mut["operations"].values())
    post_summary = {
        compute: _verify_post_checks(data["checks"]) for compute, data in post.items()
    }
    fresh_ok = all(
        all(c["ok"] and c.get("fresh_numbers_match", True) for c in checks.values())
        for checks in post_summary.values()
    )

    status = "pass" if (dml_ok and fresh_ok) else "fail"
    if status == "pass":
        finding = (
            "Existing DBR 16.4 LTS pipelines keep writing with zero changes. INSERT, UPDATE, MERGE, and "
            "DELETE against underlying Delta tables all succeeded on Classic DBR 16.4 LTS while DBR 19+ "
            "metric views and UC relationship constraints sat on top, and DBR 19, Serverless Notebook, and "
            "Serverless SQL Warehouses immediately reflected the updated totals (East=725.0, West=1350.0; "
            "finer LOD avg_customer_spend East=362.5, West=1350.0; query-time join fanout-free)."
        )
    else:
        finding = "Ongoing DBR 16.4 LTS mutations or post-mutation freshness checks failed; see evidence."

    write_matrix_row(
        "05_ongoing_dbr16_pipeline_writes",
        question="Can existing DBR 16.4 LTS pipelines keep running INSERT/UPDATE/MERGE/DELETE on underlying tables after DBR 19+ metric views and relationships are defined?",
        claim_source="Pipeline isolation hypothesis: no need to upgrade upstream ETL pipelines on DBR 16.4 LTS",
        status=status,
        finding=finding,
        evidence={
            "mutate_runtime": mut["runtime"]["current_version"],
            "mutate_cluster_spark_version": mut["runtime"]["cluster_spark_version"],
            "dml_operations": {
                k: ("ok" if v["ok"] else extract_error_tag(v.get("error")))
                for k, v in mut["operations"].items()
            },
            "post_mutation_reads": post_summary,
        },
    )
    ok(finding)


if __name__ == "__main__":
    main()
