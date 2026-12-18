"""Row 04: Which computes can execute query-time joins across two YAML 0.1 metric views without fanout duplication?"""

from __future__ import annotations

import sys

from _common import EXPERIMENT_ROOT, extract_error_tag, load_raw_probes, ok, section, write_matrix_row

sys.path.insert(0, str(EXPERIMENT_ROOT / "scripts" / "spark"))
import mv_specs

COMPUTE_ORDER = (
    "dbr16",
    "dbr18",
    "dbr19",
    "serverless_env3",
    "serverless_env6",
    "dbsql_current",
    "dbsql_preview",
)


def _verify_qtj(rows: list) -> tuple[bool, dict]:
    got = {
        str(r[0]): (float(r[1]), float(r[2]), int(r[3]), int(r[4]), int(r[5]))
        for r in rows
    }
    return got == mv_specs.EXPECTED_INITIAL["query_time_join"], got


def main() -> None:
    section("Row 04: Query-Time Joins Across Metric Views by Compute")
    raw = load_raw_probes()
    probes = raw["probes"]

    by_compute = {}
    for label in COMPUTE_ORDER:
        p = probes[label]
        res = p["reads"]["query_time_join_v01"]
        if res["ok"]:
            matched, parsed = _verify_qtj(res["rows"])
            by_compute[label] = {
                "ok": True,
                "fanout_prevented_and_exact": matched,
                "runtime_version": p["runtime"]["current_version"],
                "cluster_spark_version": p["runtime"]["cluster_spark_version"],
                "rows": parsed,
            }
        else:
            by_compute[label] = {
                "ok": False,
                "fanout_prevented_and_exact": False,
                "runtime_version": p["runtime"]["current_version"],
                "cluster_spark_version": p["runtime"]["cluster_spark_version"],
                "error": extract_error_tag(res.get("error")),
            }

    passing = [c for c in COMPUTE_ORDER if by_compute[c]["fanout_prevented_and_exact"]]
    failing = [c for c in COMPUTE_ORDER if not by_compute[c]["ok"]]

    finding = (
        f"Fanout-free query-time joins across two plain YAML 0.1 metric views (built on DBR 16.4 tables) "
        f"succeeded with exact math (East: MEASURE=450.0 vs naive SUM=1350.0 across 9 joined rows; "
        f"West: MEASURE=1200.0 vs naive SUM=2400.0 across 6 joined rows) on: {', '.join(passing)}. "
        f"Rejected on: {', '.join(failing)}."
    )

    write_matrix_row(
        "04_query_time_joins_by_compute",
        question="Which computes can execute query-time JOINs with MEASURE() across two YAML 0.1 metric views over DBR 16.4 tables?",
        claim_source="https://docs.databricks.com/aws/en/uc-semantics/metric-views/user-joins",
        status="pass" if passing else "fail",
        finding=finding,
        evidence={"by_compute": by_compute},
    )
    ok(finding)


if __name__ == "__main__":
    main()
