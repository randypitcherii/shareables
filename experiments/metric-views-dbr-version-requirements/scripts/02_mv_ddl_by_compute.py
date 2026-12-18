"""Row 02: Which computes can run DDL (CREATE VIEW / ALTER VIEW ADD RELATIONSHIP) for DBR 19+ metric view features?"""

from __future__ import annotations

from _common import extract_error_tag, load_raw_probes, ok, section, write_matrix_row

COMPUTE_ORDER = (
    "dbr16",
    "dbr18",
    "dbr19",
    "serverless_env3",
    "serverless_env6",
    "dbsql_current",
    "dbsql_preview",
)

DDL_KEYS = (
    "create_orders_v01",
    "create_v11_basic",
    "alter_add_relationship",
    "create_lod",
    "create_derived_names",
    "create_numeric_window",
)

DBR19_DDL_KEYS = (
    "alter_add_relationship",
    "create_lod",
    "create_derived_names",
    "create_numeric_window",
)


def main() -> None:
    section("Row 02: Metric View DDL (CREATE / ALTER RELATIONSHIP) by Compute")
    raw = load_raw_probes()
    probes = raw["probes"]

    by_compute = {}
    for label in COMPUTE_ORDER:
        p = probes[label]
        ddl = p["ddl"]
        by_compute[label] = {
            "runtime_version": p["runtime"]["current_version"],
            "cluster_spark_version": p["runtime"]["cluster_spark_version"],
            "operations": {
                k: ("ok" if ddl[k]["ok"] else extract_error_tag(ddl[k].get("error")))
                for k in DDL_KEYS
            },
            "all_dbr19_ddl_ok": all(ddl[k]["ok"] for k in DBR19_DDL_KEYS),
            "any_dbr19_ddl_ok": any(ddl[k]["ok"] for k in DBR19_DDL_KEYS),
        }

    passing_computes = [c for c in COMPUTE_ORDER if by_compute[c]["all_dbr19_ddl_ok"]]
    failing_computes = [c for c in COMPUTE_ORDER if not by_compute[c]["any_dbr19_ddl_ok"]]
    partial_computes = [
        c
        for c in COMPUTE_ORDER
        if by_compute[c]["any_dbr19_ddl_ok"] and not by_compute[c]["all_dbr19_ddl_ok"]
    ]

    status = "pass" if passing_computes else "fail"
    parts = [f"All DBR 19+ DDL succeeded on: {', '.join(passing_computes)}."]
    if partial_computes:
        parts.append(f"Partial support on: {', '.join(partial_computes)}.")
    if failing_computes:
        parts.append(f"All DBR 19+ DDL rejected on: {', '.join(failing_computes)}.")
    finding = " ".join(parts)

    write_matrix_row(
        "02_mv_ddl_by_compute",
        question="Which computes can execute CREATE VIEW / ALTER VIEW DDL for each DBR 19+ metric view feature?",
        claim_source="https://docs.databricks.com/aws/en/uc-semantics/metric-views/feature-availability",
        status=status,
        finding=finding,
        evidence={"by_compute": by_compute},
    )
    ok(finding)


if __name__ == "__main__":
    main()
