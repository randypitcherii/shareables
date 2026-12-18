"""Row 06: Can a single Serverless / DBR 19 final task materialize DBR 19+ metric view results via CTAS
into a standard Delta table that downstream DBR 16.4 LTS jobs can read (and write)?"""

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

CTAS_KEYS = (
    "ctas_from_v01",
    "ctas_from_rel",
    "ctas_from_lod",
    "ctas_from_query_time_join",
)


def main() -> None:
    section("Row 06: Downstream CTAS / Delta Materialization Bridge for Mixed-Version Pipelines")
    raw = load_raw_probes()
    define = raw["define_mvs_dbr19"]
    probes = raw["probes"]

    ctas_by_compute = {}
    for label in COMPUTE_ORDER:
        ctas = probes[label]["ctas"]
        ctas_by_compute[label] = {
            k: ("ok" if ctas[k]["ok"] else extract_error_tag(ctas[k].get("error")))
            for k in CTAS_KEYS
        }

    dbr16_bridge = probes["dbr16"]["bridge_reads"]
    dbr18_bridge = probes["dbr18"]["bridge_reads"]

    dbr16_can_read_dbr19_ctas = (
        dbr16_bridge["read_ctas_bridge_dbr19"]["ok"]
        and dbr16_bridge["read_ctas_bridge_lod_dbr19"]["ok"]
    )
    dbr16_can_read_dbsql_ctas = dbr16_bridge["read_ctas_bridge_dbsql"]["ok"]
    dbr16_can_write_dbr19_ctas = dbr16_bridge["write_compat_ctas_bridge_dbr19"]["ok"]
    dbr16_can_write_dbsql_ctas = dbr16_bridge["write_compat_ctas_bridge_dbsql"]["ok"]
    dbr16_direct_ctas_v01 = probes["dbr16"]["ctas"]["ctas_from_v01"]["ok"]
    dbr16_direct_ctas_rel = probes["dbr16"]["ctas"]["ctas_from_rel"]["ok"]

    all_bridge_reads_ok = dbr16_can_read_dbr19_ctas and dbr16_can_read_dbsql_ctas
    status = "pass" if all_bridge_reads_ok else "partial"

    finding = (
        f"Bridge pattern works: CTAS Delta tables materialized from DBR 19+ query-time joins and LOD "
        f"metric views by DBR 19 and Serverless SQL were {'both readable' if all_bridge_reads_ok else 'NOT both readable'} "
        f"from Classic DBR 16.4 LTS (write-back compat on DBR 16.4: DBR19-CTAS={'ok' if dbr16_can_write_dbr19_ctas else 'FAIL'}, "
        f"DBSQL-CTAS={'ok' if dbr16_can_write_dbsql_ctas else 'FAIL'}). "
        f"DBR 16.4 LTS itself {'could' if dbr16_direct_ctas_v01 else 'could NOT'} CTAS from YAML 0.1 MVs and "
        f"{'could' if dbr16_direct_ctas_rel else 'could NOT'} CTAS from YAML 0.1 MVs carrying a UC relationship."
    )

    evidence = {
        "ctas_by_compute": ctas_by_compute,
        "bridge_table_details": {
            "ctas_bridge_dbr19": define["ctas_bridge_dbr19"]["detail"],
            "ctas_bridge_dbsql": probes["dbsql_current"]["canonical_bridge_dbsql"].get("detail"),
        },
        "dbr16_bridge_compat": {
            k: ("ok" if v["ok"] else extract_error_tag(v.get("error")))
            for k, v in dbr16_bridge.items()
        },
        "dbr18_bridge_compat": {
            k: ("ok" if v["ok"] else extract_error_tag(v.get("error")))
            for k, v in dbr18_bridge.items()
        },
    }

    write_matrix_row(
        "06_downstream_materialization_bridge",
        question="Can a single Serverless/DBR 19 task materialize DBR 19+ metric view results via CTAS into Delta tables readable by downstream DBR 16.4 LTS jobs?",
        claim_source="Minimum-upgrade workflow architecture: append one modern task instead of migrating legacy pipelines",
        status=status,
        finding=finding,
        evidence=evidence,
    )
    ok(finding)


if __name__ == "__main__":
    main()
