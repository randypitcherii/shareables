"""Row 03: Which computes can read (SELECT + MEASURE + DESCRIBE) each metric view shape?"""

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

READ_KEYS = (
    "read_v01_basic",
    "read_v01_with_relationship",
    "describe_mv_with_relationship",
    "read_v11_basic",
    "read_lod_basic_measure_only",
    "read_lod_coarser",
    "read_lod_finer",
    "read_derived_names",
    "read_numeric_window",
)


def _approx(a: float | None, b: float | None) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return abs(float(a) - float(b)) < 1e-6


def _verify_numbers(key: str, rows: list) -> bool:
    if key in ("read_v01_basic", "read_v01_with_relationship"):
        got = {str(r[0]): (float(r[1]), int(r[2])) for r in rows}
        return got == mv_specs.EXPECTED_INITIAL["v01_by_region"]
    if key in ("read_v11_basic", "read_lod_basic_measure_only", "read_derived_names"):
        got = {str(r[0]): float(r[1]) for r in rows}
        exp = {k: v[0] for k, v in mv_specs.EXPECTED_INITIAL["v01_by_region"].items()}
        return got == exp
    if key == "read_lod_coarser":
        got = {(str(r[0]), str(r[1])): (float(r[2]), float(r[3])) for r in rows}
        return got == mv_specs.EXPECTED_INITIAL["lod_coarser"]
    if key == "read_lod_finer":
        got = {str(r[0]): (float(r[1]), float(r[2])) for r in rows}
        return got == mv_specs.EXPECTED_INITIAL["lod_finer"]
    if key == "read_numeric_window":
        exp = mv_specs.EXPECTED_INITIAL["numwin"]
        if len(rows) != len(exp):
            return False
        for r in rows:
            k = (str(r[0]), int(r[1]))
            if k not in exp:
                return False
            e0, e1, e2 = exp[k]
            v1 = None if r[3] is None else float(r[3])
            if not (_approx(float(r[2]), e0) and _approx(v1, e1) and _approx(float(r[4]), e2)):
                return False
        return True
    return True


def main() -> None:
    section("Row 03: Metric View Reads (SELECT + MEASURE + DESCRIBE) by Compute")
    raw = load_raw_probes()
    probes = raw["probes"]

    by_compute = {}
    for label in COMPUTE_ORDER:
        p = probes[label]
        reads = p["reads"]
        ops = {}
        for k in READ_KEYS:
            res = reads[k]
            if res["ok"]:
                if k == "describe_mv_with_relationship":
                    ops[k] = {
                        "ok": True,
                        "relationship_visible": len(res.get("constraint_rows", [])) > 0,
                        "constraint_rows": res.get("constraint_rows", []),
                    }
                else:
                    matched = _verify_numbers(k, res["rows"])
                    ops[k] = {"ok": True, "numbers_match": matched}
            else:
                ops[k] = {"ok": False, "error": extract_error_tag(res.get("error"))}
        by_compute[label] = {
            "runtime_version": p["runtime"]["current_version"],
            "cluster_spark_version": p["runtime"]["cluster_spark_version"],
            "operations": ops,
        }

    dbr16_ops = by_compute["dbr16"]["operations"]
    dbr18_ops = by_compute["dbr18"]["operations"]
    full_readers = [
        c
        for c in COMPUTE_ORDER
        if all(
            v["ok"] and v.get("numbers_match", True)
            for k, v in by_compute[c]["operations"].items()
            if k != "describe_mv_with_relationship"
        )
    ]

    rel_16_ok = dbr16_ops["read_v01_with_relationship"]["ok"]
    lod_basic_16_ok = dbr16_ops["read_lod_basic_measure_only"]["ok"]
    lod_basic_18_ok = dbr18_ops["read_lod_basic_measure_only"]["ok"]

    finding = (
        f"Full DBR 19+ metric view read support (with verified numbers): {', '.join(full_readers)}. "
        f"Attaching a DBR 19+ UC relationship constraint to a YAML 0.1 metric view "
        f"{'did NOT break' if rel_16_ok else 'BROKE'} DBR 16.4 LTS SELECT queries. "
        f"Querying only a basic measure on an LOD YAML 1.1 view "
        f"{'succeeded' if lod_basic_16_ok else 'failed'} on DBR 16.4 LTS and "
        f"{'succeeded' if lod_basic_18_ok else 'failed'} on DBR 18 LTS."
    )

    write_matrix_row(
        "03_mv_reads_by_compute",
        question="Which computes can query each metric view shape, and does a UC relationship constraint or DBR 19+ YAML feature break older DBR readers?",
        claim_source="https://docs.databricks.com/aws/en/uc-semantics/metric-views/feature-availability",
        status="pass" if full_readers else "fail",
        finding=finding,
        evidence={"by_compute": by_compute},
    )
    ok(finding)


if __name__ == "__main__":
    main()
