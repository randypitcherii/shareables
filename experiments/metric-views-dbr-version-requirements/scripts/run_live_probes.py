"""Run the multi-compute live experiment probes across Classic DBR 16.4 / 18 / 19,
Serverless Notebook/Jobs (Env 3 & Env 6), and Serverless SQL Warehouses (Current & Preview).

Writes raw (unscrubbed, gitignored) evidence to `results/.live_probes_raw.json`.
Individual row scripts (`01_` .. `06_`) validate, score, scrub, and write `results/matrix_results.json`.
"""

from __future__ import annotations

import io
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from _common import (
    CATALOG,
    DBR_16,
    DBR_18,
    DBR_19,
    EXPERIMENT_ROOT,
    FQ,
    NODE_TYPE,
    RAW_PROBES_PATH,
    SCHEMA,
    VOLUME_PATH,
    client,
    execute_sql,
    fail,
    ok,
    resolve_warehouses,
    section,
    step,
)
from databricks.sdk.service import compute, jobs
from databricks.sdk.service.workspace import ImportFormat

sys.path.insert(0, str(EXPERIMENT_ROOT / "scripts" / "spark"))
import mv_specs

SPARK_FILES = (
    "mv_specs.py",
    "seed_dbr16_job.py",
    "define_mvs_dbr19_job.py",
    "probe_compute_job.py",
    "mutate_dbr16_job.py",
    "verify_post_mutation_job.py",
)


def _single_node_cluster(spark_version: str, user_name: str) -> compute.ClusterSpec:
    return compute.ClusterSpec(
        spark_version=spark_version,
        node_type_id=NODE_TYPE,
        num_workers=0,
        data_security_mode=compute.DataSecurityMode.SINGLE_USER,
        single_user_name=user_name,
        spark_conf={
            "spark.databricks.cluster.profile": "singleNode",
            "spark.master": "local[*]",
        },
        custom_tags={"ResourceClass": "SingleNode", "project": "shareables-mv-dbr"},
    )


def _wait_run(w, run_id: int, label: str, timeout_min: int = 45) -> jobs.Run:
    deadline = time.time() + timedelta(minutes=timeout_min).total_seconds()
    last_summary = ""
    while time.time() < deadline:
        run = w.jobs.get_run(run_id)
        task_states = {
            t.task_key: (
                t.state.life_cycle_state.value if t.state and t.state.life_cycle_state else "?",
                t.state.result_state.value if t.state and t.state.result_state else "",
            )
            for t in (run.tasks or [])
        }
        summary = ", ".join(f"{k}={v[0]}" + (f"/{v[1]}" if v[1] else "") for k, v in task_states.items())
        if summary != last_summary:
            step(f"[{label} run={run_id}] {summary}")
            last_summary = summary
        if run.state and run.state.life_cycle_state in (
            jobs.RunLifeCycleState.TERMINATED,
            jobs.RunLifeCycleState.SKIPPED,
            jobs.RunLifeCycleState.INTERNAL_ERROR,
        ):
            return run
        time.sleep(15)
    w.jobs.cancel_run(run_id)
    raise RuntimeError(f"Job run {run_id} ({label}) exceeded {timeout_min}m; cancelled.")


def _dump_failed_tasks(w, run: jobs.Run) -> None:
    for t in run.tasks or []:
        if t.state and t.state.result_state and t.state.result_state != jobs.RunResultState.SUCCESS:
            fail(f"Task {t.task_key} ended in {t.state.result_state.value}: {t.state.state_message}")
            try:
                out = w.jobs.get_run_output(t.run_id)
                if out.error:
                    print(f"    error: {out.error[:800]}")
                if out.error_trace:
                    print(f"    trace: {out.error_trace[:800]}")
            except Exception as exc:  # noqa: BLE001
                print(f"    (could not fetch task output: {exc})")


def _upload_spark_scripts(w, user_name: str) -> str:
    ws_dir = f"/Workspace/Users/{user_name}/.shareables/metric-views-dbr-version-requirements"
    w.workspace.mkdirs(ws_dir)
    spark_dir = EXPERIMENT_ROOT / "scripts" / "spark"
    for fname in SPARK_FILES:
        data = (spark_dir / fname).read_bytes()
        w.workspace.upload(
            f"{ws_dir}/{fname}",
            io.BytesIO(data),
            format=ImportFormat.AUTO,
            overwrite=True,
        )
    ok(f"Uploaded {len(SPARK_FILES)} Spark scripts -> {ws_dir}")
    return ws_dir


def _download_volume_json(w, filename: str) -> dict[str, Any]:
    path = f"{VOLUME_PATH}/out/{filename}"
    raw = w.files.download(path).contents.read()
    return json.loads(raw)


def _probe_sql_warehouse(
    wh_id: str,
    compute_label: str,
    *,
    create_canonical_bridge: bool = False,
) -> dict[str, Any]:
    """Run identical DDL, read, query-time join, and CTAS probes on a Serverless SQL Warehouse."""
    step(f"Probing SQL warehouse {compute_label} ({wh_id})...")
    suffix = f"_p_{compute_label}"
    ver_res = execute_sql("SELECT current_user(), current_version()", wh_id)
    if not ver_res.succeeded:
        raise RuntimeError(f"Warehouse {compute_label} identity/version query failed: {ver_res.error}")
    cur_user = ver_res.rows[0][0]
    ver_raw = ver_res.rows[0][1]
    try:
        ver_parsed = json.loads(ver_raw) if isinstance(ver_raw, str) else ver_raw
    except json.JSONDecodeError:
        ver_parsed = ver_raw

    # 1. DDL probes (isolated suffix)
    ddl_results = {}
    for key, stmt in mv_specs.mv_ddl_statements(FQ, suffix=suffix).items():
        ddl_results[key] = execute_sql(stmt, wh_id).to_probe_dict()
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
        execute_sql(f"DROP VIEW IF EXISTS {FQ}.{view_base}{suffix}", wh_id)

    # 2. Read + Query-time join probes
    read_results = {}
    for key, stmt in mv_specs.mv_read_queries(FQ).items():
        res = execute_sql(stmt, wh_id).to_probe_dict()
        if key == "describe_mv_with_relationship" and res["ok"]:
            constraint_rows = [
                r
                for r in res["rows"]
                if any("relationship" in str(c).lower() or "constraint" in str(c).lower() for c in r)
            ]
            res["constraint_rows"] = constraint_rows
            res["row_count"] = len(res["rows"])
            res.pop("rows", None)
        read_results[key] = res

    # 3. CTAS probes
    ctas_results = {}
    for key, stmt in mv_specs.ctas_statements(FQ, suffix=suffix).items():
        ctas_results[key] = execute_sql(stmt, wh_id).to_probe_dict()
    for tbl_base in ("ctas_v01", "ctas_rel", "ctas_lod", "ctas_qtj"):
        execute_sql(f"DROP TABLE IF EXISTS {FQ}.{tbl_base}{suffix}", wh_id)

    # 4. Optionally create the canonical DBSQL bridge table for Phase 3 Spark readers to test
    canonical_bridge: dict[str, Any] = {}
    if create_canonical_bridge:
        bridge_stmt = f"""
CREATE OR REPLACE TABLE {FQ}.ctas_bridge_dbsql USING DELTA AS
SELECT o.region,
       MEASURE(o.total_sales) AS sales,
       MEASURE(o.order_count) AS order_count,
       MEASURE(t.ticket_count) AS ticket_count
FROM {FQ}.orders_mv_v01 o
JOIN {FQ}.tickets_mv_v01 t ON o.region = t.region
GROUP BY o.region
""".strip()
        b_res = execute_sql(bridge_stmt, wh_id).to_probe_dict()
        detail_res = execute_sql(f"DESCRIBE DETAIL {FQ}.ctas_bridge_dbsql", wh_id)
        detail = None
        if detail_res.succeeded and detail_res.rows:
            row_map = dict(zip(detail_res.columns, detail_res.rows[0], strict=False))
            detail = {
                "format": row_map.get("format"),
                "minReaderVersion": row_map.get("minReaderVersion"),
                "minWriterVersion": row_map.get("minWriterVersion"),
                "tableFeatures": row_map.get("tableFeatures"),
            }
        canonical_bridge = {"outcome": b_res, "detail": detail}

    # 5. Read the DBR 19 bridge tables from this SQL warehouse
    bridge_reads = {}
    for tbl in ("ctas_bridge_dbr19", "ctas_bridge_lod_dbr19"):
        bridge_reads[f"read_{tbl}"] = execute_sql(f"SELECT * FROM {FQ}.{tbl} ORDER BY region", wh_id).to_probe_dict()

    ok(
        f"{compute_label}: ddl={sum(v['ok'] for v in ddl_results.values())}/{len(ddl_results)}, "
        f"reads={sum(v['ok'] for v in read_results.values())}/{len(read_results)}, "
        f"ctas={sum(v['ok'] for v in ctas_results.values())}/{len(ctas_results)}"
    )
    return {
        "phase": "probe_compute",
        "compute_label": compute_label,
        "runtime": {"current_user": cur_user, "current_version": ver_parsed, "cluster_spark_version": None},
        "ddl": ddl_results,
        "reads": read_results,
        "ctas": ctas_results,
        "bridge_reads": bridge_reads,
        "canonical_bridge_dbsql": canonical_bridge,
    }


def _post_mutation_sql_warehouse(wh_id: str, compute_label: str) -> dict[str, Any]:
    ver_res = execute_sql("SELECT current_user(), current_version()", wh_id)
    cur_user = ver_res.rows[0][0] if ver_res.succeeded else None
    queries = mv_specs.mv_read_queries(FQ)
    checks = {
        k: execute_sql(queries[k], wh_id).to_probe_dict()
        for k in (
            "read_v01_basic",
            "read_v01_with_relationship",
            "read_lod_finer",
            "read_derived_names",
            "read_numeric_window",
            "query_time_join_v01",
        )
    }
    ok(f"{compute_label} post-mutation: {sum(v['ok'] for v in checks.values())}/{len(checks)} succeeded")
    return {"compute_label": compute_label, "current_user": cur_user, "checks": checks}


def main() -> None:
    section("Run Live Probes: Metric Views DBR Version Requirements")
    w = client()
    me = w.current_user.me().user_name
    if not me:
        raise SystemExit("Cannot resolve workspace identity; aborting.")
    whs = resolve_warehouses(w)
    ws_dir = _upload_spark_scripts(w, me)
    tag = time.strftime("%Y%m%dT%H%M%S")

    # ------------------------------------------------------------------
    # Wave 1: Seed tables on DBR 16.4 LTS -> Define canonical MVs on DBR 19
    # ------------------------------------------------------------------
    section(f"Wave 1 (tag={tag}): Seed on DBR 16.4 LTS -> Define Canonical MVs on DBR 19")
    wave1 = w.jobs.submit(
        run_name=f"mv-dbr-wave1-seed-define-{tag}",
        tasks=[
            jobs.SubmitTask(
                task_key="seed_dbr16",
                spark_python_task=jobs.SparkPythonTask(
                    python_file=f"{ws_dir}/seed_dbr16_job.py",
                    parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag],
                    source=jobs.Source.WORKSPACE,
                ),
                new_cluster=_single_node_cluster(DBR_16, me),
            ),
            jobs.SubmitTask(
                task_key="define_mvs_dbr19",
                depends_on=[jobs.TaskDependency(task_key="seed_dbr16")],
                spark_python_task=jobs.SparkPythonTask(
                    python_file=f"{ws_dir}/define_mvs_dbr19_job.py",
                    parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag],
                    source=jobs.Source.WORKSPACE,
                ),
                new_cluster=_single_node_cluster(DBR_19, me),
            ),
        ],
    )
    run1 = _wait_run(w, wave1.run_id, "wave1")
    if not run1.state or run1.state.result_state != jobs.RunResultState.SUCCESS:
        _dump_failed_tasks(w, run1)
        raise SystemExit("Wave 1 failed; aborting before Wave 2.")

    seed_data = _download_volume_json(w, f"seed_dbr16_{tag}.json")
    define_data = _download_volume_json(w, f"define_mvs_dbr19_{tag}.json")
    ok(f"Wave 1 complete. Seeded tables on {seed_data['runtime']['cluster_spark_version']}; defined MVs on {define_data['runtime']['cluster_spark_version']}")

    # ------------------------------------------------------------------
    # Serverless SQL Warehouse probes (Current + Preview) + create ctas_bridge_dbsql
    # ------------------------------------------------------------------
    section("SQL Warehouse Probes (Serverless Current + Preview)")
    dbsql_current = _probe_sql_warehouse(
        whs["dbsql_current"]["id"], "dbsql_current", create_canonical_bridge=True
    )
    dbsql_preview = _probe_sql_warehouse(
        whs["dbsql_preview"]["id"], "dbsql_preview", create_canonical_bridge=False
    )
    # Checkpoint Wave 1 + SQL warehouse results before Wave 2 starts
    checkpoint_path = RAW_PROBES_PATH.parent / f".checkpoint_{tag}.json"
    checkpoint_path.write_text(
        json.dumps(
            {
                "tag": tag,
                "seed_dbr16": seed_data,
                "define_mvs_dbr19": define_data,
                "dbsql_current": dbsql_current,
                "dbsql_preview": dbsql_preview,
            },
            indent=2,
            default=str,
        )
        + "\n"
    )

    # ------------------------------------------------------------------
    # Wave 2: 5 parallel compute probes -> DBR 16.4 mutations -> 2 parallel post-mutation checks
    # ------------------------------------------------------------------
    section(f"Wave 2 (tag={tag}): Parallel Compute Probes -> DBR 16.4 Mutations -> Freshness Checks")
    probe_tasks = [
        jobs.SubmitTask(
            task_key="probe_dbr16",
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/probe_compute_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "dbr16"],
                source=jobs.Source.WORKSPACE,
            ),
            new_cluster=_single_node_cluster(DBR_16, me),
        ),
        jobs.SubmitTask(
            task_key="probe_dbr18",
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/probe_compute_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "dbr18"],
                source=jobs.Source.WORKSPACE,
            ),
            new_cluster=_single_node_cluster(DBR_18, me),
        ),
        jobs.SubmitTask(
            task_key="probe_dbr19",
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/probe_compute_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "dbr19"],
                source=jobs.Source.WORKSPACE,
            ),
            new_cluster=_single_node_cluster(DBR_19, me),
        ),
        jobs.SubmitTask(
            task_key="probe_serverless_env3",
            environment_key="serverless_env3",
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/probe_compute_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "serverless_env3"],
                source=jobs.Source.WORKSPACE,
            ),
        ),
        jobs.SubmitTask(
            task_key="probe_serverless_env6",
            environment_key="serverless_env6",
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/probe_compute_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "serverless_env6"],
                source=jobs.Source.WORKSPACE,
            ),
        ),
    ]

    probe_deps = [jobs.TaskDependency(task_key=t.task_key) for t in probe_tasks]
    mutate_task = jobs.SubmitTask(
        task_key="mutate_dbr16",
        depends_on=probe_deps,
        run_if=jobs.RunIf.ALL_DONE,
        spark_python_task=jobs.SparkPythonTask(
            python_file=f"{ws_dir}/mutate_dbr16_job.py",
            parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag],
            source=jobs.Source.WORKSPACE,
        ),
        new_cluster=_single_node_cluster(DBR_16, me),
    )

    post_tasks = [
        jobs.SubmitTask(
            task_key="post_dbr19",
            depends_on=[jobs.TaskDependency(task_key="mutate_dbr16")],
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/verify_post_mutation_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "dbr19"],
                source=jobs.Source.WORKSPACE,
            ),
            new_cluster=_single_node_cluster(DBR_19, me),
        ),
        jobs.SubmitTask(
            task_key="post_serverless_env6",
            depends_on=[jobs.TaskDependency(task_key="mutate_dbr16")],
            environment_key="serverless_env6",
            spark_python_task=jobs.SparkPythonTask(
                python_file=f"{ws_dir}/verify_post_mutation_job.py",
                parameters=[CATALOG, SCHEMA, VOLUME_PATH, tag, "serverless_env6"],
                source=jobs.Source.WORKSPACE,
            ),
        ),
    ]

    wave2 = w.jobs.submit(
        run_name=f"mv-dbr-wave2-matrix-{tag}",
        environments=[
            jobs.JobEnvironment(
                environment_key="serverless_env3",
                spec=compute.Environment(environment_version="3"),
            ),
            jobs.JobEnvironment(
                environment_key="serverless_env6",
                spec=compute.Environment(environment_version="6"),
            ),
        ],
        tasks=[*probe_tasks, mutate_task, *post_tasks],
    )
    run2 = _wait_run(w, wave2.run_id, "wave2")
    if not run2.state or run2.state.result_state != jobs.RunResultState.SUCCESS:
        _dump_failed_tasks(w, run2)
        raise SystemExit("Wave 2 had failed tasks; inspect logs above.")

    spark_probes = {}
    for label in ("dbr16", "dbr18", "dbr19", "serverless_env3", "serverless_env6"):
        spark_probes[label] = _download_volume_json(w, f"probe_{label}_{tag}.json")

    mutate_data = _download_volume_json(w, f"mutate_dbr16_{tag}.json")
    post_mutation = {
        "dbr19": _download_volume_json(w, f"post_mutation_dbr19_{tag}.json"),
        "serverless_env6": _download_volume_json(w, f"post_mutation_serverless_env6_{tag}.json"),
        "dbsql_current": _post_mutation_sql_warehouse(whs["dbsql_current"]["id"], "dbsql_current"),
        "dbsql_preview": _post_mutation_sql_warehouse(whs["dbsql_preview"]["id"], "dbsql_preview"),
    }

    all_probes = {
        **spark_probes,
        "dbsql_current": dbsql_current,
        "dbsql_preview": dbsql_preview,
    }

    # Fail closed on identity provenance: every compute must report the authenticated user
    observed_users = {
        label: p["runtime"]["current_user"] for label, p in all_probes.items()
    }
    observed_users["seed_dbr16"] = seed_data["runtime"]["current_user"]
    observed_users["define_mvs_dbr19"] = define_data["runtime"]["current_user"]
    observed_users["mutate_dbr16"] = mutate_data["runtime"]["current_user"]
    identity_verified = all(u == me for u in observed_users.values())
    if not identity_verified:
        raise SystemExit(f"Identity provenance mismatch: expected {me}, observed {observed_users}")

    bundle = {
        "tag": tag,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "identity_verified": identity_verified,
        "workspace_host": w.config.host,
        "catalog": CATALOG,
        "schema": SCHEMA,
        "warehouses": whs,
        "seed_dbr16": seed_data,
        "define_mvs_dbr19": define_data,
        "probes": all_probes,
        "mutate_dbr16": mutate_data,
        "post_mutation": post_mutation,
    }
    RAW_PROBES_PATH.parent.mkdir(parents=True, exist_ok=True)
    RAW_PROBES_PATH.write_text(json.dumps(bundle, indent=2, default=str) + "\n")
    ok(f"Saved complete raw probe evidence -> {RAW_PROBES_PATH.relative_to(EXPERIMENT_ROOT)}")


if __name__ == "__main__":
    main()
