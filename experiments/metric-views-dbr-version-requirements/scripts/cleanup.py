"""Drop the experiment Unity Catalog schema and clean up uploaded workspace job scripts."""

from __future__ import annotations

from _common import FQ, client, execute_sql, ok, resolve_warehouses, section, step


def main() -> None:
    section("Teardown: Experiment Schema & Workspace Scripts")
    w = client()
    wh_id = resolve_warehouses(w)["dbsql_current"]["id"]

    step(f"Dropping schema {FQ} CASCADE...")
    res = execute_sql(f"DROP SCHEMA IF EXISTS {FQ} CASCADE", wh_id)
    if res.succeeded:
        ok(f"Dropped schema {FQ}")
    else:
        print(f"  WARN: could not drop schema {FQ}: {res.error}")

    me = w.current_user.me().user_name
    ws_dir = f"/Workspace/Users/{me}/.shareables/metric-views-dbr-version-requirements"
    try:
        w.workspace.delete(ws_dir, recursive=True)
        ok(f"Deleted workspace staging dir {ws_dir}")
    except Exception as exc:  # noqa: BLE001
        print(f"  INFO: workspace dir cleanup skipped: {exc}")


if __name__ == "__main__":
    main()
