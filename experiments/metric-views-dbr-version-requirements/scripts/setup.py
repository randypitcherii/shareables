"""Create the Unity Catalog schema and staging Volume used to collect Spark job outputs."""

from __future__ import annotations

from _common import FQ, VOLUME_NAME, VOLUME_PATH, client, must_sql, ok, resolve_warehouses, section, step


def main() -> None:
    section("Setup: Unity Catalog Schema & Results Volume")
    w = client()
    wh_id = resolve_warehouses(w)["dbsql_current"]["id"]

    step(f"Creating schema {FQ} if needed...")
    must_sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}", wh_id)
    ok(f"Schema ready: {FQ}")

    step(f"Creating volume {FQ}.{VOLUME_NAME} if needed...")
    must_sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.{VOLUME_NAME}", wh_id)
    ok(f"Volume ready: {VOLUME_PATH}")


if __name__ == "__main__":
    main()
