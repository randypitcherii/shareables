"""Prove auth, resolved identity, DBR availability, and SQL warehouse connectivity end-to-end."""

from __future__ import annotations

from _common import (
    CATALOG,
    DBR_16,
    DBR_18,
    DBR_19,
    PROFILE,
    ambient_credentials,
    client,
    execute_sql,
    fail,
    ok,
    resolve_warehouses,
    section,
    step,
)


def main() -> None:
    section("Verify: Auth, Identity, DBR Versions, and SQL Warehouses")
    step(f"Profile: {PROFILE} | Target catalog: {CATALOG}")
    step(f"Allowlisted ambient credential keys: {ambient_credentials()}")

    w = client()
    me = w.current_user.me().user_name
    if not me:
        raise SystemExit("Failed to resolve workspace current_user identity")
    ok(f"Workspace SDK identity: {me}")

    step("Checking classic DBR versions available in workspace...")
    versions = {v.key for v in (w.clusters.spark_versions().versions or []) if v.key}
    for label, key in [("DBR 16.4 LTS", DBR_16), ("DBR 18 LTS", DBR_18), ("DBR 19", DBR_19)]:
        if key not in versions:
            fail(f"Required {label} runtime key not available: {key}")
            raise SystemExit(1)
        ok(f"{label} available: {key}")

    step("Checking catalog access...")
    cat = w.catalogs.get(CATALOG)
    ok(f"Catalog reachable: {cat.name} (owner={cat.owner})")

    step("Probing Serverless SQL Warehouses (Current + Preview)...")
    whs = resolve_warehouses(w)
    for role, info in whs.items():
        res = execute_sql("SELECT current_user(), current_version()", info["id"])
        if not res.succeeded:
            fail(f"{role} ({info['id']}) probe failed: {res.error}")
            raise SystemExit(1)
        sql_user, sql_ver = res.rows[0][0], res.rows[0][1]
        if sql_user != me:
            fail(f"Identity mismatch on {role}: SDK={me}, SQL={sql_user}")
            raise SystemExit(1)
        ok(f"{role} [{info['channel']}]: identity={sql_user}, version={sql_ver}")

    ok("All preflight checks passed.")


if __name__ == "__main__":
    main()
