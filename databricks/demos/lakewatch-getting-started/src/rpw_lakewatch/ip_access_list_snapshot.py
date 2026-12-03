"""Periodic snapshot of each IP access list's definition, plus a diff that detects
a list being disabled or widened.

Why this exists: the audit log records that an IP access list was edited, but the
event carries only the list id and the actor, never the addresses (confirmed on real
audit data). So whether an edit actually widened access cannot be judged from audit.
This module reads each list's definition from the IP Access List API (which the
bundle already calls for the restricted-inbound control), stores it write-on-change
in the governed schema, and emits a change row when a list is disabled or gains a
broad range. The scope-change Lakewatch rule reads those change rows.

The pure functions here (hashing, broad-CIDR test, change classification, row
building) are unit-tested offline. The Spark and API I/O lives in capture().
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json

SNAPSHOTS = "rpw_ip_access_list_snapshots"
CHANGES = "rpw_ip_access_list_changes"

# DDL to create both tables empty and reliably (outside the best-effort capture), so the deferred
# scope-change rule always finds rpw_ip_access_list_changes even if a later API or write step fails.
SNAPSHOTS_DDL = (
    "CREATE TABLE IF NOT EXISTS {fq}.{t} (snapshot_ts TIMESTAMP, workspace_id STRING, list_id STRING, "
    "label STRING, list_type STRING, enabled BOOLEAN, address_count INT, addresses STRING, content_hash STRING)"
)
CHANGES_DDL = (
    "CREATE TABLE IF NOT EXISTS {fq}.{t} (event_time TIMESTAMP, workspace_id STRING, list_id STRING, "
    "label STRING, list_type STRING, change_type STRING, prev_enabled BOOLEAN, cur_enabled BOOLEAN, "
    "prev_addresses STRING, cur_addresses STRING)"
)


def ensure_tables(spark, catalog: str, schema: str) -> None:
    """Create the snapshot and change-log tables empty if they do not exist. Called directly (not
    best-effort) so the scope-change rule's table is guaranteed before that rule registers, the same
    guarantee geo.ensure_geo_table gives the service-principal rule."""
    fq = f"`{catalog}`.`{schema}`"
    spark.sql(SNAPSHOTS_DDL.format(fq=fq, t=SNAPSHOTS))
    spark.sql(CHANGES_DDL.format(fq=fq, t=CHANGES))


def normalize_addresses(addrs) -> list[str]:
    """Sorted, de-duplicated, trimmed address list, so an identical set hashes the same."""
    return sorted({str(a).strip() for a in (addrs or []) if str(a).strip()})


def content_hash(list_type: str, enabled: bool, addrs) -> str:
    payload = json.dumps([str(list_type), bool(enabled), normalize_addresses(addrs)], sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()


def is_broad_cidr(addr: str) -> bool:
    """A wildcard or a CIDR with prefix /16 or shorter (a 'pretty wide range')."""
    a = str(addr).strip()
    if a in ("0.0.0.0/0", "::/0"):
        return True
    if "/" not in a:
        return False  # a bare address is a single host, not broad
    try:
        prefix = int(a.rsplit("/", 1)[1])
    except ValueError:
        return False
    return prefix <= 16


def has_broad_cidr(addrs) -> bool:
    return any(is_broad_cidr(a) for a in (addrs or []))


def _prefix(addr: str) -> int:
    """CIDR prefix length: 0 for a wildcard, the stated prefix for a CIDR, 128 for a bare host
    (the narrowest). Smaller = broader."""
    a = str(addr).strip()
    if a in ("0.0.0.0/0", "::/0"):
        return 0
    if "/" not in a:
        return 128
    try:
        return int(a.rsplit("/", 1)[1])
    except ValueError:
        return 128


def _min_prefix(addrs) -> int:
    """Broadest single range in the set (smallest prefix). 129 = empty (nothing allowed)."""
    ps = [_prefix(a) for a in (addrs or [])]
    return min(ps) if ps else 129


def _count_broad(addrs) -> int:
    return sum(1 for a in (addrs or []) if is_broad_cidr(a))


def _is_allow(state: dict) -> bool:
    return str(state.get("list_type", "")).upper().endswith("ALLOW")


def classify_change(prev: dict | None, cur: dict) -> str | None:
    """Return 'disabled', 'widened', or None, comparing a list's previous and current state.

    Only existing lists are judged (a brand-new list is a creation, not a weakening, and is
    covered by the audit rules). An enabled ALLOW list has WIDENED when it got strictly broader:
    its broadest range's prefix shrank (e.g. /16 -> /0, or a new broader CIDR appeared), or it
    gained more broad ranges than before. Narrowing, tightening, re-enabling, and single narrow
    host additions are intentionally not flagged (the "pretty wide range, not a single IP" intent).
    """
    if prev is None:
        return None
    if prev.get("enabled") and not cur.get("enabled"):
        return "disabled"
    if cur.get("enabled") and _is_allow(cur):
        cur_addrs, prev_addrs = cur.get("addresses"), prev.get("addresses")
        if _min_prefix(cur_addrs) < _min_prefix(prev_addrs) or _count_broad(cur_addrs) > _count_broad(prev_addrs):
            return "widened"
    return None


def snapshot_rows(lists, workspace_id: str, ts) -> list[dict]:
    """Build snapshot dicts from IP Access List API objects (or dict-likes)."""
    def get(o, k):
        return o.get(k) if isinstance(o, dict) else getattr(o, k, None)
    rows = []
    for lst in lists or []:
        addrs = normalize_addresses(get(lst, "ip_addresses"))
        raw_type = get(lst, "list_type")  # SDK returns an enum; store its clean value, not "ListType.ALLOW"
        list_type = str(getattr(raw_type, "value", None) or getattr(raw_type, "name", None) or raw_type or "")
        enabled = bool(get(lst, "enabled"))
        rows.append({
            "snapshot_ts": ts,
            "workspace_id": str(workspace_id),
            "list_id": str(get(lst, "list_id") or ""),
            "label": str(get(lst, "label") or ""),
            "list_type": list_type,
            "enabled": enabled,
            "address_count": len(addrs),
            "addresses": json.dumps(addrs),
            "content_hash": content_hash(list_type, enabled, addrs),
        })
    return rows


def diff_rows(current: list[dict], latest_by_id: dict[str, dict], ts) -> tuple[list[dict], list[dict]]:
    """Given current snapshot rows and the latest stored snapshot per list_id, return
    (rows_to_write, change_rows): write only lists whose content_hash changed (or are new),
    and a change row for each disabled/widened existing list."""
    to_write, changes = [], []
    for cur in current:
        prev = latest_by_id.get(cur["list_id"])
        if prev is not None and prev.get("content_hash") == cur["content_hash"]:
            continue  # unchanged: write-on-change skips it
        to_write.append(cur)
        prev_state = None if prev is None else {
            "enabled": prev.get("enabled"), "list_type": prev.get("list_type"),
            "addresses": json.loads(prev["addresses"]) if isinstance(prev.get("addresses"), str) else prev.get("addresses"),
        }
        cur_state = {"enabled": cur["enabled"], "list_type": cur["list_type"], "addresses": json.loads(cur["addresses"])}
        change_type = classify_change(prev_state, cur_state)
        if change_type:
            changes.append({
                "event_time": ts, "workspace_id": cur["workspace_id"], "list_id": cur["list_id"],
                "label": cur["label"], "list_type": cur["list_type"], "change_type": change_type,
                "prev_enabled": None if prev is None else bool(prev.get("enabled")), "cur_enabled": cur["enabled"],
                "prev_addresses": None if prev is None else prev.get("addresses"), "cur_addresses": cur["addresses"],
            })
    return to_write, changes


def _schema():
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("snapshot_ts", T.TimestampType(), False),
        T.StructField("workspace_id", T.StringType(), False),
        T.StructField("list_id", T.StringType(), False),
        T.StructField("label", T.StringType(), True),
        T.StructField("list_type", T.StringType(), True),
        T.StructField("enabled", T.BooleanType(), True),
        T.StructField("address_count", T.IntegerType(), True),
        T.StructField("addresses", T.StringType(), True),
        T.StructField("content_hash", T.StringType(), False),
    ])


def _changes_schema():
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("event_time", T.TimestampType(), False),
        T.StructField("workspace_id", T.StringType(), False),
        T.StructField("list_id", T.StringType(), False),
        T.StructField("label", T.StringType(), True),
        T.StructField("list_type", T.StringType(), True),
        T.StructField("change_type", T.StringType(), False),
        T.StructField("prev_enabled", T.BooleanType(), True),
        T.StructField("cur_enabled", T.BooleanType(), True),
        T.StructField("prev_addresses", T.StringType(), True),
        T.StructField("cur_addresses", T.StringType(), True),
    ])


def capture(spark, w, catalog: str, schema: str, retention_days: int = 180) -> dict:
    """Best-effort: snapshot this workspace's IP access lists write-on-change, emit change
    rows for disabled/widened lists, and prune both tables past retention. Never fatal."""
    fq = f"`{catalog}`.`{schema}`"
    ts = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    try:
        lists = list(w.ip_access_lists.list() or [])
        ws_id = str(w.get_workspace_id())
        current = snapshot_rows(lists, ws_id, ts)

        # Read the last captured state per list (the diff baseline) BEFORE overwriting it.
        latest_by_id: dict[str, dict] = {}
        if spark.catalog.tableExists(f"{catalog}.{schema}.{SNAPSHOTS}"):
            prev = spark.sql(f"""
                SELECT * FROM {fq}.{SNAPSHOTS}
                QUALIFY row_number() OVER (PARTITION BY list_id ORDER BY snapshot_ts DESC) = 1""").collect()
            latest_by_id = {r["list_id"]: r.asDict() for r in prev}

        _, changes = diff_rows(current, latest_by_id, ts)

        # SNAPSHOTS is a current-state table: exactly one row per list that exists now, overwritten
        # each run. That keeps it bounded, always preserves the diff baseline (never pruned away), and
        # a workspace with no IP access lists just gets an empty table, with nothing to prune or error on.
        # (Both tables were already created by ensure_tables(), so this best-effort block only writes.)
        spark.createDataFrame(current, _schema()).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{fq}.{SNAPSHOTS}")

        # CHANGES is the append-only detection log: append this run's changes, then prune by age
        # (engine clock, no literal parsing).
        if changes:
            spark.createDataFrame(changes, _changes_schema()).write.mode("append").saveAsTable(f"{fq}.{CHANGES}")
        spark.sql(f"DELETE FROM {fq}.{CHANGES} WHERE event_time < current_timestamp() - INTERVAL {int(retention_days)} DAYS")

        return {"lists": len(current), "changes": len(changes)}
    except Exception as e:  # noqa: BLE001 - snapshot is an enhancement, never fail the setup run
        return {"error": f"{type(e).__name__}: {str(e)[:300]}"}
