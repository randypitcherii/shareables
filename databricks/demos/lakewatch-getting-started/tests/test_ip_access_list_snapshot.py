import datetime as dt
import json

from rpw_lakewatch.ip_access_list_snapshot import (
    classify_change, content_hash, diff_rows, has_broad_cidr, is_broad_cidr,
    normalize_addresses, snapshot_rows)

TS = dt.datetime(2026, 12, 1)


def test_normalize_is_sorted_deduped_trimmed():
    assert normalize_addresses([" 1.2.3.4 ", "1.2.3.4", "0.0.0.0/0", ""]) == ["0.0.0.0/0", "1.2.3.4"]


def test_content_hash_is_order_independent_and_change_sensitive():
    a = content_hash("ALLOW", True, ["1.2.3.4", "5.6.7.8"])
    assert a == content_hash("ALLOW", True, ["5.6.7.8", " 1.2.3.4 "])  # order/space
    assert a != content_hash("ALLOW", False, ["1.2.3.4", "5.6.7.8"])   # enabled flip
    assert a != content_hash("ALLOW", True, ["1.2.3.4"])               # membership


def test_is_broad_cidr():
    assert is_broad_cidr("0.0.0.0/0") and is_broad_cidr("::/0")
    assert is_broad_cidr("10.0.0.0/8") and is_broad_cidr("172.16.0.0/16")
    assert not is_broad_cidr("1.2.3.0/24") and not is_broad_cidr("1.2.3.4/32")
    assert not is_broad_cidr("1.2.3.4")  # bare host is not broad
    assert not is_broad_cidr("2001:db8::/48")


def test_classify_change():
    allow = lambda enabled, addrs: {"enabled": enabled, "list_type": "ALLOW", "addresses": addrs}
    # new list -> not a weakening
    assert classify_change(None, allow(True, ["1.2.3.4"])) is None
    # disabled
    assert classify_change(allow(True, ["1.2.3.4"]), allow(False, ["1.2.3.4"])) == "disabled"
    # broad CIDR appears -> widened
    assert classify_change(allow(True, ["1.2.3.4"]), allow(True, ["1.2.3.4", "10.0.0.0/8"])) == "widened"
    # broad -> broader (already broad, now a wildcard): still widened (prefix shrinks 16 -> 0)
    assert classify_change(allow(True, ["172.16.0.0/16"]), allow(True, ["0.0.0.0/0"])) == "widened"
    # more broad ranges than before (one /8 -> two /8s): widened (broad count grows)
    assert classify_change(allow(True, ["10.0.0.0/8"]), allow(True, ["10.0.0.0/8", "11.0.0.0/8"])) == "widened"
    # single narrow host added -> not widened (matches the no-single-IP-noise intent)
    assert classify_change(allow(True, ["1.2.3.4"]), allow(True, ["1.2.3.4", "5.6.7.8"])) is None
    # tightening (broad removed) -> None
    assert classify_change(allow(True, ["10.0.0.0/8"]), allow(True, ["1.2.3.4"])) is None
    # tightening (broader -> narrower CIDR) -> None
    assert classify_change(allow(True, ["0.0.0.0/0"]), allow(True, ["172.16.0.0/16"])) is None
    # re-enable -> not alerted
    assert classify_change(allow(False, ["1.2.3.4"]), allow(True, ["1.2.3.4"])) is None


def test_snapshot_rows_from_objects_and_dicts():
    class L:  # API-object-like
        def __init__(s): s.list_id="a"; s.label="corp"; s.list_type="ALLOW"; s.ip_addresses=["1.2.3.4"]; s.enabled=True
    rows = snapshot_rows([L(), {"list_id":"b","label":"x","list_type":"BLOCK","ip_addresses":["9.9.9.9"],"enabled":False}], "123", TS)
    assert {r["list_id"] for r in rows} == {"a", "b"}
    a = next(r for r in rows if r["list_id"] == "a")
    assert a["address_count"] == 1 and a["enabled"] is True and json.loads(a["addresses"]) == ["1.2.3.4"]


def test_diff_rows_write_on_change_and_change_emit():
    cur = snapshot_rows([{"list_id":"a","label":"corp","list_type":"ALLOW","ip_addresses":["1.2.3.4","10.0.0.0/8"],"enabled":True},
                         {"list_id":"b","label":"b","list_type":"ALLOW","ip_addresses":["5.6.7.8"],"enabled":True}], "123", TS)
    # 'a' previously had no broad CIDR (will be 'widened'); 'b' unchanged (same hash) -> skipped
    prev_a = snapshot_rows([{"list_id":"a","label":"corp","list_type":"ALLOW","ip_addresses":["1.2.3.4"],"enabled":True}], "123", TS)[0]
    prev_b = next(r for r in cur if r["list_id"] == "b")
    latest = {"a": prev_a, "b": prev_b}
    to_write, changes = diff_rows(cur, latest, TS)
    assert {r["list_id"] for r in to_write} == {"a"}           # only changed list written
    assert len(changes) == 1 and changes[0]["change_type"] == "widened" and changes[0]["list_id"] == "a"


def test_diff_rows_all_new_seeds_without_changes():
    cur = snapshot_rows([{"list_id":"a","label":"c","list_type":"ALLOW","ip_addresses":["1.2.3.4"],"enabled":True}], "123", TS)
    to_write, changes = diff_rows(cur, {}, TS)
    assert len(to_write) == 1 and changes == []  # first-ever snapshot seeds, no change rows
