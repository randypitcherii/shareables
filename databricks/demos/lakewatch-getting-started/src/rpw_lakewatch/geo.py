"""Optional IP geolocation / ASN enrichment for the service-principal new-IP rule.

We do not download or ship a geo dataset: redistributing one to customers and in a public
repo is a licensing call, and these workspaces are network-locked anyway. Instead the bundle
always creates an EMPTY table `rpw_ip_geo` that the rule left-joins. Empty means the rule runs
subnet-only, exactly as before. A customer activates geo by POPULATING this table from a dataset
they add in their own workspace (e.g. Databricks Marketplace, or DB-IP Lite / CC-BY which maps
IP ranges to country and ASN), with no change to the rule.

Expected schema (IPv4 ranges as integers, start/end inclusive):
    start_ip_int BIGINT, end_ip_int BIGINT, country STRING, asn STRING, asn_org STRING, is_hosting BOOLEAN
A row says: every IPv4 address with ip_int in [start_ip_int, end_ip_int] is in `country`, announced
by `asn` / `asn_org`, and `is_hosting` marks cloud/hosting/VPN ranges (the infrastructure stolen
credentials are usually replayed from). IPv6 is not enriched (country stays NULL) until a v6 feed
is added. The SQL in the rule mirrors ipv4_to_int below.
"""
from __future__ import annotations

GEO_TABLE = "rpw_ip_geo"

GEO_DDL = (
    "CREATE TABLE IF NOT EXISTS {fq}.{t} ("
    "start_ip_int BIGINT, end_ip_int BIGINT, country STRING, asn STRING, asn_org STRING, is_hosting BOOLEAN) "
    "COMMENT 'Optional IP geolocation/ASN ranges for the service-principal new-IP rule. Empty = geo disabled "
    "(rule runs subnet-only). Populate from a dataset you add in your workspace (Marketplace, or DB-IP Lite "
    "CC-BY). start_ip_int/end_ip_int are inclusive IPv4 integers.'"
)


def ipv4_to_int(ip: str) -> int | None:
    """Dotted-quad IPv4 to its 32-bit integer; None for IPv6 or anything unparseable.
    Mirrors the arithmetic the rule's SQL uses so the join lines up with the geo ranges."""
    s = str(ip).strip()
    if ":" in s or "." not in s:
        return None
    parts = s.split(".")
    if len(parts) != 4:
        return None
    try:
        octets = [int(p) for p in parts]
    except ValueError:
        return None
    if any(o < 0 or o > 255 for o in octets):
        return None
    return octets[0] * 16777216 + octets[1] * 65536 + octets[2] * 256 + octets[3]


def geo_note(country, is_hosting) -> str | None:
    """Triage hint for an alert, given the joined geo row. None when geo is unknown (table empty or
    no matching range), so a populated table adds signal and an empty one changes nothing."""
    if country is None:
        return None
    if str(country).upper() != "US":
        return "outside_us"
    if is_hosting:
        return "hosting_asn"
    return "expected"


def ensure_geo_table(spark, catalog: str, schema: str) -> None:
    """Create the empty geo table if it does not exist, so the rule always has a table to join."""
    spark.sql(GEO_DDL.format(fq=f"`{catalog}`.`{schema}`", t=GEO_TABLE))
