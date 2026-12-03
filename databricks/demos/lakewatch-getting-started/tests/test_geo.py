from rpw_lakewatch.geo import geo_note, ipv4_to_int


def test_ipv4_to_int_known_values():
    assert ipv4_to_int("0.0.0.0") == 0
    assert ipv4_to_int("255.255.255.255") == 4294967295
    assert ipv4_to_int("203.0.113.47") == 203 * 16777216 + 113 * 256 + 47
    assert ipv4_to_int(" 10.0.0.1 ") == 10 * 16777216 + 1


def test_ipv4_to_int_rejects_non_ipv4():
    assert ipv4_to_int("2001:db8::1") is None       # IPv6
    assert ipv4_to_int("::ffff:1.2.3.4") is None     # v4-mapped v6 (has a colon)
    assert ipv4_to_int("1.2.3") is None              # too few octets
    assert ipv4_to_int("1.2.3.4.5") is None          # too many
    assert ipv4_to_int("1.2.3.256") is None          # octet out of range
    assert ipv4_to_int("a.b.c.d") is None


def test_geo_note():
    assert geo_note(None, None) is None              # table empty / no match -> no signal
    assert geo_note("US", False) == "expected"
    assert geo_note("US", True) == "hosting_asn"
    assert geo_note("RU", False) == "outside_us"
    assert geo_note("us", False) == "expected"       # case-insensitive
