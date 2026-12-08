import importlib

reg = importlib.import_module("09_zero_copy_iceberg_registration")


def test_extract_error_code_variants():
    assert reg.extract_error_code("[MANAGED_ICEBERG_REGISTRATION_NOT_ENABLED] not supported") == (
        "MANAGED_ICEBERG_REGISTRATION_NOT_ENABLED"
    )
    assert (
        reg.extract_error_code("UnityCatalogServiceException: [ErrorClass=INVALID_PARAMETER_VALUE.LOCATION_OVERLAP]")
        == "INVALID_PARAMETER_VALUE.LOCATION_OVERLAP"
    )
    assert reg.extract_error_code(
        "DBR rejected the registration with error class MANAGED_ICEBERG_INITIAL_CONVERSION_UNSUPPORTED_SOURCE.FORMAT_VERSION. [ErrorCode: 1020]"
    ) == "MANAGED_ICEBERG_INITIAL_CONVERSION_UNSUPPORTED_SOURCE.FORMAT_VERSION"
    assert reg.extract_error_code("CommitStateUnknownException [ErrorCode: 2026]") == "ErrorCode:2026"
    assert reg.extract_error_code("plain text", fallback="FALLBACK") == "FALLBACK"
    assert reg.extract_error_code(None, fallback="FALLBACK") == "FALLBACK"


def test_is_zero_copy():
    orig = ["s3://b/t/data/00000-a.parquet", "s3://b/t/data/00001-b.parquet"]
    assert reg.is_zero_copy(orig, [*orig, "s3://b/t/QN/part-00000.parquet"]) is True
    assert reg.is_zero_copy(orig, ["s3://b/t/data/00000-a.parquet"]) is False
    assert reg.is_zero_copy([], orig) is False


def test_summarize_registration_cell_disabled():
    ev = {
        "dbsql_register": {"ok": False, "error_code": "MANAGED_ICEBERG_REGISTRATION_NOT_ENABLED"},
        "irc_unregister": {"ok": False, "status_code": 405},
        "shapes": {
            "v2_multi_snap": {
                "register_ok": False,
                "register_error_code": "INVALID_PARAMETER_VALUE.INVALID_PARAMETER_VALUE",
            }
        },
    }
    status, finding = reg.summarize_registration_cell(ev)
    assert status == "fail"
    assert "MANAGED_ICEBERG_REGISTRATION_NOT_ENABLED" in finding
    assert "405" in finding


def test_summarize_registration_cell_partial_and_pass():
    ev_partial = {
        "dbsql_register": {"ok": False, "error_code": "MANAGED_ICEBERG_REGISTRATION_NOT_ENABLED"},
        "irc_unregister": {"ok": False, "status_code": 405},
        "shapes": {
            "v2_multi_snap": {
                "register_ok": True,
                "zero_copy": True,
                "dbsql_read_ok": True,
                "dbsql_dml_ok": True,
                "duckdb_read_ok": True,
                "pyiceberg_append_ok": False,
                "pyiceberg_append_error_code": "ErrorCode:2026",
            }
        },
    }
    status, finding = reg.summarize_registration_cell(ev_partial)
    assert status == "partial"
    assert "zero-copy=yes" in finding
    assert "ErrorCode:2026" in finding

    ev_pass = {
        "dbsql_register": {"ok": True},
        "irc_unregister": {"ok": True, "status_code": 200},
        "shapes": {
            "v2_multi_snap": {
                "register_ok": True,
                "zero_copy": True,
                "dbsql_read_ok": True,
                "dbsql_dml_ok": True,
                "duckdb_read_ok": True,
                "pyiceberg_append_ok": True,
            }
        },
    }
    status_pass, _ = reg.summarize_registration_cell(ev_pass)
    assert status_pass == "pass"
