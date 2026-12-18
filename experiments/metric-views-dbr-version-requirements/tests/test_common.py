"""No-infrastructure unit tests for auth guardrails, scrubbing, and SQL spec consistency."""

from __future__ import annotations

import _common
import mv_specs
import pytest


def test_refuse_pat_rejects_dapi_tokens() -> None:
    with pytest.raises(SystemExit, match="personal access token"):
        _common.refuse_pat("dapi1234567890abcdef", "TEST_ENV")


def test_refuse_pat_allows_oauth_or_none() -> None:
    _common.refuse_pat(None, "TEST_ENV")
    _common.refuse_pat("eyJhbGciOiJSUzI1NiJ9.payload.sig", "TEST_ENV")


def test_ambient_credentials_uses_strict_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_ROOT_VIRTUALENV_ENV", "/databricks/python3")
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "DEFAULT")
    found = _common.ambient_credentials()
    assert "DATABRICKS_CONFIG_PROFILE" in found
    assert "DATABRICKS_ROOT_VIRTUALENV_ENV" not in found


def test_scrub_value_redacts_host_email_catalog_and_workspace_path() -> None:
    sample = {
        "host": "https://fe-vm-secret-workspace.cloud.databricks.com",
        "user": "alice.smith@example.org",
        "sql": "SELECT * FROM `my_secret_cat`.`s`.orders",
        "path": "/Workspace/Users/alice.smith@example.org/.shareables/exp",
        "nested": ["https://adb-12345.18.azuredatabricks.net/api"],
    }
    scrubbed = _common.scrub_value(sample, catalog="my_secret_cat")
    assert scrubbed["host"] == "https://<workspace-host>"
    assert scrubbed["user"] == "<user>@example.com"
    assert "my_secret_cat" not in scrubbed["sql"]
    assert "my_catalog" in scrubbed["sql"]
    assert scrubbed["path"] == "/Workspace/Users/<user>/.shareables/exp"
    assert scrubbed["nested"] == ["https://<workspace-host>/api"]


def test_extract_error_tag_prefers_bracketed_class() -> None:
    err = "[UNSUPPORTED_FEATURE.METRIC_VIEW] Metric view YAML version 1.1 is not supported\nmore details"
    tag = _common.extract_error_tag(err)
    assert tag.startswith("[UNSUPPORTED_FEATURE.METRIC_VIEW]")


def test_mv_specs_ddl_and_queries_well_formed() -> None:
    fq = "`my_catalog`.`my_schema`"
    ddl = mv_specs.mv_ddl_statements(fq, suffix="_p_dbr16")
    for name, stmt in ddl.items():
        for line in stmt.splitlines():
            if line.strip().startswith("source:"):
                assert "`" not in line, f"Backtick in YAML source line of {name}: {line}"
    assert "alter_add_relationship" in ddl
    assert "MANY TO ONE RELATIONSHIP TO" in ddl["alter_add_relationship"]
    assert "orders_to_customers_p_dbr16" in ddl["alter_add_relationship"]
    assert "partition:" in ddl["create_lod"]
    assert "outer_aggregate: AVG" in ddl["create_lod"]
    assert "offset: -1" in ddl["create_numeric_window"]

    queries = mv_specs.mv_read_queries(fq)
    assert "JOIN" in queries["query_time_join_v01"]
    assert "MEASURE(`SUM(amount)`)" in queries["read_derived_names"]
