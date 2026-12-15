import _common as common
import pytest
from _migration_common import convert


@pytest.mark.parametrize(
    ("expr", "bucket"),
    [
        ("id", "unchanged"),
        ("SAFE_DIVIDE(id, 2)", "rewrite"),
        ("NET.HOST(url)", "host"),
        ("IS_INF(id)", "infinity"),
        ("STRING_AGG(url ORDER BY url LIMIT 1)", "lost_limit"),
        ("(", "error"),
    ],
)
def test_bucket(expr, bucket):
    assert convert("SELECT " + expr)[0] == bucket


def test_custom_target():
    assert convert("SELECT NET.HOST(url)", True)[1] == "SELECT MIGRATION_HOST(url)"
    with pytest.raises(TypeError):
        convert("SELECT NET.REG_DOMAIN(url)", True)


def test_collision(monkeypatch, tmp_path):
    monkeypatch.setattr(common, "auth", lambda: None)
    monkeypatch.setattr(common, "bq", lambda q: [{"principal": "same"}])
    monkeypatch.setattr(common, "sql", lambda q: [["same"]])
    monkeypatch.setattr(common, "RESULT", tmp_path / "out.json")
    for key in ["BQ_USER", "DB_USER"]:
        monkeypatch.setenv(key, "same")
    with pytest.raises(RuntimeError):
        common.Evidence().save("test")
    assert not common.RESULT.exists()


@pytest.mark.infrastructure
def test_safe_division():
    common.Evidence()
    assert common.bq("SELECT SAFE_DIVIDE(1,0) AS v") == [{"v": None}]
    assert common.sql(convert("SELECT SAFE_DIVIDE(1, 0) AS v")[1]) == [[None]]
