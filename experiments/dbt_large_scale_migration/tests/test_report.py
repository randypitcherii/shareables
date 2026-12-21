import json
from pathlib import Path

import pytest
import report

HERE = Path(__file__).resolve().parents[1]
A = "model.example.a"
B = "model.example.b"
T = "test.example.t"


def source():
    return {
        "metadata": {"project_name": "example", "adapter_type": "bigquery"},
        "nodes": {
            A: {"resource_type": "model", "compiled_code": "SELECT 1"},
            B: {
                "resource_type": "model",
                "compiled_code": "SELECT NET.HOST(private_url) FROM secret_table",
            },
            T: {"resource_type": "test"},
        },
        "macros": {"m": {"package_name": "example"}},
    }


def pair(i, rows):
    manifest = source()
    manifest["metadata"].update(adapter_type="databricks", invocation_id=str(i))
    return manifest, {
        "args": {"which": "build"},
        "metadata": {
            "invocation_id": str(i),
            "generated_at": f"2026-01-01T00:00:0{i}Z",
        },
        "elapsed_time": 2,
        "results": [{"unique_id": k, "status": v} for k, v in rows.items()],
    }


def test_retry(tmp_path):
    state = report.assess(source(), 2)
    assert state["buckets"] == {A: "unchanged", B: "host", T: "unknown"}
    report.record(state, *pair(1, {A: "success", B: "error", T: "skipped"}), "build")
    assert state["history"][0]["failed"] == 1
    retry = pair(2, {B: "success", T: "pass"})
    assert report.record(state, *retry, "retry")
    assert not report.record(state, *retry, "retry")
    assert state["history"][-1]["passed"] == 2
    assert state["history"][-1]["new"] == 1
    report.record(state, *pair(3, {A: "error", B: "skipped", T: "fail"}), "rebuild")
    assert state["history"][-1]["regressed"] == 2
    assert state["history"][-1]["passed"] == 0
    path = tmp_path / "report.html"
    report.render(state, path)
    html = path.read_text()
    assert "0 of 2 models" in html and "1 issues" in html
    assert not any(
        x in html for x in [A, B, T, "private_url", "secret_table", "<script"]
    )


def test_scope_and_artifact_guards():
    state = report.assess(source(), 1)
    m, r = pair(2, {A: "success"})
    report.record(state, m, r, "build")
    with pytest.raises(ValueError, match="predate"):
        report.record(state, *pair(1, {A: "success"}), "build")
    with pytest.raises(ValueError, match="paired"):
        report.record(state, m, pair(3, {A: "success"})[1], "build")
    m, r = pair(3, {B: "success"})
    del m["nodes"][A]
    with pytest.raises(ValueError, match="scope"):
        report.record(state, m, r, "build")
    assert len(state["history"]) == 1


def test_replay(tmp_path):
    report.replay(
        json.loads((HERE / "results/matrix_results.json").read_text()), tmp_path
    )
    assert "1,200 of 12,000" in (tmp_path / "assessment.html").read_text()
    for i, n in enumerate([6, 7, 8, 8], 1):
        assert f"{n} of 8 models" in (tmp_path / f"{i:03}.html").read_text()
    assert (tmp_path / "004.html").read_bytes() == (
        tmp_path / "report.html"
    ).read_bytes()
    assert "55.4%" in (tmp_path / "report.html").read_text()


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT STRING_AGG(url ORDER BY url LIMIT 1) FROM t", "lost_limit"),
        ("SELECT IS_INF(id)", "infinity"),
        ("SELECT SAFE_DIVIDE(id, 2)", "rewrite"),
        ("SELECT (", "review"),
        (None, "unknown"),
    ],
)
def test_classifier(query, expected):
    assert report.classify(query) == expected
