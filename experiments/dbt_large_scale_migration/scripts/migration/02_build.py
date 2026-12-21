import json
import subprocess
import uuid

from _common import WORK, E, Evidence, bq, sql
from _migration_common import convert, dbt, project


def main():
    evidence = Evidence()
    schema = "migration_" + uuid.uuid4().hex[:12]
    ns = E["CATALOG"] + "." + schema
    p = WORK / schema
    project(p, schema)

    def git(*args):
        subprocess.run(["git", *args], cwd=p, check=True)

    git("init", "-b", "migration")
    (p / ".gitignore").write_text("target/\nlogs/\nprofiles.yml\n")

    def checkpoint(msg):
        git(
            "add", "models", "tests", "seeds", "macros", "dbt_project.yml", ".gitignore"
        )
        git("commit", "-m", msg)

    (p / "seeds/events.csv").write_text(
        "id,url\n1,https://example.org/a\n2,https://example.net/b\n"
    )
    models = p / "models"

    def put(i, q):
        (models / f"m{i}.sql").write_text(
            q.replace(
                "upstream", "{{ ref('" + ("events" if not i else f"m{i - 1}") + "') }}"
            )
        )

    for i in range(6):
        put(
            i,
            convert(f"SELECT id, url FROM upstream WHERE SAFE_DIVIDE(id, {i + 1}) > 0")[
                1
            ],
        )
    host = "SELECT id, url, NET.HOST(url) AS domain FROM upstream"
    put(6, convert(host)[1])
    put(7, "SELECT *, {{ flag('id') }} AS infinite FROM upstream")
    macro = p / "macros/flag.sql"

    def flag(expr):
        macro.write_text(
            "{% macro flag(col) %}{% set f = '"
            + expr
            + "' %}{{ f | replace('ARG',col) }}{% endmacro %}"
        )

    flag("IS_INF(ARG)")
    (p / "tests/check.sql").write_text(
        "SELECT * FROM {{ ref('m7') }} WHERE infinite OR domain IS NULL OR domain NOT IN ('example.org','example.net')"
    )
    checkpoint("Translate filters and retain unresolved functions")
    runs = []

    def measure(cmd, fail=None):
        artifact = p / "target/run_results.json"
        rc, elapsed = dbt(p, *cmd.split())
        rows = json.loads(artifact.read_text())["results"]
        bad = [r for r in rows if r["status"] == "error"]
        if fail:
            if (
                not rc
                or len(bad) != 1
                or bad[0]["unique_id"] != "model.bench." + fail
                or "UNRESOLVED_ROUTINE" not in bad[0]["message"]
            ):
                raise RuntimeError("Unexpected failure")
        elif rc or bad:
            raise RuntimeError(cmd)
        runs.append(
            {
                "command": cmd,
                "seconds": elapsed,
                "failed": fail,
                "error": "UNRESOLVED_ROUTINE" if fail else None,
                "success": [
                    r["unique_id"] for r in rows if r["status"] in ("success", "pass")
                ],
                "node_seconds": round(sum(r["execution_time"] for r in rows), 3),
            }
        )

    source = bq(
        "SELECT id, NET.HOST(url) AS domain, IS_INF(id) AS infinite FROM UNNEST([STRUCT(1 AS id, 'https://example.org/a' AS url), (2, 'https://example.net/b')]) ORDER BY id"
    )
    sql("CREATE SCHEMA " + ns)
    try:
        measure("build -x", "m6")
        sql(
            f"CREATE FUNCTION {ns}.migration_host(url STRING) RETURNS STRING RETURN parse_url(url, 'HOST')"
        )
        put(
            6,
            convert(host, True)[1].replace("MIGRATION_HOST(", ns + ".migration_host("),
        )
        measure("retry", "m7")
        checkpoint("Resolve host calls with one SQL function")
        flag('ABS(CAST(ARG AS DOUBLE)) = CAST("Infinity" AS DOUBLE)')
        measure("retry")
        checkpoint("Handle infinity in dynamic predicate")
        measure("build -x")
        target = sql(f"SELECT id, domain, infinite FROM {ns}.m7 ORDER BY id")
        if (
            target
            != [[str(r["id"]), r["domain"], str(r["infinite"]).lower()] for r in source]
            or len(target) != 2
        ):
            raise RuntimeError("Output mismatch")
        evidence.save(
            "02",
            runs=runs,
            matched_rows=len(target),
            saved_seconds=round(runs[3]["seconds"] - runs[2]["seconds"], 3),
            skipped_successes=len(runs[3]["success"]) - len(runs[2]["success"]),
        )
    finally:
        sql("DROP SCHEMA " + ns + " CASCADE")


if __name__ == "__main__":
    main()
