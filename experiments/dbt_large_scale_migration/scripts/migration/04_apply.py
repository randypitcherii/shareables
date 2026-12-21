import json
import re
import shutil
import subprocess
import time
import uuid

from _common import RESULT, WORK, Evidence, bq, sql
from _migration_common import dbt


def limited(m):
    n = m[1]
    return f"CASE WHEN COUNT(url) > 0 THEN ARRAY_JOIN(SLICE(SORT_ARRAY(COLLECT_LIST(url)), 1, {n}), ',') END"


def main():
    ev = Evidence()
    results = json.loads(RESULT.read_text())
    cases = results["03"]["cases"]
    if len(cases) != 4 or not all(x["matched"] for x in cases):
        raise ValueError("Review worker results before applying")
    # Empty aggregate is NULL in BigQuery and an empty string without the guard.
    pattern = r"STRING_AGG\(url ORDER BY url LIMIT ([123])\)"
    expr = "STRING_AGG(url ORDER BY url LIMIT 3)"
    q = "SELECT {} AS v FROM (SELECT 'abc' AS url) AS t WHERE 1=0"
    source = bq(q.format(expr))[0]["v"]
    destination = sql(q.format(re.sub(pattern, limited, expr)))[0][0]
    if source is not None or destination is not None:
        raise RuntimeError("NULL parity")
    p = WORK / ("apply_" + uuid.uuid4().hex[:8])
    shutil.copytree(WORK / "scale", p, ignore=shutil.ignore_patterns("target", "logs"))

    def git(*args):
        subprocess.run(["git", *args], cwd=p, check=True, stdout=subprocess.DEVNULL)

    def commit(msg):
        git("add", "models", "macros", "seeds", "tests", "dbt_project.yml")
        git("commit", "-qm", msg)

    git("init", "-b", "source")
    commit("Generate BigQuery fixture")
    git("switch", "-c", "migration")
    start = time.perf_counter()
    counts = []
    for lo, hi, msg in [
        (70, 90, "Rewrite safe division"),
        (90, 97, "Route hosts to the schema function"),
        (97, 99, "Preserve ordered aggregate limits"),
    ]:
        count = 0
        for i in range(12000):
            if not lo <= i % 100 < hi:
                continue
            file = p / f"models/m{i}.sql"
            if lo == 97:
                text, num = re.subn(pattern, limited, file.read_text())
                if num != 1:
                    raise RuntimeError("Missing aggregate")
            else:
                text = (
                    (WORK / f"converted/m{i}.sql")
                    .read_text()
                    .replace("FROM events", "FROM {{ ref('events') }}")
                    .replace(
                        "MIGRATION_HOST(",
                        "{{ target.catalog }}.{{ target.schema }}.migration_host(",
                    )
                )
            file.write_text(text)
            count += 1
        commit(msg)
        counts.append(count)
    macro = p / "macros/flags.sql"
    text = macro.read_text()
    needle = "{{ 'IS_' ~ 'INF(' ~ col ~ ')' }}"
    counts.append(text.count(needle))
    macro.write_text(
        text.replace(
            needle, "ABS(CAST({{ col }} AS DOUBLE)) = CAST('Infinity' AS DOUBLE)"
        )
    )
    commit("Replace dynamic infinity predicates")
    elapsed = time.perf_counter() - start
    rc, seconds = dbt(p, "parse", "--no-partial-parse")
    nodes = json.loads((p / "target/manifest.json").read_text())["nodes"]
    if (
        rc
        or len(nodes) != 12121
        or any(
            not n["depends_on"]["nodes"]
            for n in nodes.values()
            if n["resource_type"] != "seed"
        )
    ):
        raise RuntimeError("Lost refs")
    ev.save(
        "04",
        changed=dict(zip(["division", "host", "limit", "macros"], counts, strict=True)),
        dbt_parse_seconds=seconds,
        apply_and_commit_seconds=round(elapsed, 3),
        parsed_nodes=len(nodes),
        empty_aggregate_null=True,
    )


if __name__ == "__main__":
    main()
