import json
import os
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import sqlglot
from _common import WORK, Evidence
from _migration_common import convert, dbt, project
from jinja2 import Template


def generate(p):
    project(p, "inventory")
    (p / "seeds/events.csv").write_text("id,url\n1,https://example.org\n")
    macros = []
    for i in range(12000):
        k = i % 100
        name = f"f{i}"
        if k < 70:
            expr = f"id AS event_{i}, url"
        elif k < 90:
            expr = f"SAFE_DIVIDE(id, {i + 1}) AS ratio"
        elif k < 97:
            expr = f"NET.HOST(url) AS domain_{i}"
        elif k < 99:
            expr = f"STRING_AGG(url ORDER BY url LIMIT {1 + i % 3}) AS first_{i}"
        else:
            macros.append(
                "{% macro "
                + name
                + "(col) %}{{ 'IS_' ~ 'INF(' ~ col ~ ')' }}{% endmacro %}"
            )
            expr = "{{ " + name + "('id') }} AS infinite"
        q = "SELECT " + expr + " FROM {{ ref('events') }} WHERE id > " + str(i % 7)
        (p / f"models/m{i}.sql").write_text(q)
        if not k:
            (p / f"tests/t{i}.sql").write_text(
                "SELECT * FROM {{ ref('m"
                + str(i)
                + "') }} WHERE event_"
                + str(i)
                + " IS NULL"
            )
    (p / "macros/flags.sql").write_text("\n".join(macros))
    return macros


def render(p, macros):
    manifest = json.loads((p / "target/manifest.json").read_text())
    ctx = vars(Template("\n".join(macros)).module)
    ctx["ref"] = lambda name: name
    items = []
    for node in manifest["nodes"].values():
        if node["resource_type"] not in ("model", "test"):
            continue
        items.append(
            (
                node["resource_type"],
                node["name"],
                Template(node["raw_code"]).render(ctx),
            )
        )
    if len(items) != 12120:
        raise ValueError("Unexpected dbt graph")
    return sorted(items)


def main():
    ev = Evidence()
    p = WORK / "scale"
    macros = generate(p)
    rc, parse_s = dbt(p, "parse", "--no-partial-parse")
    if rc:
        raise RuntimeError("dbt parse failed")
    items = render(p, macros)
    queries = [q for _, _, q in items]
    workers = int(os.environ.get("WORKERS", "4"))
    start = time.perf_counter()
    serial = list(map(convert, queries))
    single = time.perf_counter() - start
    start = time.perf_counter()
    with ProcessPoolExecutor(max_workers=workers) as pool:
        parallel = list(pool.map(convert, queries, chunksize=100))
    multi = time.perf_counter() - start
    if serial != parallel:
        raise RuntimeError("Classification drift")
    counts = {"model": Counter(), "test": Counter()}
    rules = 0
    dest = WORK / "converted"
    dest.mkdir(exist_ok=True)
    for (kind, name, q), (bucket, target) in zip(items, parallel):
        counts[kind][bucket] += 1
        if bucket == "host":
            _, target = convert(q, True)
            if not target or "MIGRATION_HOST(" not in target:
                raise ValueError("missed host")
            rules += 1
        if target and bucket != "infinity":
            (dest / (name + ".sql")).write_text(target)
    ev.save(
        "01",
        sqlglot=sqlglot.__version__,
        counts=counts,
        macros=len(macros),
        custom_rewrites=rules,
        workers=workers,
        dbt_parse_seconds=parse_s,
        serial_seconds=round(single, 3),
        parallel_seconds=round(multi, 3),
        strict_warnings_or_errors=sum(
            x["warning"] + x["error"] for x in counts.values()
        ),
        identical_outputs=True,
    )


if __name__ == "__main__":
    main()
