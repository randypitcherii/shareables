import json
import time
from concurrent.futures import ThreadPoolExecutor

from _common import E, Evidence, bq, cli, run, sql

MODEL = "databricks-claude-haiku-4-5"
# Reviewed exemplars. Never execute free-form model output.
RULES = {
    "infinity": "ABS(CAST(id AS DOUBLE)) = CAST('Infinity' AS DOUBLE)",
    "limit": "ARRAY_JOIN(SLICE(SORT_ARRAY(COLLECT_LIST(url)), 1, {n}), ',')",
}
DATA = "(SELECT 1 AS id, 'z' AS url UNION ALL SELECT 2, 'a' UNION ALL SELECT 3, 'm') AS events"


def task(case):
    kind, n = case
    expr = (
        f"STRING_AGG(url ORDER BY url LIMIT {n})"
        if kind == "limit"
        else f"IS_INF(id + {n})"
    )
    expected = RULES[kind].format(n=n).replace("CAST(id ", f"CAST(id + {n} ")
    j = json.loads(
        run(
            "uv",
            "run",
            "--no-project",
            "python",
            E["JEV"],
            "ask",
            "--state",
            expr,
            "--choice",
            "cause=Which semantics must be preserved?:infinity|limit|other",
            "--format",
            "json",
        )
    )
    label = j["answers"]["cause"]["answer"]
    label = label if label in RULES else "other"
    prompt = f"""Convert BigQuery expression to Databricks SQL. Return ONLY the replacement expression. Follow the exact template for the input, substituting id with the entire argument and {{n}} with the actual limit. Classifier hint: {label}. Templates: {json.dumps(RULES)}. Expression: {expr}"""
    r = json.loads(
        cli(
            "api",
            "post",
            f"/serving-endpoints/{MODEL}/invocations",
            "--json",
            json.dumps(
                {
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0,
                    "max_tokens": 120,
                }
            ),
        )
    )
    output = r["choices"][0]["message"]["content"].strip()
    accepted = output == expected
    matched = False
    if accepted:
        q = (
            "SELECT {} AS v FROM "
            + DATA
            + (" ORDER BY id" if kind == "infinity" else "")
        )
        src = bq(q.format(expr))
        dst = sql(q.format(expected))
        matched = [str(x["v"]).lower() for x in src] == [x[0] for x in dst] and bool(
            dst
        )
    u = r["usage"]
    return {
        "kind": kind,
        "n": n,
        "jev_model": j["model"],
        "label": label,
        "jev_input": j["usage"]["input_tokens"],
        "jev_output": j["usage"]["output_tokens"],
        "input": u["prompt_tokens"],
        "output": u["completion_tokens"],
        "accepted": accepted,
        "matched": matched,
    }


if __name__ == "__main__":
    ev = Evidence()
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        rows = list(pool.map(task, [(k, n) for k in RULES for n in (1, 2)]))
    ev.save(
        "03",
        workers=4,
        model=MODEL,
        seconds=round(time.perf_counter() - start, 3),
        cases=rows,
        worker_usd_at_1_5_per_million=sum(r["input"] + 5 * r["output"] for r in rows)
        / 1e6,
        jev_usd=None,
    )
