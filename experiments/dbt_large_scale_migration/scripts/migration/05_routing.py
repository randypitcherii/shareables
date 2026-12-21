"""Paired replay: charge the same completions to two different routing policies."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

from _common import Evidence, cli
from _migration_common import convert

MODEL = "databricks-claude-haiku-4-5"


def worker(q):
    bucket, _ = convert(q)
    prompt = (
        "Audit this BigQuery model for migration to Databricks SQL. Return a one-sentence assessment of likely changes, including any function gaps. SQL: "
        + q
    )
    start = time.perf_counter()
    response = json.loads(
        cli(
            "api",
            "post",
            f"/serving-endpoints/{MODEL}/invocations",
            "--json",
            json.dumps(
                {
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0,
                    "max_tokens": 512,
                }
            ),
        )
    )
    usage = response["usage"]
    return {
        "bucket": bucket,
        "input": usage["prompt_tokens"],
        "output": usage["completion_tokens"],
        "seconds": round(time.perf_counter() - start, 3),
        "truncated": response["choices"][0]["finish_reason"] == "length",
    }


if __name__ == "__main__":
    ev = Evidence()
    queries = [
        f"SELECT id AS event_{i}, url FROM events WHERE id > {i}" for i in range(8)
    ]
    queries.extend(
        [
            "SELECT SAFE_DIVIDE(id, 2) AS ratio FROM events",
            "SELECT SAFE_DIVIDE(id, 3) AS ratio FROM events",
            "SELECT IS_INF(id) FROM events",
            "SELECT STRING_AGG(url ORDER BY url LIMIT 1) FROM events",
        ]
    )
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        rows = list(pool.map(worker, queries))

    def cost(sample):
        return sum(r["input"] + 5 * r["output"] for r in sample) / 1e6

    gated = [r for r in rows if r["bucket"] not in ("unchanged", "rewrite")]
    ev.save(
        "05",
        model=MODEL,
        cases=rows,
        all_seconds=round(time.perf_counter() - start, 3),
        all_usd_at_1_5=cost(rows),
        gated_usd_at_1_5=cost(gated),
        gated_tokens=sum(r["input"] + r["output"] for r in gated),
        all_tokens=sum(r["input"] + r["output"] for r in rows),
    )
