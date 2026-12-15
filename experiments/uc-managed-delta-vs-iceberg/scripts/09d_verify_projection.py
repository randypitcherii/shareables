"""Read-only correctness probe. Only use on the synthetic 09b/c tables."""

import argparse
import importlib
import json
import re
from pathlib import Path

from _common import sql

hidden = importlib.import_module("09c_hidden_partitions")
LEGACY = ["ids", "mapped", "alias", "no_map", "part_full", "part_missing", "both"]
FILTERS = {
    "id=3": [3],
    "cat LIKE 'we%'": [1, 2],
    "ts>=TIMESTAMP '2026-01-01 00:00:00+00' AND ts<TIMESTAMP '2026-01-02 00:00:00+00'": [2, 3],
}


def check(table, legacy):
    expected = (
        [[1, "west", 90], [2, "west", 70]]
        if legacy
        else [[x["id"], x["cat"], int(x["ts"].timestamp())] for x in hidden.ROWS.to_pylist()]
    )
    cols = "id,cat,v" if legacy else "id,cat,unix_seconds(ts)"
    filters = {"cat='west' AND v=70": [2]} if legacy else FILTERS
    queries = [(f"SELECT {cols} FROM {table} ORDER BY id", expected)] + [
        (f"SELECT id FROM {table} WHERE {p} ORDER BY id", [[i] for i in ids]) for p, ids in filters.items()
    ]
    evidence = []
    for statement, rows in queries:
        a = sql(statement)
        if not a.succeeded:
            code = re.search(r"\[([A-Z0-9_.]+)\]", a.error or "")
            evidence.append({"error": code[1] if code else "query failed"})
            break
        evidence.append({"match": a.rows == [[str(x) for x in row] for row in rows], "rows": a.rows})
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("schema", help="catalog.schema")
    parser.add_argument("--prefix", default="")
    parser.add_argument("--legacy-schema", help="Also query 09b fixtures at catalog.schema")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"\w+\.\w+", args.schema) or not re.fullmatch(r"\w*", args.prefix):
        parser.error("Use simple identifiers")
    if args.legacy_schema and not re.fullmatch(r"\w+\.\w+", args.legacy_schema):
        parser.error("Use simple identifiers")
    names = (LEGACY if args.legacy_schema else []) + list(hidden.CASES)
    results = {
        name: check(
            f"{args.legacy_schema if name in LEGACY else args.schema}.{args.prefix}{name}", name in LEGACY
        )
        for name in names
    }
    args.output.write_text(json.dumps(results, indent=2) + "\n")
    print({k: all(x.get("match", False) for x in v) for k, v in results.items()})
