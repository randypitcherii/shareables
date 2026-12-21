---
name: dbt-warehouse-migration
description: Assess a BigQuery dbt Core project for Databricks SQL, guide incremental conversion, and refresh a local HTML migration report after each build or retry. Use for assessment-only requests, migration planning, or tracking validation progress.
---

# Migrate a dbt project without losing the baseline

**Default to assessment only.** Read existing artifacts, do not edit the source project, and do not execute macros, send SQL to external services, or write to a warehouse without authorization. Support BigQuery → Databricks SQL only. Never assume a clean translation means a successful build or equal data.

## 1. Establish the baseline

Use an absolute `SKILL` path to this directory and a fresh private `OUT` outside the dbt repo. Run commands from the project root. Requires `uv`, Python 3.11+ and, for execution, a separately configured dbt Core CLI, its adapters and OAuth profiles. The scripts do not need the surrounding experiment.

```sh
OUT=$(mktemp -d)
uv run --script "$SKILL/scripts/report.py" --out "$OUT" assess target/manifest.json --workers 4
```

Use a **compiled BigQuery** [manifest](https://docs.getdbt.com/reference/artifacts/manifest-json) with stable unique IDs and project name. If necessary and approved, run `dbt compile --target <source>` first; compilation can execute user macros and query the warehouse. A parse-only manifest leaves models unassessed. Never substitute raw Jinja for compiled SQL.

Open `report.html`. Return the path, bucket counts, missing coverage and next decision. `state.json` is a private work queue keyed by node ID; never publish it. Count project macros separately; inspect dynamic SQL at its call sites. Tests are classified too. The checks flag missing LIMITs and selected unsupported functions, not every dialect difference. Formatting and relation quoting can count as rewrites. Stop here for assessment-only requests.

## 2. Convert on a dedicated branch

Keep the source reference outputs and commit hash. Use a disposable destination schema. For each rewrite candidate, compare `sqlglot.transpile(sql, read='bigquery', write='databricks', unsupported_level=sqlglot.ErrorLevel.RAISE)` with compiled source SQL. Port only the changed expression back to the dbt template; preserve `ref`, `source`, materializations and macros. Never copy compiled warehouse names over source files. Commit each independently verifiable group.

For flagged families, fix one or two examples first. For example, check URL parsing before replacing `NET.HOST`, and check ordered aggregation on empty groups before rewriting a dropped limit. Apply shared rules only after testing NULLs and boundary cases. Use an isolated, qualified function only if authorized. Delegate redacted examples to approved workers if useful; review every returned pattern before execution.

## 3. Refresh the report on each attempt

Configure the dbt destination profile and target explicitly. Use one project, schema, code line and writer per output directory. Keep dbt's default `target/` or export `DBT_TARGET_PATH`; do not override with a different path on the command line. Run one command at a time:

```sh
sh "$SKILL/scripts/checkpoint.sh" "$OUT" build --target "$DESTINATION" -x
# After fixing the failing model, without overwriting target/run_results.json:
sh "$SKILL/scripts/checkpoint.sh" "$OUT" retry
# After all fixes, verify the entire project:
sh "$SKILL/scripts/checkpoint.sh" "$OUT" rebuild --target "$DESTINATION"
```

The wrapper preserves a failing dbt exit code and records partial progress when artifacts exist. If running dbt directly, immediately run `uv run --script "$SKILL/scripts/report.py" --out "$OUT" record target --stage build` (or `retry` / `rebuild`). [dbt retry](https://docs.getdbt.com/reference/commands/retry) needs the previous artifacts; don't compile in between. Repeated invocation IDs do not append. Check that a new numbered snapshot appeared: an early dbt crash may leave only stale artifacts.

Refresh `report.html` after each checkpoint. Compare new successes, regressions, attempts and [elapsed seconds](https://docs.getdbt.com/reference/artifacts/run-results-json) with earlier snapshots. A retry retains prior outcomes for omitted models; skipped models are pending. Counts include ephemeral models, which may never run independently. The scope must remain stable; re-assess separately if models are added or renamed. Rebuild changed upstream dependencies and their descendants rather than trusting retry after earlier successes change.

## 4. Prove the result

Compare row counts, key uniqueness, null rates and representative aggregates on matching snapshots. Report differences separately: the chart tracks dbt outcomes, not data parity. Compare retry with a corrected rebuild on the same code and compute; distinguish elapsed time from billed usage. Do not infer token cost or savings without usage records. Share only reviewed aggregate HTML or screenshots. Do not publish artifacts, credentials or raw SQL.
