# How much of a large dbt migration needs individual attention?

**A clean SQLGlot pass missed every deliberately difficult case.** In this synthetic BigQuery → Databricks SQL project, 10,800 of 12,000 models were unchanged or simple rewrites. One custom rule covered another 840. The last 360 needed two reusable patterns, not 360 independent model calls.

**2026-12-15** · Local Python 3.12, dbt Core 1.12.7, dbt-databricks 1.13.1, SQLGlot 30.40.0. BigQuery ran inline reference queries; a serverless SQL warehouse built an eight-view chain, one seed and one test. **The 12k project was parsed, not warehouse-built.** The distribution is an input, not an estimate of production frequency.

<!-- charts:start -->

![Extra checks flagged 1,200 of 12,000 models](results/inventory.svg)

| Comparison | Baseline | Result | Share or reduction |
|---|---:|---:|---:|
| Unchanged | 12,000 models | 8,400 models | 70% |
| Automatic rewrite | 12,000 models | 2,400 models | 20% |
| Host function | 12,000 models | 840 models | 7% |
| Lost aggregate limit | 12,000 models | 240 models | 2% |
| Dynamic infinity check | 12,000 models | 120 models | 1% |

![The final retry skipped 8 of 10 dbt nodes](results/savings.svg)

| Comparison | Baseline | Result | Share or reduction |
|---|---:|---:|---:|
| 4 workers vs serial | 3.279 s | 1.090 s | 66.8% less |
| Retry vs full rebuild | 15.490 s | 6.905 s | 55.4% less |
| Filtered vs all calls | 1,864 tokens | 378 tokens | 79.7% less |

<!-- charts:end -->

## Findings

Row IDs link to the scripts that produced [the measured results](results/matrix_results.json). ◑ means the observation holds for the stated sample, with the limitation shown.

| # | Question and source | Result | Evidence and boundary |
|---|---|---|---|
| [01](scripts/migration/01_inventory.py) | Does parallel [SQLGlot](https://sqlglot.com/sqlglot.html) agree with serial? | ◑ | Four processes: **1.090 s vs 3.279 s** (3.0×), identical outputs on 12,120 queries. Initial dbt parse: 22.526 s separately. Zero native warnings/errors did not imply correctness. |
| [02](scripts/migration/02_build.py) | Does [dbt retry](https://docs.getdbt.com/reference/commands/retry) avoid successful work? | ◑ | Last retry **6.905 s vs 15.490 s** for the corrected full build, 55.4% less wall time. Skipped one seed and seven views. Two rows agreed with BigQuery. Single warm-warehouse comparison, not billed compute. |
| [03](scripts/migration/03_agents.py) | Can exemplar-guided workers handle [aggregate limits](https://cloud.google.com/bigquery/docs/reference/standard-sql/aggregate_functions#string_agg) and infinity? | ◑ | Jev labeled 4/4; four concurrent Haiku workers returned 4/4 exact replacements with matching live results in 4.982 s overall. Templates supplied; no autonomous code discovery. |
| [04](scripts/migration/04_apply.py) | Do shared rules preserve [dbt refs](https://docs.getdbt.com/reference/dbt-jinja-functions/ref)? | ◑ | Four local migration commits in 10.083 s. Reparse in 22.715 s: 12,121 nodes including seed, all non-seeds retained dependencies. Empty aggregate returned NULL on both engines. Not a proof of all output values. |
| [05](scripts/migration/05_routing.py) | How many assessment tokens does filtering avoid at [illustrative rates](https://platform.claude.com/docs/en/about-claude/pricing)? | ◑ | 12 calls in 4.646 s used 1,864 tokens. Keeping the two flagged calls gives **378 tokens (79.7% fewer)**, $0.001478 vs $0.006780. Paired replay, not a second timed run or a quality comparison. |

### Where the work went

- **70% unchanged**: 8,400 projections and filters, plus all 120 singular tests outside the model denominator. **20% automatic**: 2,400 `SAFE_DIVIDE` calls became `TRY_DIVIDE`.
- **7% one function**: 840 `NET.HOST` calls survived translation but failed on the live chain. A custom generator targeted one SQL UDF wrapping `parse_url`. Only ordinary absolute URLs were compared; malformed inputs may differ.
- **3% residual**: 240 ordered aggregations lost their `LIMIT` silently, and 120 dynamically constructed `IS_INF` macros emitted unresolved calls. The guards are specific to these examples, not a universal detector. Non-finite inputs, collation and broad semantic parity remain untested.

The first `build -x` stopped after seven successes (14.846 s). The first retry resolved the host view, then stopped at the macro (6.470 s). After fixing the macro, the last retry executed just that view and its test. Summed dbt node time fell from 11.173 to 2.511 seconds versus rebuilding. **Node time isn't DBUs**; the warehouse bill and any token savings attributable to retry alone were not measured.

The four conversion calls used **528 input + 122 output** tokens ($0.001138 at assumed $1/$5 per million). Jev added **1,368 input + 324 output** tokens, price unknown. These are separate from row 05 and exclude orchestration. No claim about net project cost: classifier overhead alone can outweigh savings on small samples.

## Use this on your project

Copy the [dbt warehouse migration skill](skills/dbt-warehouse-migration/SKILL.md) with its scripts into your agent’s skills directory. Start with a compiled BigQuery manifest. The skill keeps the assessment, then refreshes a standalone HTML report after each Databricks build or retry, including failed attempts with valid artifacts.

**Preview without credentials:** after `make setup`, run `make report`. Open `assessment.html` and `report.html` in the printed directory, or inspect `001.html` through `004.html` for each checkpoint. This replays the recorded experiment; it does not run dbt or inference.

[Assessment screenshot](docs/assessment.png) · [Build progress screenshot](docs/progress.png)

## Reproduce

1. Install `uv`, Git, Google Cloud CLI with `bq`, and Databricks CLI. Use OAuth accounts with BigQuery query permission and a disposable writable catalog on Databricks. The latter needs schema, table, view and function creation. No permanent source dataset is created.
2. `cp .env.example .env` and fill in local settings. Run `make setup && make test` (offline tests require no credentials), then `make verify && make test-infrastructure`.
3. `make inventory && make build` for the scale inventory and the isolated live chain. The build intentionally fails twice before succeeding.
4. `make agents && make apply && make routing` for the inference and graph experiments. These require billable model access and a separate Jev CLI for `agents`; see [script prerequisites and scopes](scripts/README.md). Use `make` for all commands.
