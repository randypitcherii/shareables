# Experiment Scripts

All scripts are invoked via the experiment `Makefile` (`uv run python ...`).

## Prerequisites

1. Authenticated Databricks CLI SSO/OAuth profile (no PATs).
2. A Unity Catalog catalog where the authenticated user can create a schema and a Volume.
3. Workspace access to:
   - Classic single-node job clusters on DBR 16.4 LTS, DBR 18 LTS, and DBR 19
   - Serverless Jobs/Notebooks compute (environment versions 3 and 6)
   - Serverless SQL Warehouses on both Current and Preview channels

## Lifecycle & Scripts

| Script | Make target | Purpose |
|---|---|---|
| `verify.py` | `make verify` | Proves SSO auth, identity provenance across SDK + SQL warehouses, and DBR version availability |
| `setup.py` | `make setup` | Creates the Unity Catalog schema and `results_vol` staging Volume |
| `run_live_probes.py` | `make probes` | Runs Wave 1 (DBR 16.4 table seed → DBR 19 canonical MV DDL), Serverless SQL Warehouse probes (Current + Preview), and Wave 2 (5 parallel Spark compute probes → DBR 16.4 ongoing DML mutations → post-mutation freshness checks). Writes gitignored `results/.live_probes_raw.json`. |
| `01_underlying_tables_dbr16.py` | `make row-1` | Scores Row 01: whether DBR 19+ MVs work directly over DBR 16.4-created Delta tables |
| `02_mv_ddl_by_compute.py` | `make row-2` | Scores Row 02: DDL capability per compute across YAML 0.1, YAML 1.1, and all DBR 19+ features |
| `03_mv_reads_by_compute.py` | `make row-3` | Scores Row 03: SELECT / MEASURE / DESCRIBE compatibility per compute across every MV shape |
| `04_query_time_joins_by_compute.py` | `make row-4` | Scores Row 04: query-time joins with fanout-free numeric verification per compute |
| `05_ongoing_dbr16_pipeline_writes.py` | `make row-5` | Scores Row 05: ongoing DBR 16.4 INSERT/UPDATE/MERGE/DELETE under DBR 19+ MVs + live freshness |
| `06_downstream_materialization_bridge.py` | `make row-6` | Scores Row 06: CTAS Delta materialization bridge from Serverless/DBR 19 back to DBR 16.4 readers |
| `cleanup.py` | `make teardown` | Drops the experiment schema and uploaded workspace job scripts |

## Shared Modules

- `_common.py`: SSO auth, PAT refusal, SQL warehouse execution, public-repo scrubber, and `results/matrix_results.json` writer.
- `spark/mv_specs.py`: Single source of truth for all SQL DDL, read queries, mutations, and expected numerical answers shared between local SQL warehouse probes and remote Spark tasks.
