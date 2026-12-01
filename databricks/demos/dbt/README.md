# dbt for Databricks — Why should you care?

This reference dbt project builds Databricks cost and usage analytics with version-controlled jobs.

## Delivery architecture

![Scheduled dbt builds use a versioned Databricks workflow and durable artifacts](docs/diagrams/scheduled-builds-migration.png)

Source: [`docs/diagrams/scheduled-builds-migration.html`](docs/diagrams/scheduled-builds-migration.html).
Regenerate it with the `diagram` skill. The render command is in the file header.

## The Problem
Tired of this data engineering chaos?
- SQL spaghetti scattered across unversioned notebooks?
- Zero confidence because you can't test your data transformations?
- Endless copy-pasting leading to a fragile, unmaintainable mess?
- Undocumented data models that nobody understands?
- Manual, error-prone deployments slowing you down?

## The Solution: dbt
dbt is your secret weapon. It supercharges your Databricks workflows:
- **Leverages Databricks Compute, Saves Money**: dbt pushes all transformation logic directly into Databricks, efficiently using its parallel compute capabilities to reduce costs.
- **Version-Controlled & Modular SQL**: All your SQL lives in git. Build reusable, maintainable data models with macros and `ref()` functions.
- **Rich Ecosystem of Packages**: Tap into a vast library of pre-built dbt packages for data quality, transformations, migrations, and more, accelerating your development.
- **Testing & Validation**: Ensure your data meets expectations with built-in testing frameworks.
- **Automatic Documentation**: Generate comprehensive, up-to-date documentation for your entire data landscape.
- **CI/CD Ready**: Automate your deployments and move code seamlessly between environments.
- **Widely Adopted & Easy to Learn**: dbt is a popular, well-documented tool with a gentle learning curve. Plus, LLMs are surprisingly good at generating dbt code and answering your questions!

## What dbt is NOT
- dbt is NOT the same as dbt Cloud (the paid SaaS product)
  - `pip install dbt-databricks` and you're done
  - in fact, `dbt-databricks` is ENTIRELY built by DATABRICKS! Using `dbt-databricks` is like using `dbutils`, `databricks-sdk`, or `databricks-connect`
- dbt is NOT an ETL/ELT tool like Fivetran (it's the T in ELT)
- dbt is NOT a data warehouse or legacy ETL tool
  - dbt can not do compute. It must use Databricks to do any data processing.
- dbt is NOT taking compute away from Databricks - it USES Databricks compute

## What dbt IS

dbt is a command-line tool that:
1. Takes simple SQL select statements
2. Builds parellel deployments by default
3. Scams people into using version control, CICD, and testing
4. Manages your dev/test/prod/etc.. isolation automatically
5. Tests your data AND your transformations
6. Generates lineage documentation (and pushes it into databricks UC)

It's a complete workflow for managing data transformations in your warehouse.

It is the paved path that databricks users are desperate for.

---

# What this project builds: Databricks cost & usage analytics

This is a **reference implementation**. It models the Databricks **`system` catalog** —
specifically `system.billing.usage` and `system.billing.list_prices` — into cost-monitoring
and usage analytics.

Why the `system` catalog? Its schema is **identical on every Databricks workspace and every
cloud** (AWS / Azure / GCP), and the data updates continuously. That makes these models
portable: clone this project, point it at *your* workspace, and you get working cost analytics
out of the box.

```
sources   system.billing.usage   system.billing.list_prices
   │
   ▼
staging   stg_billing__usage     stg_billing__list_prices            (views: clean + rename)
   │
   ▼
modeled   int_usage_priced       (INCREMENTAL, record grain)         (join usage → effective price)
   │                              → list_cost = usage_quantity × effective_list_price
   ▼
marts     cost_daily             cost_by_workspace   cost_by_sku      (tables: analytics rollups)
          cost_by_product        cost_by_tag (showback)
```

**Key modeling choices**
- **Effective list price.** Cost uses `pricing.effective_list.default` (resolves list +
  promotional pricing) — the value Databricks documents for calculating cost.
- **Incremental fact.** `int_usage_priced` is `materialized: incremental` (merge on `record_id`).
  Incremental runs scan only recently-**ingested** usage: the 3-day lookback keys on
  `ingestion_date`, not `usage_date`, because corrections (`record_type` retraction /
  restatement) are new rows that carry the *original* usage date — sometimes weeks old —
  with a fresh ingestion date. A usage-date lookback would silently miss them. Full refresh
  is bounded by the `usage_history_days` var (default 90; pass a smaller value for quick demos).
- **`list_cost`, not "spend".** `list_prices` is the published list price; it does **not**
  include account-level discounts, so `list_cost` is a list-price estimate, not invoiced spend.
- **Account-level usage.** Some usage (storage, network, certain serverless features) has a
  NULL `workspace_id`; `cost_by_workspace` surfaces it as an explicit `(account-level)` bucket
  so it is attributed rather than silently dropped.
- **Currency-safe rollups.** Every mart carries `currency_code` in its grain — costs are
  never summed across currencies, so multi-currency accounts get correct numbers.
- **Tests prove correctness, not just success.** Beyond `not_null`/`unique`/`accepted_values`,
  every mart has a `dbt_utils.unique_combination_of_columns` test pinning its grain (a
  fan-out from a bad upstream join fails loudly), and two singular tests guard against the
  classic "green build, NULL costs" failure: `assert_recent_cost_is_positive` (a recent
  settled day must have positive cost) and `assert_dbu_usage_is_priced` (≤5% of recent DBU
  usage may be unpriced). In production, a source-freshness task runs *before* the build,
  so a stalled `system.billing` pipeline fails the run instead of staying green.

## Metric views: a governed semantic layer over the whole system catalog

`models/metric_views/` ships 24 **Unity Catalog metric views** covering the system
catalog's fact tables — billing usage, job/pipeline runs, query history, compute
timelines, audit/lineage events, serving and AI-gateway usage — ported from
[HobbsAnalytics/databricks-metric-views-system-tables](https://github.com/HobbsAnalytics/databricks-metric-views-system-tables),
where every join was SQL-validated N:1. Each model body IS the metric-view YAML
(dimensions + measures); dbt-databricks' `metric_view` materialization deploys it via
`CREATE VIEW ... WITH METRICS LANGUAGE YAML`, and `{{ source() }}` calls give every view
real lineage back to its `system.*` tables. Measures are queried with `MEASURE()`:

```sql
SELECT `Billing Origin Product`, MEASURE(`List Cost (USD)`) AS list_cost_usd
FROM <catalog>.<schema>.billing_usage_metrics
WHERE `Usage Date` >= current_date() - INTERVAL 7 DAYS
GROUP BY ALL ORDER BY list_cost_usd DESC;
```

The views read `system.*` sources directly on purpose (no staging hop): upstream
validated the joins against the raw system tables, and each view is self-contained —
point-in-time SCD windows are computed in inline join sources. Two of the 26 ported
views (`dq_monitoring_metrics`, `data_classification_metrics`) ship `enabled=false`:
their source schemas deny SELECT even with catalog-wide SELECT on `system` and need
their own explicit grant.

**The system catalog can change under us — the tests are built to catch it.** These
models sit on 38 `system.*` tables Databricks evolves on its own schedule, so the suite
watches two failure classes:

- **Structure drift.** `seeds/system_table_schema_contract.csv` pins every system-table
  column the views were validated against. `assert_system_source_columns_match_contract`
  **fails** when a contracted column disappears or changes base type;
  `assert_system_source_full_types_match_contract` **warns** when a struct/map quietly
  gains fields (additive, usually benign — review it, then refresh the contract row).
  A view referencing a dropped column also fails loudly at `CREATE` time on every run.
- **Stale core assumptions.** The joins assert at-most-one match, so
  `dbt_expectations` tests pin the keys that make that true (`workspaces_latest`
  uniqueness — 22 joins ride on it — `node_types` and `list_prices` compound keys), and
  `assert_billing_usage_metrics_no_join_fanout` recomputes the raw fact count and compares
  it to `MEASURE(`Usage Records`)` over the same window: if ANY join starts fanning out,
  the numbers stop matching.

**Proving why metric views matter for AI agents (MLflow eval).** `evals/metric_views_spend/`
runs the exact same LLM and SQL tool loop against **raw `system.*` tables** vs
**`billing_usage_metrics`** across 12 real FinOps questions (live ground truth, `@mlflow.trace`
spans, `mlflow.genai.evaluate`, and `mlflow.genai.compare_evaluations`). Run it with:

```bash
make metric-views-eval
```

On a live 7-day run with `databricks-claude-sonnet-4-6`, the metric view raised answer accuracy
from **58.3% → 91.7%** while cutting SQL calls by **57%** (6.17 → 2.67, p=0.002) and tokens
by **54%** (21.3k → 9.8k, p=0.0049). See **[evals/metric_views_spend/README.md](evals/metric_views_spend/README.md)**.

## S3 storage analytics: what your buckets cost, and what to delete

`tag:s3_inventory` turns [AWS S3 Inventory](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory.html)
reports into storage answers: size by bucket, by table, and by whether anyone still uses
the table; which buckets have versioning on; and a ranked list of savings opportunities
with an estimated monthly $ figure.

```
sources   S3 Inventory   system.information_schema.tables   system.access.table_lineage
   │      (or the sample seeds in seeds/s3_inventory/ when no inventory is configured)
   ▼
staging   stg_s3_inventory__objects   __uc_tables   __table_access_events        (views)
   ▼
modeled   int_s3_inventory__objects          latest snapshot per bucket, priced per version
          int_s3_inventory__table_paths      UC table roots + unregistered Delta roots, active/inactive
          int_s3_inventory__delta_snapshot_files (PYTHON) files each Delta log references
          int_s3_inventory__delta_file_status    SQL: should each Delta file be here?
          int_s3_inventory__objects_classified   owner table + at most ONE savings opportunity
   ▼
marts     s3_storage_by_bucket   s3_storage_by_versioning_status   s3_storage_by_table_path
          s3_storage_by_table_activity   s3_storage_savings_opportunities
          s3_inventory_snapshot_health   (every snapshot: lag, gaps, volume, ingested_at)
   ▼
metric    s3_storage_metrics   s3_inventory_pipeline_health_metrics   (UC metric views)
views        ▼
          S3 Storage dashboard (resources/s3_storage.dashboard.yml) -- reads the metric views directly
```

| Question | Mart |
|---|---|
| How big is each bucket, and what does it cost? | `s3_storage_by_bucket` |
| Which buckets have versioning enabled, and what do noncurrent versions cost? | `s3_storage_by_versioning_status` (+ `versioning_status` on every bucket) |
| How big is each table, including unregistered Delta tables and untracked prefixes? | `s3_storage_by_table_path` |
| How much storage sits under tables nobody reads or writes? | `s3_storage_by_table_activity` |
| Where can we save, and how much? | `s3_storage_savings_opportunities` |
| Anything else, sliced any way | `s3_storage_metrics` (metric view) |
| Can I trust today's numbers? | `s3_inventory_pipeline_health_metrics` (metric view) / `s3_inventory_snapshot_health` |

**Key modeling choices**
- **Table attribution by longest prefix.** Each object's directory maps to the innermost
  table root that contains it, so `.../orders` never claims `.../orders_v2`. Roots come from
  UC `storage_path`s, plus any `_delta_log/` prefix no UC table owns — an unregistered Delta
  table, which is usually scratch output or a dropped table whose data was never deleted.
- **Active = touched recently.** A table is `active` when table lineage shows a read or
  write (by name, or by direct `s3://` path) within `DBT_S3_INVENTORY_ACTIVE_DAYS` (90) of
  the snapshot.
- **Versioning is inferred.** S3 Inventory doesn't report the bucket setting, so the status
  comes from version fields: `enabled`, `suspended`, `disabled`, or `unknown` when the report
  lists current versions only. Configure inventories with **Include all versions**.
- **One opportunity per byte.** Priority order: expire noncurrent versions → remove expired
  delete markers → archive/drop inactive tables → review unregistered data → fix sub-128 KB
  objects in IA / Glacier IR → tier cold Standard data to Intelligent-Tiering. Savings add
  up without double counting. Noncurrent age uses the time the *next* version landed, the
  same way lifecycle `NoncurrentDays` counts.
- **Delta on a versioned bucket.** VACUUM "deletes" files, but versioning keeps every one as
  a noncurrent version. `noncurrent_bytes` per table shows that hidden cost.
- **Prices are a seed.** `seeds/s3_inventory/s3_storage_class_pricing.csv` holds us-east-1
  list storage prices. Edit it for your region or contract. Request, transition, and
  early-deletion charges are not modeled.

**Should each Delta file be here?** Under every Delta table root, each current object is
checked against the transaction logs. The S3 Inventory says what *is* there; the logs say
what *should* be:

| `delta_file_status` | Meaning |
|---|---|
| `active` | Some table's current snapshot references it. Shallow clones count, so a clone keeps its source's files alive (`is_kept_alive_by_other_table`). |
| `delta_metadata` | `_delta_log/`, checkpoints, deletion vectors, other `_` / `.` paths |
| `retained` | Removed inside `delta.deletedFileRetentionDuration`, or newer than that. Time travel needs it. |
| `vacuum_eligible` | **Shouldn't be here.** No table references it, and it was provably not removed inside the window. This becomes the `vacuum_unreferenced_files` opportunity. |
| `unreferenced` | Not referenced and older than the window, but unproven (see below) |
| `not_checked` | The table's log couldn't be read |

Python does exactly one thing here: `int_s3_inventory__delta_snapshot_files` asks each table
for `inputFiles()`, which reads only the log and no data. It asks twice: as of the inventory
snapshot, and just before each commit inside the retention window that removed files.
Everything else is SQL. Why not one time-travel read at the retention boundary? Databricks
refuses to time travel to any version committed before `now − retention`. So the files
removed by the *first* in-window commit can't be named. The model passes that commit's
removed-file count to SQL, and when it's nonzero, leftovers stay `unreferenced` rather than
being called safe to delete. In sample mode a seed stands in for the Python model.

**The versioning surprise.** On a versioned bucket, VACUUM, `DROP ... PURGE`, or any delete
only turns files into noncurrent versions, and those keep billing. Removal opportunities on
versioned or suspended buckets say so in `recommended_action`. Noncurrent bytes per table
show what earlier VACUUMs left behind.

**Metric views and the dashboard.** Two UC metric views put a governed semantic layer on
top. Every dimension and measure has a display name, a comment that explains how to use it,
synonyms ("size", "spend", "waste", "unused"), and a format (bytes, USD, %). That way Genie,
an agent, or a person writing `MEASURE()` SQL can explore without reading the dbt code:

```sql
SELECT `Bucket`, `Table Activity`,
       MEASURE(`Total Storage`), MEASURE(`Estimated Monthly Savings`)
FROM <catalog>.<schema>.s3_storage_metrics
GROUP BY ALL ORDER BY 4 DESC;
```

The **S3 Storage** AI/BI dashboard (`make s3-storage-dashboard` regenerates it from
`scripts/build_s3_storage_dashboard.py`) has no SQL of its own. Every dataset is one of the
metric views, so the dashboard, Genie, and ad-hoc queries can't disagree. Tabs: Overview,
Versioning, Tables, **Delta files**, Savings, Explore, and **Pipeline health**. Tests pin it down:
`tests/test_s3_storage_dashboard.py` checks that every dashboard field exists in the views and
that every field carries its metadata, and two dbt tests check that the views' totals match
the marts per bucket.

**Pipeline health.** `s3_inventory_snapshot_health` checks every retained snapshot, not
just the latest. Each snapshot gets a `health_status` that names the first check it fails:

- `missing_ingested_at`: rows without an ingest timestamp
- `malformed_rows`: rows with no key or size
- `late_ingest`: landed more than `DBT_S3_INVENTORY_MAX_INGEST_LAG_HOURS` (24) after the snapshot
- `delivery_gap`: more than `DBT_S3_INVENTORY_MAX_SNAPSHOT_GAP_HOURS` (36) since the previous snapshot
- `volume_shift`: bytes moved more than `DBT_S3_INVENTORY_MAX_VOLUME_CHANGE` (50%)
- `unpriced_storage`: a storage class missing from the pricing seed

The health metric view adds checks that depend on the clock: stale buckets, hours since the
latest snapshot, since the last ingest, and since the last dbt build.

**`ingested_at` on every raw row.** House standard: raw tables record when each row
landed. The inventory ingestion below stamps it, staging carries it through, and
`assert_s3_inventory_rows_have_ingested_at` fails the build if any row is missing it.
Ingest lag (`ingested_at` minus the snapshot time) is the core health signal.

**Zero config by default.** With `DBT_S3_INVENTORY_TABLE` unset, the pipeline builds from
sample seeds: four buckets, one per versioning state, that cover every opportunity, plus
older snapshots that trip each health check. Singular tests in `tests/s3_inventory/` assert
the exact expected sizes, attribution, savings, and health statuses.
That's what CI runs. A reconciliation test runs in every mode and checks that every byte
lands in exactly one bucket row and one table row.

**Point it at real inventory**
1. Turn on S3 Inventory for each bucket: daily, **Parquet**, **Include all versions**, and
   the size, last-modified, storage-class, Intelligent-Tiering-access-tier, and multipart
   fields.
2. Land the reports in one table with the standard field names, plus a `dt` column for
   the snapshot and an `ingested_at` timestamp. Each delivery is a full listing, so append
   each new `dt` once. Staging keeps every snapshot, and the modeled layer picks the latest
   per bucket. One way to do it, from the Hive-compatible `hive/dt=.../symlink.txt`
   manifests. Run it daily, once per source bucket; it is idempotent:
   ```sql
   -- first run creates the table; later runs append only snapshots not yet loaded
   CREATE TABLE IF NOT EXISTS main.s3_inventory.inventory AS
   SELECT *, CAST(NULL AS STRING) AS dt, CAST(NULL AS TIMESTAMP) AS ingested_at
   FROM read_files('s3://<inventory-dest>/<source-bucket>/<config-id>/data/', format => 'parquet')
   LIMIT 0;

   INSERT INTO main.s3_inventory.inventory
   WITH symlinks AS (
     SELECT regexp_extract(_metadata.file_path, 'dt=([^/]+)/', 1) AS dt, value AS data_file
     FROM read_files('s3://<inventory-dest>/<source-bucket>/<config-id>/hive/', format => 'text')
   )
   SELECT inv.*, symlinks.dt, current_timestamp() AS ingested_at
   FROM read_files('s3://<inventory-dest>/<source-bucket>/<config-id>/data/', format => 'parquet') AS inv
   JOIN symlinks ON inv._metadata.file_path = symlinks.data_file
   WHERE symlinks.dt NOT IN (
     SELECT DISTINCT dt FROM main.s3_inventory.inventory WHERE bucket = '<source-bucket>'
   );

   -- bound history: the health mart scans every retained snapshot
   DELETE FROM main.s3_inventory.inventory
   WHERE dt < date_format(current_date() - INTERVAL 90 DAYS, 'yyyy-MM-dd');
   ```
3. Set `DBT_S3_INVENTORY_CATALOG`, `DBT_S3_INVENTORY_SCHEMA`, and `DBT_S3_INVENTORY_TABLE`
   (see `template.env`), then run `uv run dbt build -s tag:s3_inventory`. CSV inventories
   also need `DBT_S3_INVENTORY_KEYS_URL_ENCODED=true`. Run as a principal that can see
   every table in the metastore. Tables it can't see show up as unregistered data.
4. `make deploy` ships the S3 Storage dashboard with the rest of the bundle. It reads the
   metric views in your dev schema (dev) or `metric_views` (prod, via `s3_storage_schema`).

---

# Migration patterns: Python, UDFs, dynamic SQL, validation

`models/patterns/` holds small, runnable answers to the questions teams ask
when they move Python-heavy pipelines into dbt. Every example builds on
**synthetic data**, so it runs on a fresh clone:

| Pattern | Example |
| --- | --- |
| Python model (`mapInPandas`, serverless) | `audience_interest_embeddings.py` |
| Decompose a Python pipeline without a rewrite | [docs/patterns/python-decomposition.md](docs/patterns/python-decomposition.md) |
| Python UDF managed by dbt | `functions/patterns/normalize_region_code.py` |
| Dynamic SQL, compile time vs run time | `macros/patterns/one_hot.sql` |
| Seed-based validation (IANA timezones, ISO region codes) | `seeds/patterns/`, `audience_members_validated.sql` |

```bash
make patterns           # = uv run dbt build -s tag:patterns
```

The folder is tagged `patterns`, never `daily`, and is disabled in production.
See **[models/patterns/README.md](models/patterns/README.md)** for each
pattern and when to use it.

---

# AI/ML inference: apply a Unity Catalog model from dbt

![dbt applies one Unity Catalog model two ways, at batch time](docs/diagrams/ai-ml-inference.png)

`models/ai_ml_inference/` applies an MLflow model that is **already logged in
Unity Catalog** to a table, in batch, two ways: a dbt Python model that loads
the model (path A), and `ai_query()` against a serving endpoint (path B). A
test proves both give the same answer. dbt never trains or registers a model.
The demo uses `system.ai.bge_small_en_v1_5`, which every workspace has.

```bash
make ai-ml-inference            # = uv run dbt build -s tag:ai_ml_inference
make ai-ml-inference-endpoint   # once, to enable path B
```

See **[models/ai_ml_inference/README.md](models/ai_ml_inference/README.md)**
for how each path runs and how to choose.

---

# AI Gateway improvement loop: what to change in your AI usage

`models/ai_gateway_improvement/` turns Unity AI Gateway logs into a ranked
list of fixes. It runs hourly as the first `tag:hourly` models, so
`dbt Hourly` now runs on schedule. Each run does four things:

- **Sessions.** It rebuilds sessions from `system.ai_gateway.usage`. The data
  lands in a streaming table, then flows through incrementally refreshed
  materialized views.
- **Transcripts.** It distills message content from every inference table it
  can read.
- **Scoring.** It scores each finished session once with `ai_decide`,
  including quality, complexity, token efficiency, friction, and outcome.
- **Recommendations.** It publishes about 15 detectors, each with estimated
  monthly dollars and the number of people impacted, plus an AI/BI dashboard
  to dig in.

```bash
make ai-gateway        # = uv run dbt build -s tag:ai_gateway_improvement
make ai-gateway-eval   # golden-set accuracy check for the ai_decide rubrics
```

See **[models/ai_gateway_improvement/README.md](models/ai_gateway_improvement/README.md)**.
It covers where message content comes from (the system tables have none),
how sessions are rebuilt, and how the scores stay reliable.

---

# Environments & schema routing — the "no `dbt init`" pattern

This project is configured so a brand-new contributor can clone it and run `dbt build` with
**zero configuration** — no `dbt init`, no copying a template, no secrets. The trick:

**1. Three project vars, each `env_var('X', '<dev fallback>')`** (see `dbt_project.yml`):

| var | env var | dev fallback |
|-----|---------|--------------|
| `deployment_environment` | `DBT_DEPLOYMENT_ENVIRONMENT` | `development` |
| `default_catalog` | `DBT_DEFAULT_CATALOG` | `rpw_dev` |
| `default_schema` | `DBT_DEFAULT_SCHEMA` | `dbt` |

The dev fallbacks live in source control (publicly visible) — in exchange, dev "just works".
Non-dev deployments inject the real values via environment variables.

`DBT_DEFAULT_CATALOG` also decides where the dev **bundle** deploys: `make deploy` passes it
as the bundle's `dev_catalog` variable (default `rpw_dev`). One setting in `.env` moves dbt
dev builds, the artifacts volume, the docs app, and the dashboards together.

**2. A committed `profiles.yml`** (yes, in the repo):
- `dev` target → **SSO OAuth (U2M)**. Stores **no secret**, so it is safe to commit. First run
  opens a browser for login (or reuses your `databricks auth login` session).
- `ci` / `prod` targets → **M2M OAuth**, every value read from env vars. Nothing sensitive on disk.
- **`host` and `http_path` have NO in-repo fallback** — they're workspace-specific and are internal
  infra identifiers we don't publish, so you must set `DBT_HOST` / `DBT_HTTP_PATH` (copy
  `template.env` → `.env`). `catalog` / `schema` keep dev fallbacks so schema routing stays zero-config.
- The M2M client secret uses the **`DBT_ENV_SECRET_`** prefix, so dbt masks it in logs and forbids
  it outside `profiles.yml` (it can never leak into compiled SQL or the warehouse).

**3. A `generate_schema_name` override** keyed on `deployment_environment`:

| environment | schema behavior |
|-------------|-----------------|
| `development` | Everything lands in ONE per-user schema: `{default_schema}_{username}` (e.g. `dbt_randy_pitcher`). Per-layer `+schema` configs are intentionally ignored, so your whole build stays in your personal sandbox and never collides with a teammate. The username comes from `DBT_DEV_USER` → OS `USER` → `dev_user`. |
| `ci_testing` | `default_schema` is used **unmodified**. CI sets `DBT_DEFAULT_SCHEMA` to a build-scoped name (e.g. `dbt_<project>_pr<pr>_build<run>`), giving every PR build a fully isolated, disposable namespace. |
| `production` | `default_schema` only when a model declares no custom schema; otherwise the model's `+schema` is used **unmodified** — so prod spreads across purpose-built namespaces (`staging`, `modeled`, `mart`, …). |

A matching `generate_database_name` override routes models to `default_catalog` the same way.

> Note: in `development` you will see staging/modeled/mart models all land in your single
> `dbt_<username>` schema. That is intentional — only prod splits per layer.

---

# Run it

### 1. Install dependencies (uv)

This project pins Python via `.python-version` (3.12). `uv.lock` is intentionally **not**
committed (see `.gitignore`): on Databricks-managed machines `uv` rewrites registry sources
to the internal PyPI proxy, which would be wrong for everyone else — so each clone resolves
against its own registry configuration.

The `Makefile` wraps the golden path (THE_ONE_TRUE_WAY #16) — every dbt command runs
via `uv run` inside the venv that `uv sync` builds from `pyproject.toml`, which carries
the project's EXACT dbt version pin:

```bash
cd databricks/demos/dbt
make deps               # = uv sync (venv from pyproject.toml) + uv run dbt deps (dbt packages)
```

### 2. Configure the connection + authenticate (dev = SSO, one time)

Set the two required connection vars (no in-repo fallback), then log in:

```bash
cp template.env .env           # then edit DBT_HOST + DBT_HTTP_PATH
                               # (dbt core 1.12+ auto-loads .env from this directory)

databricks auth login --profile DEFAULT     # opens a browser for SSO
```

`dbt` (with `auth_type: oauth`) reuses this session — no token stored in the repo.

### 3. Build

The committed `profiles.yml` lives in this directory and dbt picks it up from the
working directory automatically:

```bash
make build              # = uv run dbt build (dev target, full 90-day history)

# quick demo: only the last 14 days of usage
uv run dbt build --vars '{usage_history_days: 14}'
```

(`make run` and `make test` wrap `dbt run` / `dbt test` the same way.)

That creates your `dbt_<username>` schema and builds + tests the whole DAG. Then explore:

```sql
select * from <your_catalog>.dbt_<username>.cost_daily order by usage_date desc;
```

### 4. Docs & freshness (optional)

```bash
uv run dbt source freshness --target dev --profiles-dir .   # warns at 24h, errors at 48h
uv run dbt docs generate --target dev --profiles-dir . && uv run dbt docs serve
```

---

# Production DAB: state capture + hosted docs

This demo also includes a Databricks Asset Bundle (`databricks.yml`) for production operations:

- A managed Unity Catalog volume for production dbt artifacts.
- A daily serverless workflow job that checks source freshness, runs `dbt build -s tag:daily`,
  captures the production state artifacts, and regenerates dbt docs.
- A Databricks app that serves the generated dbt docs from the volume.

Every job runs as a **dedicated service principal** (`run_as` per job in the prod target),
never the deploying human, and the bundle deploys under the production SP's own workspace
folder so production isn't coupled to anyone's home directory. There are two SPs, looked up
by display name:

- **`dbt_prod_sp`** runs CD/Daily/Hourly and owns everything durable: it needs SELECT on
  `system.billing`, ownership-level access to the production catalog/schemas, and WRITE on
  the artifacts volume.
- **`dbt_ci_sp`** runs CI and nothing else. It owns the CI catalog the disposable per-PR
  schemas land in. On the production catalog it holds the standard **read-only** set from
  [THE_ONE_TRUE_WAY #7](THE_ONE_TRUE_WAY.md#7-least-privilege-per-environment--and-run_as-is-the-credential):
  `USE CATALOG`, `USE SCHEMA`, `SELECT` (relations), `EXECUTE` (functions) and `READ VOLUME`
  (the state manifest). That covers everything Slim CI defers to production, and a CI run of
  unreviewed PR code cannot write to production by accident:

  ```sql
  GRANT USE CATALOG, USE SCHEMA, SELECT, EXECUTE, READ VOLUME ON CATALOG rpw_prod TO `<dbt_ci_sp application id>`;
  ```

The deploying identity needs CAN_USE on both SPs — including `dbt_prod_sp` itself, since the
CD job redeploys this bundle as the production SP and must set the CI job's `run_as`. Both
SPs also need CAN_USE on the `dbt_wh` SQL warehouse (dbt's first connection fails with
PERMISSION_DENIED on the SQL endpoint otherwise).

Production runs also apply **grants as code**: every `dbt build` grants `SELECT` on the marts
to `account users` (see `+grants` in `dbt_project.yml`) — consumers get access as part of the
run, not via manual GRANT statements.

Default production artifact paths:

```text
/Volumes/rpw_prod/dbt_artifacts/dbt_demo_artifacts/state/latest
/Volumes/rpw_prod/dbt_artifacts/dbt_demo_artifacts/docs/latest
```

Deploy and run:

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run dbt_production_daily -t prod
databricks bundle run dbt_docs -t prod
```

The bundle looks up a SQL warehouse named `dbt_wh` and service principals named `dbt_prod_sp`
and `dbt_ci_sp` by default. Override any of them when deploying if your workspace uses
different names:

```bash
databricks bundle deploy -t prod \
  --var="warehouse_id=<warehouse-id>" \
  --var="production_service_principal=<sp-application-id>" \
  --var="ci_service_principal=<sp-application-id>"
```

The docs app derives its `/Volumes/<catalog>/<schema>/<volume>` path from the same
`production_catalog`, `production_artifact_schema`, and `production_artifact_volume` bundle variables
that the job uses. You can also set `DBT_ARTIFACT_VOLUME_FULL_NAME` to `catalog.schema.volume` for a
single injected value.

---

# CI/CD

The whole lifecycle in one view — what each git state is, which service principal it runs
as, and which catalog it lands in:

![Git lifecycle → service principals → catalogs](docs/diagrams/06-git-lifecycle-environments.svg)

The [orchestration migration guide](docs/ORCHESTRATION_MIGRATION_GUIDE.md) shows the full
move from external job settings to scheduled builds, Slim CI, state-based CD, and one
uv-owned dbt adapter version.

CI is **live**: [`.github/workflows/dbt-ci.yml`](../../../.github/workflows/dbt-ci.yml)
builds and tests every PR that touches this project, into its own disposable schema:

```bash
DBT_DEPLOYMENT_ENVIRONMENT=ci_testing
DBT_DEFAULT_CATALOG=rpw_ci   # the CI catalog -- production is read-only to CI
DBT_DEFAULT_SCHEMA=dbt_rpw_dbt_databricks_reference_pr${PR_NUMBER}_build${RUN_NUMBER}
```

Because the schema name carries the PR number **and** the build number, a re-run after a fix
builds fully isolated from the previous attempt.

**Where it runs.** GitHub is only the gate and the trigger — dbt executes in the
`dbt CI` **Databricks job** ([`resources/dbt_ci.job.yml`](resources/dbt_ci.job.yml)):
defined, unscheduled, parameterized, serverless. The workflow passes job parameters
(`git_ref` = PR head SHA, `ci_schema`) and polls the run. Why a job instead of
running dbt on the runner:

* **centralized logs** — every dbt run (CI and prod) lives in the Jobs UI;
* **uv pins dbt** — the tasks run `dbt` via `uv sync` from `pyproject.toml`
  ([`scripts/databricks_dbt_runner.py`](scripts/databricks_dbt_runner.py)), so a dbt
  upgrade is a one-line PR, never a job edit (no managed `dbt_task` type anywhere);
* **`--fail-fast`** — CI builds stop at the first failure;
* **one committed `profiles.yml`** — dev/ci/prod all resolve from the same file with
  env-var placeholders; no platform-generated profile to drift from it.

**Auth: `run_as` is the whole setup.** Each job runs as a dedicated service principal —
CI as `dbt_ci_sp` (owner of the CI catalog, read-only on production), everything else as
`dbt_prod_sp` — and the task wrapper resolves a short-lived token from its ambient
runtime credentials. No OAuth client secret is provisioned, stored, or rotated anywhere —
and the GitHub side holds zero Databricks secrets either (the trigger runs on a
self-hosted runner inside a Databricks App —
[`databricks/apps/github-actions-runner-spike/`](../../apps/github-actions-runner-spike/) —
because the workspace's IP access lists block even the Jobs API from GitHub-hosted
runners; the runner app's SP has CAN_MANAGE_RUN on the CI + CD jobs and nothing else).

Because this is a public repo, PR code **never executes on the runner** — the job
downloads the repo tarball at the PR head SHA and runs it on serverless compute — and the
workflow refuses to schedule for fork PRs (job-level head-repo + actor guards); see the
workflow header for the full security model.

**Slim CI.** The production jobs capture dbt state (`manifest.json`) to the artifacts volume,
and CI downloads it to build **only changed models and their descendants**
(`dbt build -s state:modified+ --defer --state prod_state`), deferring unmodified parents to
the production relations. If the state download fails (first run, missing permissions), CI
falls back to a full build.

**Continuous deployment.** On merge to `main`,
[`.github/workflows/dbt-cd.yml`](../../../.github/workflows/dbt-cd.yml) fires **only when
this directory changed** and triggers the `dbt CD` job
([`resources/dbt_cd.job.yml`](resources/dbt_cd.job.yml)), which does both halves of a
deploy in one run: `databricks bundle deploy -t prod` at the merged SHA (the DAB
components — jobs, schema, volume, docs app — redeploy themselves, as the production SP),
then a slim production build (`dbt build -s state:modified+ --fail-fast`) and a state
refresh. No deployer identity or credential exists outside the job's `run_as`.

**The job surface is static** (THE_ONE_TRUE_WAY #15): `dbt CI`, `dbt CD`, `dbt Daily`,
and `dbt Hourly`. Scheduled jobs select by cadence tag (`tag:daily`, `tag:hourly`), so
moving a model between cadences — or adding the first `tag:hourly` model ever — is a
one-line `+tags` change in the dbt project; the job definitions never change. (`dbt
Hourly` ships paused until the first hourly model lands, so no-op runs don't burn
serverless minutes.)

**Hygiene.** Every CI run is one flow: `dbt build --fail-fast` followed — **only after a
green build** — by the [`ci_cleanup`](macros/operations/ci_cleanup.sql) run-operation with
`dry_run: False`, which drops this build's schema **and** sweeps stale CI schemas leaked
by earlier failed or cancelled runs. A failed build deliberately leaves its schema up for
debugging; the next green run reclaims it. Per the house rule (THE_ONE_TRUE_WAY #13),
`ci_cleanup`'s final argument is `dry_run` defaulting to `true`, printing exactly what a
live run would execute:

```bash
# see what cleanup WOULD do (default: dry run)
uv run dbt run-operation ci_cleanup \
  --args '{schema: dbt_rpw_dbt_databricks_reference_pr42_build3}' \
  --target ci --profiles-dir .

# actually do it (what CI runs after a green build)
uv run dbt run-operation ci_cleanup \
  --args '{schema: dbt_rpw_dbt_databricks_reference_pr42_build3, dry_run: False}' \
  --target ci --profiles-dir .
```

---

# Reference

- dbt `profiles.yml`: https://docs.getdbt.com/docs/core/connect-data-platform/profiles.yml
- Databricks setup for dbt: https://docs.getdbt.com/docs/core/connect-data-platform/databricks-setup
- Databricks billing system tables: https://docs.databricks.com/admin/system-tables/billing.html
