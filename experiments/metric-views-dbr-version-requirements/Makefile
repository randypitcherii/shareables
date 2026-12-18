.DEFAULT_GOAL := help

# Config via env vars — sane defaults, overridable, echoed in help.
export DATABRICKS_CONFIG_PROFILE ?= DEFAULT
export EXPERIMENT_CATALOG ?= my_catalog
export EXPERIMENT_SCHEMA ?= metric_views_dbr_version_requirements
export EXPERIMENT_WAREHOUSE_CURRENT_ID ?=
export EXPERIMENT_WAREHOUSE_PREVIEW_ID ?=
export EXPERIMENT_NODE_TYPE ?= m5d.xlarge
export EXPERIMENT_DBR_16 ?= 16.4.x-scala2.13
export EXPERIMENT_DBR_18 ?= 18.x-scala2.13
export EXPERIMENT_DBR_19 ?= 19.x-scala2.13

-include .env
export

PY := uv run python

.PHONY: help auth-check verify setup probes matrix row-1 row-2 row-3 row-4 row-5 row-6 teardown test test-infrastructure lint

help: ## List available targets
	@echo "Targets:"
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-22s %s\n", $$1, $$2}'
	@echo ""
	@echo "Environment variables:"
	@echo "  DATABRICKS_CONFIG_PROFILE        CLI profile (default: DEFAULT)"
	@echo "  EXPERIMENT_CATALOG               Unity Catalog name (default: my_catalog)"
	@echo "  EXPERIMENT_SCHEMA                UC schema (default: metric_views_dbr_version_requirements)"
	@echo "  EXPERIMENT_WAREHOUSE_CURRENT_ID  Serverless SQL warehouse ID, Current channel (default: auto)"
	@echo "  EXPERIMENT_WAREHOUSE_PREVIEW_ID  Serverless SQL warehouse ID, Preview channel (default: auto)"
	@echo "  EXPERIMENT_NODE_TYPE             Classic single-node instance type (default: m5d.xlarge)"
	@echo "  EXPERIMENT_DBR_16                Classic DBR 16.4 LTS key (default: 16.4.x-scala2.13)"
	@echo "  EXPERIMENT_DBR_18                Classic DBR 18 LTS key (default: 18.x-scala2.13)"
	@echo "  EXPERIMENT_DBR_19                Classic DBR 19 key (default: 19.x-scala2.13)"

auth-check: ## Verify Databricks authentication before anything live
	databricks auth describe --profile $(DATABRICKS_CONFIG_PROFILE)

verify: auth-check ## Prove auth, identity, DBR availability, and SQL warehouse connectivity
	$(PY) scripts/verify.py

setup: verify ## Create the UC schema and staging volume for live probe outputs
	$(PY) scripts/setup.py

probes: setup ## Run the multi-compute live Databricks Job + SQL Warehouse probes
	$(PY) scripts/run_live_probes.py

matrix: row-1 row-2 row-3 row-4 row-5 row-6 ## Score every matrix row from captured evidence and write results/matrix_results.json

row-1: ## Row 01: DBR 19+ metric views over DBR 16.4 LTS underlying Delta tables
	$(PY) scripts/01_underlying_tables_dbr16.py

row-2: ## Row 02: Metric view DDL (CREATE / ALTER RELATIONSHIP) by compute
	$(PY) scripts/02_mv_ddl_by_compute.py

row-3: ## Row 03: Metric view reads (SELECT + MEASURE + DESCRIBE) by compute
	$(PY) scripts/03_mv_reads_by_compute.py

row-4: ## Row 04: Query-time joins across metric views by compute
	$(PY) scripts/04_query_time_joins_by_compute.py

row-5: ## Row 05: Ongoing DBR 16.4 LTS pipeline writes under DBR 19+ metric views
	$(PY) scripts/05_ongoing_dbr16_pipeline_writes.py

row-6: ## Row 06: Downstream CTAS / Delta materialization bridge for mixed-version pipelines
	$(PY) scripts/06_downstream_materialization_bridge.py

teardown: auth-check ## Drop the experiment schema and workspace scripts
	$(PY) scripts/cleanup.py

test: ## Run no-infra unit tests (no credentials required)
	uv run pytest -m "not infrastructure"

test-infrastructure: auth-check ## Run live infrastructure verification tests
	uv run pytest -m infrastructure

lint: ## Run ruff lint check
	uv run ruff check scripts tests
