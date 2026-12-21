.DEFAULT_GOAL := help
WORKERS ?= 4
export WORKERS
export PYTHONPATH := $(CURDIR)/scripts:$(CURDIR)/scripts/migration
export UV_NO_SYNC := 1
RUN = uv run python
help: ## Show commands and defaults
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-22s %s\n",$$1,$$2}' Makefile
	@echo 'WORKERS=4; connection settings (.env, no defaults):'; grep '^[A-Z]' .env.example
setup: ## Install locked dependencies
	uv sync --frozen
auth-check: ## Check CLI OAuth sessions
	$(RUN) scripts/verify.py --auth
verify: auth-check ## Query and verify both principals
	$(RUN) scripts/verify.py
inventory: verify ## Generate and inventory 12k models
	$(RUN) scripts/migration/01_inventory.py
build: verify ## Benchmark real builds and retries in a temporary schema
	$(RUN) scripts/migration/02_build.py
agents: verify ## Classify and convert residual cases (billable inference)
	$(RUN) scripts/migration/03_agents.py
test: ## Offline tests
	uv run pytest -m 'not infrastructure'
test-infrastructure: verify ## Live tests
	uv run pytest -m infrastructure
.PHONY: help setup auth-check verify inventory build agents test test-infrastructure
.PHONY: apply
apply: verify ## Apply verified patterns after inventory and agents; reparse graph
	$(RUN) scripts/migration/04_apply.py
.PHONY: routing
routing: verify ## Measure token use for 12 model assessments (billable inference)
	$(RUN) scripts/migration/05_routing.py
.PHONY: lint
lint: ## Check Python source and formatting
	uv run ruff check scripts tests
	uv run ruff format --check scripts tests
.PHONY: charts check
charts: ## Refresh SVG charts and accessible tables from saved results
	$(RUN) scripts/charts.py
check: lint test ## Run offline quality checks
