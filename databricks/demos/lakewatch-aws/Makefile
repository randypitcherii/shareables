.DEFAULT_GOAL := help
TARGET ?= dev
NATIVE ?= false
export BUNDLE_VAR_native := $(NATIVE)
.PHONY: help auth-check validate deploy run
help: ## Show commands (TARGET=dev, NATIVE=false)
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-15s %s\n",$$1,$$2}' $(MAKEFILE_LIST)
auth-check: ## Check the named profile and warehouse
	@test -n "$$DATABRICKS_CONFIG_PROFILE" && test -n "$$BUNDLE_VAR_warehouse_id"
	databricks current-user me -o json | jq -er .userName
	databricks warehouses get "$$BUNDLE_VAR_warehouse_id" -o json | jq -er .name
validate: auth-check ## Validate bundle settings
	databricks bundle validate -t $(TARGET)
deploy: validate ## Deploy the notebook and serverless job
	databricks bundle deploy -t $(TARGET)
run: deploy ## Deploy and run the walkthrough
	databricks bundle run -t $(TARGET) rpw_cloudtrail

.PHONY: test
test: ## Check native datasource and rule replay without credentials
	uv run --no-project python -m unittest discover -s tests
