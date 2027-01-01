.DEFAULT_GOAL := help
CAPTURE ?=
.PHONY: help verify
help: ## Show offline commands and settings
	@grep -E '^[a-z-]+: ##' Makefile
	@echo 'CAPTURE = $(CAPTURE) (default empty; path to private run exports)'
verify: ## Compare private exports with the sanitized snapshot (no live writes)
	@test -n "$(CAPTURE)"
	@uv run --offline python scripts/evidence.py "$(CAPTURE)" > .verified && diff -u results/matrix_results.json .verified && rm .verified
