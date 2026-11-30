.DEFAULT_GOAL := help
.PHONY: help docs docs-check schema schema-check schema-test lint test

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

docs: ## Regenerate helm/olake/OLAKE_README.md from values.yaml
	@./scripts/helm-docs.sh

docs-check: docs ## Fail if helm/olake/OLAKE_README.md is out of date (run by CI)
	@git diff --exit-code helm/olake/OLAKE_README.md || \
		{ echo "helm/olake/OLAKE_README.md is out of date. Run 'make docs' and commit the result." >&2; exit 1; }

schema: ## Regenerate helm/olake/values.schema.json from values.yaml
	@./scripts/helm-schema.sh

schema-check: schema ## Fail if helm/olake/values.schema.json is out of date (run by CI)
	@git diff --exit-code helm/olake/values.schema.json || \
		{ echo "helm/olake/values.schema.json is out of date. Run 'make schema' and commit the result." >&2; exit 1; }

schema-test: ## Check that values.schema.json accepts and rejects the right values
	@./scripts/schema-test.sh

lint: ## Lint the chart with helm lint
	@helm lint helm/olake

test: ## Run chart unit tests (needs the helm-unittest plugin)
	@helm unittest helm/olake
