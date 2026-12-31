.DEFAULT_GOAL := help
.PHONY: help docs docs-check deps lint test dist docker

# Comma-separated, same format as buildx --platform. Defaults to DOCKER_DEFAULT_PLATFORM, which
# docker builds also follow, then to this machine's arch; the release workflow sets
# linux/amd64,linux/arm64.
PLATFORM ?= $(or $(DOCKER_DEFAULT_PLATFORM),linux/$(shell go env GOARCH))
IMAGE    ?= olakego/k8s-worker
TAG      ?= local
PUSH     ?=

comma := ,

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

docs: ## Regenerate the values references from values.yaml
	@./scripts/helm-docs.sh

docs-check: docs ## Fail if a values reference is out of date (run by CI)
	@git diff --exit-code helm/olake/OLAKE_README.md helm/fusion/README.md helm/common/*/README.md || \
		{ echo "A values reference is out of date. Run 'make docs' and commit the result." >&2; exit 1; }

# helm needs the charts of helm/common in the charts/ directory of fusion and olake, and fusion in that of olake.
deps: ## Copy the charts that fusion and olake depend on into their charts/ directories
	@helm dependency update --skip-refresh helm/fusion >/dev/null
	@helm dependency update --skip-refresh helm/olake >/dev/null

lint: deps ## Lint the charts with helm lint
	@helm lint helm/common/* helm/fusion helm/olake

test: deps ## Run chart unit tests (needs the helm-unittest plugin)
	@helm unittest helm/fusion helm/olake

# One worker binary per PLATFORM in worker/dist/<os>/<arch>/. The worker Dockerfile only
# copies these, so the image build never compiles Go (and never runs under QEMU).
# worker/dist is wiped first, so a binary from an older build never ends up in the image.
dist: ## Cross-compile the worker to worker/dist/<os>/<arch>/olake-worker for PLATFORM
	@[ -n "$(strip $(subst $(comma), ,$(PLATFORM)))" ] || { echo "dist: PLATFORM is empty" >&2; exit 1; }
	@for p in $(subst $(comma), ,$(PLATFORM)); do \
		case "$$p" in */*/*) echo "dist: $$p: platform variants are not supported" >&2; exit 1;; esac; \
	done
	@rm -rf worker/dist
	@for p in $(subst $(comma), ,$(PLATFORM)); do \
		echo "go build $$p"; \
		(cd worker && CGO_ENABLED=0 GOOS=$${p%/*} GOARCH=$${p#*/} \
			go build -trimpath -ldflags="-s -w" -o dist/$$p/olake-worker .) || exit 1; \
	done

# --load: a docker-container builder otherwise leaves the image only in its build cache.
docker: dist ## Build the worker image for PLATFORM (PUSH=--push to push it)
	docker buildx build --platform $(PLATFORM) -t $(IMAGE):$(TAG) $(or $(PUSH),--load) worker
