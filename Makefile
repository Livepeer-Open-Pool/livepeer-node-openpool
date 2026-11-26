# What CI runs, and what to run before pushing. `make help` lists the targets.
.PHONY: help check go-check node-check web-deps web-check build test fmt

help: ## List the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'

check: go-check node-check web-check ## Everything CI runs

go-check: ## Go: formatting, build, vet and tests
	@unformatted="$$(gofmt -l .)"; if [ -n "$$unformatted" ]; then echo "not formatted (run make fmt):"; echo "$$unformatted"; exit 1; fi
	go build ./...
	go vet ./...
	go test ./...

node-check: ## The edge beside a real livepeer/node, at the release NODE_VERSION names (downloads it once)
	OPENPOOL_TEST_NODE_BIN="$$(tools/fetch-node.sh)" go test -count=1 ./internal/edge

web-deps: ## Install the sites' dependencies as the lockfile has them
	pnpm -C web install --frozen-lockfile

web-check: ## Sites: lint, typecheck and unit tests (after make web-deps; the component tests need Chromium)
	pnpm -C web lint
	pnpm -C web typecheck
	pnpm -C web test

build: ## Build the four binaries into ./bin
	go build -o bin/openpool ./cmd/openpool
	CGO_ENABLED=0 go build -o bin/openpool-agent ./cmd/openpool-agent
	CGO_ENABLED=0 go build -o bin/openpool-edge ./cmd/openpool-edge
	CGO_ENABLED=0 go build -o bin/livepeer_runner_tunnel ./cmd/livepeer_runner_tunnel

test: ## Go tests only
	go test ./...

fmt: ## Format all Go code
	gofmt -w .
