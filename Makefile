.DEFAULT_GOAL := help

GO_PKGS := ./...
# Compose reads .env from the compose file's folder, so pass the repo-root one explicitly.
COMPOSE := docker compose -f deploy/docker-compose.yml $(if $(wildcard .env),--env-file .env)
BUF := docker run --rm --user "$$(id -u):$$(id -g)" -e BUF_CACHE_DIR=/tmp/buf \
	-v "$(CURDIR):/workspace" -w /workspace bufbuild/buf:1.73.0

# Exported so docker-compose.yml can read it as ${VEHICLES}.
VEHICLES ?= 1000
export VEHICLES

# promtool from the same Prometheus image the stack runs, so rules are checked by
# the version that will load them.
PROMTOOL := docker run --rm -v "$(CURDIR)/deploy/prometheus:/prometheus-config:ro" \
	-w /prometheus-config/rules --entrypoint promtool prom/prometheus:v3.5.0

.PHONY: help build test fmt check test-rules proto sim sim-local up down topics logs psql

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build all Go packages
	go build $(GO_PKGS)

test: ## Run unit tests
	go test $(GO_PKGS)

fmt: ## Format Go code
	gofmt -w .

check: ## Vet, test and check formatting (must pass before every commit)
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "gofmt needed:"; echo "$$unformatted"; exit 1; fi
	go vet $(GO_PKGS)
	go test $(GO_PKGS)

test-rules: ## Check and unit-test the Prometheus SLO and alert rules with promtool
	$(PROMTOOL) check rules slo.yml alerts.yml
	$(PROMTOOL) test rules slo_test.yml alerts_test.yml

proto: ## Lint .proto files and regenerate Go code into internal/pb
	$(BUF) lint
	$(BUF) generate

sim: ## Restart the simulator container with VEHICLES=n vehicles (default 1000)
	$(COMPOSE) up -d --no-deps --force-recreate simulator

sim-local: ## Run the simulator on the host instead of in Docker (VEHICLES=n); Ctrl-C to stop
	go run ./cmd/simulator -vehicles $(VEHICLES)

up: ## Build and start the whole stack: broker, database, server, simulator
	$(COMPOSE) up -d --wait redpanda postgres console alertmanager prometheus grafana jaeger otel-collector
	$(COMPOSE) run --rm redpanda-init
	$(COMPOSE) up -d --build --wait server simulator

down: ## Stop the stack and delete its data volumes
	$(COMPOSE) down -v --remove-orphans

topics: ## Create or show topics (idempotent)
	$(COMPOSE) run --rm redpanda-init

logs: ## Follow the server and simulator logs
	$(COMPOSE) logs -f --tail 20 server simulator

psql: ## Open a psql shell on the fleet database
	$(COMPOSE) exec postgres psql -U fleet -d fleet
