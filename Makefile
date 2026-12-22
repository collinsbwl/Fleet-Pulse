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

.PHONY: help build test fmt check test-rules proto sim sim-local sim-robotaxi fleet-report up down topics logs psql \
	drill-dry drill-consumer drill-postgres drill-redpanda drill-latency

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

SEED ?= 38
TICKS ?= 3600
sim-robotaxi: ## Replay NYC demand locally at 1 Hz (VEHICLES, SEED, TICKS, FAULT=gps|battery)
	@test -s tmp/nyc/requests.csv || { echo "Generate tmp/nyc/requests.csv with T38 first"; exit 1; }
	$(COMPOSE) stop simulator
	go run ./cmd/simulator -robotaxi tmp/nyc/requests.csv -vehicles $(VEHICLES) -seed $(SEED) -ticks $(TICKS) $(if $(FAULT),-fault $(FAULT))

fleet-report: export RUN_ID := $(RUN_ID)
fleet-report: ## Summarize one NYC replay (RUN_ID=nyc-...)
	@set -eu; \
	printf '%s\n' "$$RUN_ID" | grep -Eq '^nyc-[0-9]+$$' || { echo "Usage: make fleet-report RUN_ID=nyc-<digits>" >&2; exit 1; }; \
	test -f "tmp/$$RUN_ID.json" || { echo "Missing tmp/$$RUN_ID.json" >&2; exit 1; }; \
	rows=$$(mktemp); trap 'rm -f "$$rows"' EXIT; \
	$(COMPOSE) exec -T postgres psql -Xq -U fleet -d fleet -v ON_ERROR_STOP=1 \
		-v run_id="$$RUN_ID" < scripts/fleet.sql > "$$rows"; \
	python3 scripts/fleet_report.py "tmp/$$RUN_ID.json" < "$$rows"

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
	$(COMPOSE) exec $(if $(shell test -t 0 && echo tty),,-T) postgres psql -U fleet -d fleet -v ON_ERROR_STOP=1

# Failure drills (T28). Each runs scripts/drill.sh, which records detection and
# recovery times in docs/drills/<name>-<date>.json. Run them on a stack that has
# been up for an hour (no `make down` in between). HOLD=n overrides how many
# seconds the fault lasts.
DRILL := scripts/drill.sh

drill-dry: ## Drill harness dry run: stop the simulator for HOLD s (default 30); no real fault
	$(DRILL) dry-run --hold $(or $(HOLD),30) \
		--inject '$(COMPOSE) stop simulator' --restore '$(COMPOSE) start simulator'

drill-consumer: ## Drill: kill the server hard (no clean group leave), start it after HOLD s (default 10)
	$(DRILL) consumer --hold $(or $(HOLD),10) \
		--inject '$(COMPOSE) kill server' --restore '$(COMPOSE) start server'

drill-postgres: ## Drill: pause Postgres for HOLD s (default 120)
	$(DRILL) postgres --hold $(or $(HOLD),120) \
		--inject '$(COMPOSE) pause postgres' --restore '$(COMPOSE) unpause postgres'

drill-redpanda: ## Drill: stop Redpanda for HOLD s (default 120)
	$(DRILL) redpanda --hold $(or $(HOLD),120) \
		--inject '$(COMPOSE) stop redpanda' --restore '$(COMPOSE) start redpanda'

drill-latency: ## Drill: recreate the server with INJECT_DELAY_MS=3000 for HOLD s (default 300)
	$(DRILL) latency --hold $(or $(HOLD),300) \
		--inject 'INJECT_DELAY_MS=3000 $(COMPOSE) up -d --no-deps --force-recreate server' \
		--restore '$(COMPOSE) up -d --no-deps --force-recreate server'
