DATABASE_URL ?= postgresql://postgres:postgres@127.0.0.1:5432/postgres
PYTHON := .venv/bin/python

.PHONY: help db-up db-down migrate build run lint unit smoke consumer metrics replay resilience access features engine tracing tls kafka rabbitmq aws alerts audit clients handlers test example collector

help: ## List available commands
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "%-10s %s\n", $$1, $$2}'

db-up: ## Start local PostgreSQL 16 and wait until ready
	docker compose up -d --wait

db-down: ## Stop PostgreSQL, keep its data
	docker compose down

migrate: ## Create the relaybox schema in DATABASE_URL (run once)
	@psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -q $(patsubst %,-f %,$(sort $(wildcard sql/0*.sql)))

build: ## Build worker (debug)
	cargo build --locked

run: build ## Run the worker, needs a handler on HANDLER_PORT (default 8080)
	@DATABASE_URL="$(DATABASE_URL)" target/debug/relaybox

collector: build ## Run the backlog collector on METRICS_ADDR (default 127.0.0.1:9091)
	@DATABASE_URL="$(DATABASE_URL)" METRICS_ADDR="$${METRICS_ADDR:-127.0.0.1:9091}" \
		target/debug/relaybox collector

lint: ## Check formatting and clippy
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings

unit: ## Run Rust unit tests
	cargo test --locked

smoke: build .venv/.installed ## Smoke test the worker against real PostgreSQL
	$(PYTHON) tests/smoke.py

consumer: build .venv/.installed ## Test the example consumer against redelivery
	$(PYTHON) tests/consumer.py

metrics: build .venv/.installed ## Test metrics and log contents
	$(PYTHON) tests/metrics.py

replay: build .venv/.installed ## Test replay permissions, audit and concurrency
	$(PYTHON) tests/replay.py

resilience: build .venv/.installed ## Test outages, blocked keys, shutdown and a hung database
	$(PYTHON) tests/resilience.py

access: build .venv/.installed ## Test database roles, payload limits, purge and bulk replay
	$(PYTHON) tests/access.py

features: build .venv/.installed ## Test destinations, policies, delays, headers and dead letters
	$(PYTHON) tests/features.py

engine: build .venv/.installed ## Test concurrent deliveries
	$(PYTHON) tests/engine.py

tracing: build .venv/.installed ## Test spans against a fake OpenTelemetry collector (needs openssl)
	$(PYTHON) tests/tracing.py

tls: build .venv/.installed ## Test verified TLS to PostgreSQL (needs Docker and openssl)
	$(PYTHON) tests/tls.py

rabbitmq: build .venv/.installed ## Test the RabbitMQ destination (needs Docker and openssl)
	$(PYTHON) tests/rabbitmq.py

aws: build .venv/.installed ## Test the SNS and SQS destinations (needs openssl)
	$(PYTHON) tests/aws.py

kafka: build .venv/.installed ## Test delivery to a real Kafka broker (needs Docker and openssl)
	$(PYTHON) tests/kafka_sink.py

audit: ## Check locked dependencies for known vulnerabilities (needs Docker and network)
	docker run --rm -v "$(CURDIR):/src:ro" ghcr.io/google/osv-scanner:v2.8.1 scan source \
		--lockfile /src/Cargo.lock --lockfile /src/tests/clients/go/go.mod \
		--lockfile /src/tests/clients/node/package-lock.json \
		--lockfile /src/tests/handler_apps/go/go.mod \
		--lockfile /src/tests/handler_apps/node/package-lock.json

alerts: ## Test the Prometheus alert rules (needs Docker)
	docker run --rm -v "$(CURDIR)/monitoring:/monitoring:ro" --entrypoint promtool \
		prom/prometheus:v3.17.0 test rules /monitoring/alerts_test.yml

clients: .venv/.installed ## Test the same scenario through all four adapters
	$(PYTHON) tests/clients/run.py

test: unit smoke consumer metrics replay resilience access features engine tracing tls kafka rabbitmq aws alerts clients handlers ## Run all tests

handlers: build .venv/.installed ## Test the handler libraries and the Spring Boot starter
	$(PYTHON) tests/handlers.py

example: .venv/.installed ## Run the example consumer on HANDLER_PORT (default 8080)
	@psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -q -f handlers/inbox.sql -f examples/consumer/schema.sql
	@DATABASE_URL="$(DATABASE_URL)" $(PYTHON) examples/consumer/app.py

.venv/.installed: tests/requirements.txt adapters/python/pyproject.toml handlers/python/pyproject.toml
	python3 -m venv .venv
	.venv/bin/pip install -q -r tests/requirements.txt
	@touch $@
