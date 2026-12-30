DATABASE_URL ?= postgresql://postgres:postgres@127.0.0.1:5432/postgres
PYTHON := .venv/bin/python

.PHONY: help db-up db-down migrate build run lint unit smoke clients test

help: ## Liệt kê các lệnh
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "%-10s %s\n", $$1, $$2}'

db-up: ## Chạy PostgreSQL 16 cục bộ và chờ sẵn sàng
	docker compose up -d --wait

db-down: ## Dừng PostgreSQL, giữ lại dữ liệu
	docker compose down

migrate: ## Tạo schema relaybox trong DATABASE_URL (chỉ chạy một lần)
	@psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -q -f sql/001.sql

build: ## Build worker (debug)
	cargo build --locked

run: build ## Chạy worker, cần handler tại HANDLER_PORT (mặc định 8080)
	@DATABASE_URL="$(DATABASE_URL)" target/debug/relaybox

lint: ## Kiểm tra format và clippy
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings

unit: ## Unit test Rust
	cargo test --locked

smoke: build .venv/.installed ## Smoke test worker với PostgreSQL thật
	$(PYTHON) tests/smoke.py

clients: .venv/.installed ## Test commit/rollback của bốn adapter
	$(PYTHON) tests/clients/run.py

test: unit smoke clients ## Chạy mọi test

.venv/.installed: tests/requirements.txt adapters/python/pyproject.toml
	python3 -m venv .venv
	.venv/bin/pip install -q -r tests/requirements.txt
	@touch $@
