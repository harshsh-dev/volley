# Common tasks. `make` lists them. Each runs the same commands as CI or CONTRIBUTING.md.

VERSION := $(shell sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
LIGHTKEEL ?= lightkeel
IMAGE ?= $(LIGHTKEEL)/lightkeel
COMPOSE := docker compose -f docker/compose.yml
TEST_PG := lightkeel-test-pg
TEST_DB_URL := postgres://postgres:lightkeel@127.0.0.1:55432/postgres
ORCH_URL ?= http://127.0.0.1:8080

.DEFAULT_GOAL := help
.PHONY: help build fmt lint test test-db db-stop versions check up down logs image image-dev \
        bench sdk-python sdk-go sdk-java dashboards logo clean

help: ## List the targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-z-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build every crate in release mode
	cargo build --release --locked --workspace

fmt: ## Format the Rust code
	cargo fmt --all

lint: ## Check formatting and run clippy, as CI does
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --locked -- -D warnings

test: ## Run the Rust tests (PostgreSQL tests are skipped without DATABASE_URL)
	cargo test --workspace --locked

test-db: ## Run the Rust tests against a throwaway PostgreSQL 17 on port 55432
	@docker inspect $(TEST_PG) >/dev/null 2>&1 || \
	  docker run -d --name $(TEST_PG) -e POSTGRES_PASSWORD=lightkeel -p 127.0.0.1:55432:5432 postgres:17 >/dev/null
	@until docker exec $(TEST_PG) pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done
	DATABASE_URL=$(TEST_DB_URL) cargo test --workspace --locked

db-stop: ## Remove the PostgreSQL that test-db started
	docker rm -f $(TEST_PG)

versions: ## Check that the Rust, Python and Java packages carry one version
	scripts/check_versions.sh

check: lint test versions ## Everything to run before pushing

up: ## Start the local stack: server, PostgreSQL, demo load, Grafana, Jaeger, Prometheus
	$(COMPOSE) up --build -d
	@echo "Grafana http://localhost:3000, API http://localhost:8080, Jaeger http://localhost:16686"

down: ## Stop the local stack and remove its data
	$(COMPOSE) down -v

logs: ## Follow the server's logs in the local stack
	$(COMPOSE) logs -f orchestrator

image: ## Build the server image (<LIGHTKEEL>/lightkeel:<version>; LIGHTKEEL=account)
	docker build -f docker/Dockerfile -t $(IMAGE):$(VERSION) .

image-dev: ## Build lightkeel:dev with the demo clients, for the compose stacks and benchmarks
	docker build -f docker/Dockerfile --target demo -t lightkeel:dev .

bench: ## Load-test a running server at ORCH_URL (see docs/benchmarks.md for options)
	cargo build --release --locked -p lightkeel-bench
	ORCH_URL=$(ORCH_URL) ./target/release/lightkeel-bench

sdk-python: ## Python SDK tests against a running server at ORCH_URL
	cd sdks/python && ORCH_URL=$(ORCH_URL) PYTHONPATH=. python3 tests/test_sdk.py

sdk-go: ## Go SDK vet and tests against a running server at ORCH_URL
	cd sdks/go && go vet ./... && ORCH_URL=$(ORCH_URL) go test -race ./...

sdk-java: ## Java SDK tests against a running server at ORCH_URL
	cd sdks/java && ORCH_URL=$(ORCH_URL) ./gradlew --no-daemon -q test

dashboards: ## Regenerate the Grafana dashboards from scripts/
	python3 scripts/gen_dashboard.py
	python3 scripts/gen_e2e_dashboard.py
	python3 scripts/gen_workflow_dashboards.py

logo: ## Regenerate the logo in docs/img/ from scripts/gen_logo.py
	python3 scripts/gen_logo.py

clean: ## Remove build output
	cargo clean
