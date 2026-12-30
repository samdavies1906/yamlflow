# Everything Spark runs inside docker; uv manages Python inside and outside the image.
COMPOSE ?= docker compose
RUN      = $(COMPOSE) run --rm app
CONFIG  ?= examples/orders_pipeline.yaml

.PHONY: build up down seed run run-local run-pokemon spark-history validate shell designer docs test test-fast test-unit test-integration lint fmt clean

build:            ## build the Spark runtime image
	$(COMPOSE) build app

up:               ## start the mock services (S3/Glue, Postgres, API, SMTP) and the designer
	$(COMPOSE) up -d moto postgres api smtp designer
	@echo "designer: http://localhost:8000   S3/Glue: http://localhost:5000   API: http://localhost:8080   Postgres: localhost:5432   mail: http://localhost:8025 (SMTP localhost:1025)"

down:             ## stop everything and drop mock state
	$(COMPOSE) down -v

seed: up          ## create buckets + upload sample data and example workflows
	$(RUN) uv run python local/mocks/seed.py

run: seed         ## run a workflow: make run CONFIG=examples/x.yaml (or an s3:// URI)
	$(RUN) uv run yamlflow run $(CONFIG) --show 20 $(ARGS)

validate:         ## validate a workflow without starting Spark
	$(RUN) uv run yamlflow validate $(CONFIG)

designer:         ## workflow designer web UI on http://localhost:8000
	$(COMPOSE) up designer

run-local:         ## generate a CSV and run examples/local_pipeline.yaml (no mocks needed)
	$(COMPOSE) run --rm --no-deps --service-ports app python examples/run_local.py

run-pokemon:       ## PokeAPI -> local CSVs with examples/pokemon_pipeline.yaml (needs internet)
	$(COMPOSE) run --rm --no-deps --service-ports app python examples/run_pokemon.py

spark-history:     ## Spark UI of finished local runs on http://localhost:18080 (Ctrl+C to stop)
	$(COMPOSE) --profile tools up spark-history

docs:              ## write the docs site to site/ (also served live at http://localhost:8000/docs/)
	uv run yamlflow docs --out site

shell: up         ## interactive shell in the Spark container
	$(RUN) bash

test: up          ## unit + integration side by side: separate containers, so separate JVMs
	$(MAKE) -j2 --output-sync=target test-unit test-integration

test-fast:        ## every test that needs no Spark, on the host in seconds (no Docker)
	uv run --extra designer pytest -q

test-unit:        ## unit tests (local Spark, no external services)
	$(COMPOSE) run --rm --no-deps app uv run --extra designer pytest tests/unit

test-integration: up  ## end-to-end tests against the mocks
	$(RUN) uv run pytest tests/integration

lint:             ## lint + format check (runs on the host, no Spark needed)
	uv run ruff check . && uv run ruff format --check .

fmt:
	uv run ruff check --fix . && uv run ruff format .

clean:
	rm -rf .pytest_cache .ruff_cache dist spark-warehouse metastore_db derby.log
