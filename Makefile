.DEFAULT_GOAL := help
COMPOSE := docker compose

help:  ## Show available commands
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'

env:  ## Create .env with fresh random secrets
	./scripts/generate_env.sh

up:  ## Build images and start the whole platform
	$(COMPOSE) up -d --build
	@. ./.env; echo "Airflow  http://localhost:$$AIRFLOW_PORT   Spark  http://localhost:$$SPARK_UI_PORT"; \
	 echo "MinIO    http://localhost:$$MINIO_CONSOLE_PORT   API    http://localhost:$$API_PORT/docs"

demo:  ## Run the pipeline end-to-end for 2024 Q1 (3 monthly runs + 1 quarterly run)
	./scripts/run_demo.sh 2024 1

verify:  ## Show lineage, quality, feature and API evidence after a demo run
	./scripts/verify.sh

scale:  ## Scale Spark workers, e.g. make scale WORKERS=3
	$(COMPOSE) up -d --no-recreate --scale spark-worker=$(WORKERS)

ps:  ## Show service status
	$(COMPOSE) ps

logs:  ## Follow logs of all services
	$(COMPOSE) logs -f --tail=100

test:  ## Run unit tests
	python3 -m pytest -q tests

down:  ## Stop the platform (keeps data)
	$(COMPOSE) down

clean:  ## Stop and DELETE all data volumes
	$(COMPOSE) down -v

.PHONY: help env up demo verify scale ps logs test down clean
