# RetailSync Makefile — dev workflow entry points
#
# Requires: make, docker, docker compose, python 3.12+
#
# Usage: make <target>
#
#   make help        Show this help
#   make lint        Run ruff lint check
#   make test        Run unit tests
#   make up          Start the core Docker stack (postgres, kafka, connect)
#   make down        Stop the Docker stack
#   make simulator   Start the data simulator
#   make connector   Register the Debezium connector
#   make stack       Start stack + register connector + start simulator
#   make clean       Stop stack and remove volumes

.PHONY: help lint test up down simulator connector stack clean

help:
	@echo "RetailSync — dev workflow entry points"
	@echo ""
	@echo "  make help        Show this help"
	@echo "  make lint        Run ruff lint check"
	@echo "  make test        Run unit tests"
	@echo "  make up          Start the core Docker stack (postgres, kafka, connect)"
	@echo "  make down        Stop the Docker stack"
	@echo "  make simulator   Start the data simulator"
	@echo "  make connector   Register the Debezium connector"
	@echo "  make stack       Start stack + register connector + start simulator"
	@echo "  make clean       Stop stack and remove volumes"

lint:
	ruff check simulator databricks dbt tests airflow scripts

test:
	python -m pytest tests/unit -q

up:
	docker compose up -d postgres kafka connect

down:
	docker compose down

simulator:
	docker compose --profile simulator up -d simulator

connector:
	bash scripts/register_connector.sh

stack: up connector simulator

clean:
	docker compose down -v
