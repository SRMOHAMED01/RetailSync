# AGENTS.md — RetailSync Project Context

This file provides context for AI agents and developers working on the RetailSync project. Read it before making changes.

## Project Overview

RetailSync is a portfolio-grade data engineering platform: **PostgreSQL → Debezium/Kafka Connect → Kafka → Databricks/PySpark → Delta Lake (Bronze/Silver/Gold) → dbt → Power BI**.

It streams retail events (customers, products, orders, order_items, payments) from an OLTP database through a Change-Data-Capture pipeline into an analytics warehouse, then exposes dashboards through Power BI.

## Architecture

```
Simulator (Python/psycopg)
     │ inserts/updates retail rows
     ▼
PostgreSQL 16 (wal_level=logical)
     │ WAL logical replication
     ▼
Debezium Postgres Connector (Kafka Connect 3.0, pgoutput)
     │ CDC events
     ▼
Apache Kafka 3.7 (KRaft) — topics: retail.public.{customers,products,orders,order_items,payments}
     │
     ├─▶ Databricks Structured Streaming ─▶ Bronze (append-only Delta)
     │                                       │
     │                                       ▼
     │                                   Silver (idempotent MERGE by natural key)
     │                                       │
     │                                       ▼
     │                                   Gold (dbt star schema marts)
     │
     └─▶ Airflow hourly batch DAG (Kafka JSONL → UC Volume → Databricks job → dbt → reconcile)
```

## Directory Layout

```
RetailSync/
├── docker-compose.yml              # Local stack: postgres, kafka, connect, simulator, airflow
├── .env.example                    # Environment variable template
├── README.md                       # Project overview and quick start
├── AGENTS.md                       # This file
├── Makefile                        # Dev workflow entry points
├── .pre-commit-config.yaml         # Pre-commit hooks
├── .gitignore                      # Git ignore rules
├── requirements-test.txt           # Python test dependencies
├── simulator/                      # Data generator (writes to Postgres)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── src/main.py
├── postgres/schema/001_schema.sql  # OLTP schema + seed data
├── debezium/connectors/postgres-retail.json  # Debezium connector config
├── scripts/register_connector.sh   # Idempotent connector registration
├── scripts/monitor.py              # Observability probe
├── airflow/                        # Hourly batch orchestration DAG
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config/profiles.yml         # dbt profile for Airflow
│   └── dags/retailsync_cdc_batch.py
├── databricks/                     # Databricks/PySpark pipeline
│   ├── bronze/*_stream.py          # Bronze streaming (raw CDC + Kafka metadata)
│   ├── common/cdc_bronze.py        # Shared Bronze helper
│   ├── common/cdc_silver.py        # Shared Silver MERGE helper
│   ├── cdc_entities.json           # Entity schema registry (keys, columns, types)
│   ├── silver/*_merge.py           # Silver MERGE notebooks (all 5 entities)
│   ├── gold/gold_views.sql         # Gold analytics views
│   ├── jobs/bronze_silver_batch.py # Airflow→Databricks batch job
│   └── quality/dlt_retailsync.py   # DLT data quality expectations
├── dbt/                            # dbt star schema models
│   ├── dbt_project.yml
│   ├── profiles.yml.template
│   └── models/{staging,intermediate,marts}/
├── terraform/                      # IaC for Databricks/Unity Catalog/Kafka
│   ├── main.tf, variables.tf, terraform.tfvars.example
│   ├── kafka.tf, databricks.tf
├── powerbi/report.json             # Power BI dashboard config
├── docs/runbooks/                  # PRODUCTION.md, AIRFLOW.md
└── tests/
    ├── unit/                       # 41 tests: CDC merge, dbt graph, airflow contract
    ├── integration/                # Postgres → Debezium → Kafka (Docker required)
    └── e2e/                        # Definition of Done (Docker required)
```

## Data Domains (5 Entities)

| Entity | Natural Key | Description |
|--------|------------|-------------|
| customers | customer_id | Customer profile (SCD Type 1) |
| products | product_id | Catalog + stock level |
| orders | order_id | Order lifecycle (CREATED → PAID → SHIPPED → DELIVERED → CANCELLED) |
| order_items | order_item_id | Line items linking orders to products |
| payments | payment_id | Payments against orders |

## Layers

### Bronze (`databricks/bronze/`, `databricks/common/cdc_bronze.py`)
- Immutable, replayable, append-only Delta
- Keeps raw Debezium payload + topic, partition, offset, timestamp
- One table per entity: `retailsync.bronze.<entity>_cdc`

### Silver (`databricks/silver/`, `databricks/common/cdc_silver.py`)
- Reliable current state
- Idempotent MERGE on natural key
- Handles INSERT (`c`), UPDATE (`u`), DELETE (`d`)
- One table per entity: `retailsync.silver.<entity>`

### Gold (`databricks/gold/gold_views.sql`, `dbt/models/marts/`)
- Star schema marts consumed by Power BI
- Views: `daily_sales_bi`, `product_sales_bi`, `customer_360_bi`
- dbt models: `fact_sales`, `fact_orders`, `daily_sales`, `dim_customer`, `dim_product`, `dim_date`

### Quality (`databricks/quality/dlt_retailsync.py`)
- DLT expectations on Bronze, Silver, Gold
- Valid envelope, business rules, non-empty marts

## Debezium Envelope

```json
{
  "before": {...}?,
  "after": {...}?,
  "op": "c" | "u" | "d",
  "ts_ms": <int>
}
```

## Commands

| Task | Command |
|------|---------|
| Lint | `make lint` or `ruff check simulator databricks dbt tests airflow scripts` |
| Unit tests | `make test` or `python -m pytest tests/unit -q` |
| Start stack | `make up` or `docker compose up -d postgres kafka connect` |
| Register connector | `bash scripts/register_connector.sh` |
| Start simulator | `docker compose --profile simulator up -d simulator` |
| Stop stack | `make down` or `docker compose down` |

## CI

`.github/workflows/tests.yml` runs:
1. `lint` — ruff check
2. `unit-tests` — pytest tests/unit
3. `integration-tests` — Docker stack + pytest tests/integration
4. `e2e-tests` — Docker stack + pytest tests/e2e

## Conventions

- **No comments in Python code** unless asked (project convention)
- **Type hints** encouraged on new functions
- **Ruff** is the linter/formatter — `ruff check` must pass
- **Pytest** is the test runner — `python -m pytest tests/unit -q` must pass
- **dbt models** use `ref()` for model dependencies, `source()` for Silver tables
- **Silver MERGE** keys on natural key; idempotent re-processing is a no-op
- **Never commit `.env`** — it's in `.gitignore`; use `.env.example` as template

## Connector Registration

The Debezium connector must be registered before CDC events flow:
```bash
bash scripts/register_connector.sh
```
The script is idempotent — it deletes and re-creates the connector if it already exists.

## Simulator Event Types

The simulator generates:
- **INSERT**: new orders, order_items, payments, customers, products
- **UPDATE**: order status changes (CREATED→PAID→CANCELLED), product restock, customer city change
- **DELETE**: cancelled orders (cascades to order_items, payments)

CDC envelope ops: `c` (create/insert), `u` (update), `d` (delete)
