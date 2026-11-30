# MINI_GUIDE.md — RetailSync Definition of Done (DoD)

This document defines what "done" means for each stage of the RetailSync CDC pipeline.
Referenced by `tests/integration/test_cdc_kafka.py` and `tests/e2e/test_pipeline.py`.

## Definition of Done — Infrastructure Stage

Every PostgreSQL transaction must produce a Debezium CDC event that is:

1. **Readable in Kafka** — the event appears on the matching `retail.public.<table>` topic
2. **Correct op code** — `c` for INSERT, `u` for UPDATE, `d` for DELETE
3. **Complete envelope** — contains `before`, `after`, `op`, and `ts_ms` fields

## DoD Checklist Per Entity

| Entity | Topic | Natural Key | INSERT | UPDATE | DELETE |
|--------|-------|-------------|--------|--------|--------|
| customers | `retail.public.customers` | customer_id | Yes | Yes | Yes |
| products | `retail.public.products` | product_id | Yes | Yes | Yes |
| orders | `retail.public.orders` | order_id | Yes | Yes | Yes |
| order_items | `retail.public.order_items` | order_item_id | Yes | Yes | Yes |
| payments | `retail.public.payments` | payment_id | Yes | Yes | Yes |

## How to Verify Locally

### Prerequisites

```bash
# 1. Copy env
cp .env.example .env

# 2. Start the core stack
make up

# 3. Wait for services to be healthy (about 30-60 seconds)
docker compose ps

# 4. Register the Debezium connector
make connector

# 5. Start the simulator
make simulator
```

### Verify CDC Events Flow to Kafka

```bash
# Watch orders topic in real time
docker exec -it retailsync-kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 --topic retail.public.orders --from-beginning

# Watch all topics
docker exec -it retailsync-kafka kafka-topics.sh \
  --bootstrap-server localhost:29092 --list
```

### Run Integration Tests (Docker required)

```bash
make test           # Unit tests only
make integration    # Requires Docker stack running
```

Integration tests are not a separate make target yet — run them directly:

```bash
python -m pytest tests/integration -q
```

### Run E2E Tests (Docker required)

```bash
python -m pytest tests/e2e -q
```

## DoD — Silver Layer (Databricks)

After CDC events reach Databricks via Bronze streaming:

- [ ] Bronze tables populated: `retailsync.bronze.<entity>_cdc`
- [ ] Silver tables populated: `retailsync.silver.<entity>`
- [ ] Idempotent MERGE: re-processing the same event is a no-op
- [ ] DELETE ops remove the row from Silver
- [ ] Natural key is preserved across c/u/d operations

## DoD — Gold Layer (dbt)

- [ ] dbt models compile: `dbt build --select retailsync+`
- [ ] Star schema: fact_sales joins dim_customer, dim_product, dim_date
- [ ] Gold views exist: `daily_sales_bi`, `product_sales_bi`, `customer_360_bi`
- [ ] DLT quality expectations pass

## DoD — Observability

- [ ] Debezium connector is RUNNING with at least 1 RUNNING task
- [ ] All 5 CDC topics exist in Kafka
- [ ] Monitor passes: `python scripts/monitor.py`
- [ ] PostgreSQL row counts match Silver row counts (reconciliation)

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| No events in Kafka | Debezium connector not running | Check `http://localhost:8083/connectors/retailsync-postgres/status` |
| Connector FAILED | Invalid config or Postgres not ready | Check connector logs, restart with `make connector` |
| Topics missing | Auto-create disabled or connector not running | Verify connector is RUNNING, topics auto-create |
| Simulator errors | Postgres not healthy or credentials wrong | Check `docker compose logs postgres` |
