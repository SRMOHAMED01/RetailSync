# RetailSync Observability — SLOs, SLIs, and Alerting

Defines Service Level Objectives (SLOs), Service Level Indicators (SLIs),
and alerting rules for the RetailSync CDC pipeline.

## Service Level Objectives

| SLO | Target | Measurement Window |
|-----|--------|-------------------|
| CDC event delivery | 99.9% of Postgres transactions produce a Kafka event within 30s | 24h |
| Pipeline uptime | Debezium connector RUNNING 99.5% of the time | 24h |
| Silver freshness | Silver lag < 15 min behind Postgres | 24h |
| dbt build success | dbt build succeeds 99% of scheduled runs | 24h |
| Reconciliation | Postgres row count == Silver row count 100% of the time | 1h |

## Service Level Indicators

### CDC Ingestion
- **SLI**: % of Postgres INSERT/UPDATE/DELETE that produce a matching Kafka event
- **Measurement**: Integration test `test_cdc_kafka.py` per entity per op code
- **Alert**: < 99.9% over 5-minute window

### Connector Health
- **SLI**: Debezium connector state == RUNNING with >= 1 running task
- **Measurement**: `scripts/monitor.py` `check_connector()`
- **Alert**: Connector not RUNNING for > 5 minutes

### Silver Freshness
- **SLI**: `max(ingested_at) - max(kafka_timestamp)` per Bronze table
- **Measurement**: Databricks SQL query against `retailsync.bronze.<entity>_cdc`
- **Alert**: Lag > 15 minutes

### Reconciliation
- **SLI**: `count(postgres.<table>) == count(silver.<table>)` for all 5 entities
- **Measurement**: Airflow `reconcile_postgres_silver` task
- **Alert**: Any mismatch triggers immediate alert

## Alerting Rules

| Alert | Condition | Severity | Notification |
|-------|-----------|----------|--------------|
| Debezium connector down | Connector state != RUNNING for 5 min | Critical | PagerDuty / Slack |
| CDC topic missing | Expected topic not in Kafka | Critical | PagerDuty / Slack |
| Silver lag > 15 min | `max(ingested_at)` older than 15 min | Warning | Slack |
| Row count mismatch | Postgres != Silver count | Critical | PagerDuty / Slack |
| dbt build failed | dbt build task result != SUCCESS | Critical | PagerDuty / Slack |
| Simulator error rate | > 5 errors/minute | Warning | Slack |

## Monitoring

### Local: scripts/monitor.py

```bash
python scripts/monitor.py
```

Checks: connector state, CDC topics, message counts, Postgres row counts,
checkpoint age (Databricks), Bronze/Silver reconciliation. Exit code non-zero
if any critical check fails.

### CI: .github/workflows/tests.yml

Runs lint, unit, integration, and e2e tests on every push/PR.

### Databricks: DLT Quality Pipeline

`databricks/quality/dlt_retailsync.py` enforces expectations on Bronze,
Silver, and Gold tables. Pipeline failures trigger Databricks alerts.

## SLO Review

Review SLOs quarterly. Adjust targets based on observed performance and
business requirements. Document changes in this file.
