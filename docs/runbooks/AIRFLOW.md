# Airflow CDC Batch Runbook

The optional local Airflow DAG is `retailsync_cdc_batch` and runs hourly. It coordinates:

1. Verify the Debezium connector and at least one running task.
2. Read Kafka records from the committed offsets of `retailsync-airflow-batch` and write one JSONL file per entity.
3. Upload those files to a Unity Catalog Volume. Kafka offsets are committed only after the upload succeeds, so an upload retry re-exports the same range and overwrites the same run files.
4. Trigger and wait for a Databricks Workflow job that runs `databricks/jobs/bronze_silver_batch.py`.
5. Run `dbt build` using the Databricks SQL Warehouse.
6. Compare PostgreSQL and Silver row counts for all five entities; fail the DAG on a mismatch.

## One-time setup

1. Copy `.env.example` to `.env`. Set `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_HTTP_PATH`, and `DATABRICKS_CDC_JOB_ID`. Keep the token out of Git.
2. Apply Terraform. The output `kafka_landing_volume_path` is the value for `DATABRICKS_VOLUME_PATH`.
3. Import `databricks/jobs/bronze_silver_batch.py` into the Databricks workspace as a notebook. Create a Workflow job with notebook parameters `landing_path` and `entities_json`; grant its run identity read/write access to the `retailsync` catalog and Volume.
4. Start the optional Airflow service: `docker compose --profile airflow up --build -d airflow`.
5. Open Airflow at `http://localhost:8080`. `airflow standalone` generates an initial login; inspect the Airflow container logs for the generated credentials. Trigger the DAG manually for the first run.

The job ingests the files for the supplied landing path into append-only Bronze tables, deduplicating on Kafka topic/partition/offset, then applies the latest event per natural key to Silver. The landing Volume remains the durable replay point if the Databricks job or dbt build fails after Kafka offsets have advanced.

Run the Airflow file-batch route **instead of**, not alongside, the direct Kafka Bronze/Silver streaming notebooks for the same tables. Running both writers against the same Delta tables can introduce duplicate work and make reconciliation misleading. For a deterministic local count check, pause the simulator while the DAG runs; ongoing source writes can occur after the Kafka batch watermark and temporarily produce count drift.

## Configuration and operations

- `CDC_TOPICS` can override the default five Debezium topics.
- `KAFKA_EXPORT_MAX_RECORDS` bounds each batch. Remaining records are handled in a later run; offsets advance only through exported records.
- `KAFKA_EXPORT_TIMEOUT_SECONDS` bounds each Kafka poll window.
- The Airflow group uses `SequentialExecutor` and SQLite for local development only; use a supported metadata database and executor for shared/production Airflow.
- The local Kafka stack is plaintext. Do not expose it or the Airflow webserver publicly.
- For a failed upload, retry the Airflow task; for a failed Databricks run, retry `run_bronze_silver_job` or re-run the job against the retained landing path.
- Reconciliation uses row counts and is a basic completeness check, not a row-by-row checksum or freshness guarantee.
