"""Hourly batch CDC orchestration for RetailSync.

The Databricks job configured by DATABRICKS_CDC_JOB_ID must run
 databricks/jobs/bronze_silver_batch.py and accept landing_path and
 entities_json job parameters.
"""
from __future__ import annotations

import json
import os
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote, urlparse

import requests
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from confluent_kafka import Consumer, KafkaException, TopicPartition

from airflow import DAG

DATA_DIR = Path(os.getenv("AIRFLOW_DATA_DIR", "/opt/airflow/data"))
ENTITIES_FILE = Path("/opt/retailsync/databricks/cdc_entities.json")
DEFAULT_TOPICS = (
    "retail.public.customers,retail.public.products,retail.public.orders,"
    "retail.public.order_items,retail.public.payments"
)
TERMINAL_JOB_STATES = {"TERMINATED", "INTERNAL_ERROR", "SKIPPED"}


def _run_key(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_")


def _connector_status(**_context) -> None:
    connect_url = os.getenv("CONNECT_URL", "http://connect:8083").rstrip("/")
    connector = os.getenv("DEBEZIUM_CONNECTOR", "retailsync-postgres")
    response = requests.get(
        f"{connect_url}/connectors/{connector}/status", timeout=15
    )
    response.raise_for_status()
    status = response.json()
    connector_state = status.get("connector", {}).get("state")
    running_tasks = sum(
        task.get("state") == "RUNNING" for task in status.get("tasks", [])
    )
    if connector_state != "RUNNING" or running_tasks < 1:
        raise AirflowException(
            f"Debezium connector {connector!r} is {connector_state}; "
            f"running tasks={running_tasks}"
        )


def _export_kafka_batch(**context) -> dict:
    """Export records after the group's committed offsets into retry-safe files."""
    from confluent_kafka import KafkaError

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    group_id = os.getenv("CDC_GROUP_ID", "retailsync-airflow-batch")
    topics = [
        topic.strip()
        for topic in os.getenv("CDC_TOPICS", DEFAULT_TOPICS).split(",")
        if topic.strip()
    ]
    max_records = int(os.getenv("KAFKA_EXPORT_MAX_RECORDS", "25000"))
    timeout_seconds = int(os.getenv("KAFKA_EXPORT_TIMEOUT_SECONDS", "180"))
    key = _run_key(context["run_id"])
    run_dir = DATA_DIR / key
    run_dir.mkdir(parents=True, exist_ok=True)

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": False,
    })
    records_by_entity: dict[str, list[dict]] = {}
    next_offsets: dict[tuple[str, int], int] = {}
    assignment: list[TopicPartition] = []
    high_watermarks: dict[tuple[str, int], int] = {}
    starts: dict[tuple[str, int], int] = {}

    try:
        metadata = consumer.list_topics(timeout=15)
        missing = [topic for topic in topics if topic not in metadata.topics]
        if missing:
            raise AirflowException(f"Kafka CDC topics missing: {missing}")

        all_partitions = [
            TopicPartition(topic, partition_id)
            for topic in topics
            for partition_id in metadata.topics[topic].partitions
        ]
        committed = consumer.committed(all_partitions, timeout=15)
        committed_by_key = {
            (tp.topic, tp.partition): tp.offset for tp in committed
        }
        for tp in all_partitions:
            low, high = consumer.get_watermark_offsets(tp, timeout=15)
            committed_offset = committed_by_key.get((tp.topic, tp.partition), -1)
            start = max(low, committed_offset) if committed_offset >= 0 else low
            starts[(tp.topic, tp.partition)] = start
            high_watermarks[(tp.topic, tp.partition)] = high
            if start < high:
                assignment.append(TopicPartition(tp.topic, tp.partition, start))

        if assignment:
            consumer.assign(assignment)
            deadline = time.monotonic() + timeout_seconds
            consumed = 0
            while time.monotonic() < deadline and consumed < max_records:
                message = consumer.poll(1.0)
                if message is None:
                    positions = consumer.position(assignment)
                    if all(
                        position.offset >= high_watermarks[(position.topic, position.partition)]
                        for position in positions
                    ):
                        break
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(message.error())

                topic = message.topic()
                partition = message.partition()
                next_offsets[(topic, partition)] = message.offset() + 1
                consumed += 1
                value = message.value()
                if value is None:  # Debezium tombstone; the preceding delete envelope is the event.
                    continue

                entity = topic.rsplit(".", 1)[-1]
                timestamp_ms = message.timestamp()[1]
                records_by_entity.setdefault(entity, []).append({
                    "event_key": message.key().decode("utf-8") if message.key() else None,
                    "payload": value.decode("utf-8"),
                    "topic": topic,
                    "partition": partition,
                    "offset": message.offset(),
                    "kafka_timestamp": (
                        datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC).isoformat()
                        if timestamp_ms is not None and timestamp_ms >= 0 else None
                    ),
                    "ingested_at": datetime.now(UTC).isoformat(),
                })

            positions = consumer.position(assignment)
            for position in positions:
                start = starts[(position.topic, position.partition)]
                if position.offset > start:
                    next_offsets[(position.topic, position.partition)] = position.offset
        
        files = []
        for entity, rows in records_by_entity.items():
            file_path = run_dir / f"{entity}.jsonl"
            temporary = file_path.with_suffix(".jsonl.tmp")
            temporary.write_text(
                "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows),
                encoding="utf-8",
            )
            temporary.replace(file_path)
            files.append(str(file_path))

        manifest = {
            "run_key": key,
            "run_dir": str(run_dir),
            "files": files,
            "record_count": sum(map(len, records_by_entity.values())),
            "next_offsets": [
                {"topic": topic, "partition": partition, "offset": offset}
                for (topic, partition), offset in sorted(next_offsets.items())
            ],
        }
        manifest_path = run_dir / "manifest.json"
        temporary_manifest = run_dir / "manifest.json.tmp"
        temporary_manifest.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        temporary_manifest.replace(manifest_path)
        return {"manifest_path": str(manifest_path), "run_key": key}
    finally:
        consumer.close()


def _upload_files_and_commit_offsets(ti, **_context) -> dict:
    """Upload the batch to a Unity Catalog Volume, then advance Kafka offsets."""
    manifest_ref = ti.xcom_pull(task_ids="export_kafka_files")
    manifest = json.loads(Path(manifest_ref["manifest_path"]).read_text(encoding="utf-8"))
    host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN", "")
    volume_path = os.getenv("DATABRICKS_VOLUME_PATH", "").rstrip("/")
    if not host or not token or not volume_path:
        raise AirflowException(
            "Set DATABRICKS_HOST, DATABRICKS_TOKEN, and DATABRICKS_VOLUME_PATH."
        )

    headers = {"Authorization": f"Bearer {token}"}
    run_path = f"{volume_path}/{manifest['run_key']}"
    directory_response = requests.post(
        f"{host}/api/2.0/fs/directories",
        headers=headers,
        json={"path": run_path},
        timeout=30,
    )
    already_exists = (
        directory_response.status_code == 409
        and directory_response.json().get("error_code") == "RESOURCE_ALREADY_EXISTS"
    )
    if directory_response.status_code not in (200, 201) and not already_exists:
        directory_response.raise_for_status()

    for file_name in manifest["files"]:
        file_path = Path(file_name)
        destination = f"{run_path}/{file_path.name}"
        url = f"{host}/api/2.0/fs/files/{quote(destination, safe='/')}"
        with file_path.open("rb") as source:
            response = requests.put(
                url, params={"overwrite": "true"}, headers=headers,
                data=source, timeout=180,
            )
        response.raise_for_status()

    offsets = [
        TopicPartition(item["topic"], item["partition"], item["offset"])
        for item in manifest["next_offsets"]
    ]
    if offsets:
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
            "group.id": os.getenv("CDC_GROUP_ID", "retailsync-airflow-batch"),
            "enable.auto.commit": False,
        })
        try:
            consumer.assign(offsets)
            consumer.commit(offsets=offsets, asynchronous=False)
        finally:
            consumer.close()

    return {"landing_path": run_path, "record_count": manifest["record_count"]}


def _run_databricks_job(ti, **_context) -> None:
    host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN", "")
    job_id = os.getenv("DATABRICKS_CDC_JOB_ID", "")
    if not host or not token or not job_id:
        raise AirflowException(
            "Set DATABRICKS_HOST, DATABRICKS_TOKEN, and DATABRICKS_CDC_JOB_ID."
        )
    landing = ti.xcom_pull(task_ids="upload_and_commit_offsets")["landing_path"]
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.post(
        f"{host}/api/2.1/jobs/run-now",
        headers=headers,
        json={
            "job_id": int(job_id),
            "job_parameters": {
                "landing_path": landing,
                "entities_json": ENTITIES_FILE.read_text(encoding="utf-8"),
            },
        },
        timeout=30,
    )
    response.raise_for_status()
    run_id = response.json()["run_id"]

    deadline = time.monotonic() + int(os.getenv("DATABRICKS_JOB_TIMEOUT_SECONDS", "3600"))
    while time.monotonic() < deadline:
        status = requests.get(
            f"{host}/api/2.1/jobs/runs/get",
            headers=headers,
            params={"run_id": run_id},
            timeout=30,
        )
        status.raise_for_status()
        state = status.json().get("state", {})
        lifecycle = state.get("life_cycle_state")
        if lifecycle in TERMINAL_JOB_STATES:
            if state.get("result_state") != "SUCCESS":
                raise AirflowException(f"Databricks batch job failed: {state}")
            return
        time.sleep(20)
    raise AirflowException(f"Databricks run {run_id} did not finish before timeout")


def _reconcile_source_and_silver(**_context) -> None:
    import databricks.sql
    import psycopg

    pg_config = {
        "host": os.getenv("DB_HOST", "postgres"),
        "port": os.getenv("DB_PORT", "5432"),
        "dbname": os.getenv("DB_NAME", "retailsync"),
        "user": os.getenv("DB_USER", "retail"),
        "password": os.getenv("DB_PASSWORD", "retail_dev_password"),
    }
    with psycopg.connect(**pg_config) as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT 'customers', count(*) FROM customers
            UNION ALL SELECT 'products', count(*) FROM products
            UNION ALL SELECT 'orders', count(*) FROM orders
            UNION ALL SELECT 'order_items', count(*) FROM order_items
            UNION ALL SELECT 'payments', count(*) FROM payments
        """)
        source_counts = dict(cursor.fetchall())

    host = urlparse(os.getenv("DATABRICKS_HOST", "")).netloc
    token = os.getenv("DATABRICKS_TOKEN", "")
    http_path = os.getenv("DATABRICKS_HTTP_PATH", "")
    if not host or not token or not http_path:
        raise AirflowException(
            "Set DATABRICKS_HOST, DATABRICKS_TOKEN, and DATABRICKS_HTTP_PATH."
        )
    with databricks.sql.connect(
        server_hostname=host, http_path=http_path, access_token=token
    ) as connection, connection.cursor() as cursor:
        target_counts = {}
        for table in ("customers", "products", "orders", "order_items", "payments"):
            cursor.execute(f"SELECT count(*) FROM `retailsync`.`silver`.`{table}`")
            target_counts[table] = cursor.fetchone()[0]

    mismatches = {
        table: {"postgres": source_counts[table], "silver": target_counts[table]}
        for table in source_counts
        if source_counts[table] != target_counts[table]
    }
    if mismatches:
        raise AirflowException(f"PostgreSQL/Silver row-count mismatch: {mismatches}")


with DAG(
    dag_id="retailsync_cdc_batch",
    description="Validate Debezium, land Kafka CDC files, process in Databricks, build dbt, reconcile.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "retailsync", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["retailsync", "cdc", "databricks"],
) as dag:
    check_connector = PythonOperator(
        task_id="verify_debezium_connector", python_callable=_connector_status
    )
    export_files = PythonOperator(
        task_id="export_kafka_files", python_callable=_export_kafka_batch
    )
    upload_files = PythonOperator(
        task_id="upload_and_commit_offsets",
        python_callable=_upload_files_and_commit_offsets,
    )
    databricks_job = PythonOperator(
        task_id="run_bronze_silver_job", python_callable=_run_databricks_job,
        execution_timeout=timedelta(hours=1, minutes=5),
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "dbt build --project-dir /opt/retailsync/dbt "
            "--profiles-dir /opt/airflow/config"
        ),
        execution_timeout=timedelta(hours=1),
    )
    reconcile = PythonOperator(
        task_id="reconcile_postgres_silver",
        python_callable=_reconcile_source_and_silver,
    )

    check_connector >> export_files >> upload_files >> databricks_job >> dbt_build >> reconcile
