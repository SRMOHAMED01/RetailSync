"""Logic validation tests for the Airflow CDC batch DAG.

Tests DAG structure, task dependencies, and helper function logic
without requiring Airflow to be installed or running.

Run: python -m pytest tests/unit -q
"""
import ast
import unittest
from pathlib import Path

DAG_PATH = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "retailsync_cdc_batch.py"


class TestAirflowDagStructure(unittest.TestCase):
    """Validate DAG structure and task dependencies."""

    @classmethod
    def setUpClass(cls):
        cls.dag_text = DAG_PATH.read_text(encoding="utf-8")
        cls.tree = ast.parse(cls.dag_text, filename=str(DAG_PATH))

    def test_dag_file_exists(self):
        self.assertTrue(DAG_PATH.exists(), "DAG file must exist")

    def test_dag_parses_as_valid_python(self):
        self.assertIsInstance(self.tree, ast.Module)

    def test_dag_defines_dag_object(self):
        self.assertIn("with DAG(", self.dag_text)

    def test_dag_has_schedule(self):
        self.assertIn('schedule="0 * * * *"', self.dag_text,
                      "DAG must be scheduled hourly")

    def test_dag_has_catchup_false(self):
        self.assertIn("catchup=False", self.dag_text)

    def test_dag_has_max_active_runs_one(self):
        self.assertIn("max_active_runs=1", self.dag_text)

    def test_all_required_tasks_defined(self):
        required_tasks = (
            "verify_debezium_connector",
            "export_kafka_files",
            "upload_and_commit_offsets",
            "run_bronze_silver_job",
            "dbt_build",
            "reconcile_postgres_silver",
        )
        for task in required_tasks:
            self.assertIn(f'task_id="{task}"', self.dag_text,
                          f"DAG must define task {task}")

    def test_task_dependency_chain(self):
        """Tasks must be chained in the correct order."""
        chain = ("check_connector >> export_files >> upload_files >> "
                 "databricks_job >> dbt_build >> reconcile")
        self.assertIn(chain, self.dag_text,
                      "DAG tasks must be chained in order")

    def test_connector_status_task(self):
        self.assertIn("verify_debezium_connector", self.dag_text)
        self.assertIn("_connector_status", self.dag_text)

    def test_export_task(self):
        self.assertIn("export_kafka_files", self.dag_text)
        self.assertIn("_export_kafka_batch", self.dag_text)

    def test_upload_task(self):
        self.assertIn("upload_and_commit_offsets", self.dag_text)
        self.assertIn("_upload_files_and_commit_offsets", self.dag_text)

    def test_databricks_job_task(self):
        self.assertIn("run_bronze_silver_job", self.dag_text)
        self.assertIn("_run_databricks_job", self.dag_text)

    def test_dbt_build_task(self):
        self.assertIn("dbt_build", self.dag_text)
        self.assertIn("dbt build", self.dag_text)

    def test_reconcile_task(self):
        self.assertIn("reconcile_postgres_silver", self.dag_text)
        self.assertIn("_reconcile_source_and_silver", self.dag_text)


class TestAirflowHelperFunctions(unittest.TestCase):
    """Validate Airflow DAG helper function logic."""

    @classmethod
    def setUpClass(cls):
        cls.dag_text = DAG_PATH.read_text(encoding="utf-8")

    def test_run_key_sanitizes_special_chars(self):
        """_run_key must replace non-alphanumeric chars with underscores."""
        self.assertIn('r"[^A-Za-z0-9._-]+"', self.dag_text)

    def test_connector_status_checks_running_state(self):
        """_connector_status must check connector state == RUNNING."""
        self.assertIn('connector_state != "RUNNING"', self.dag_text)

    def test_connector_status_checks_tasks_running(self):
        """_connector_status must check at least 1 running task."""
        self.assertIn("running_tasks < 1", self.dag_text)

    def test_export_uses_enable_auto_commit_false(self):
        """Kafka consumer must disable auto-commit for exactly-once semantics."""
        self.assertIn('"enable.auto.commit": False', self.dag_text)

    def test_export_uses_earliest_offset_reset(self):
        """Kafka consumer must use earliest offset reset."""
        self.assertIn('"auto.offset.reset": "earliest"', self.dag_text)

    def test_upload_creates_directory(self):
        """Upload task must create the UC Volume directory."""
        self.assertIn("/api/2.0/fs/directories", self.dag_text)

    def test_upload_commits_offsets(self):
        """Upload task must commit Kafka offsets after uploading."""
        self.assertIn("consumer.commit", self.dag_text)

    def test_run_databricks_job_uses_api_2_1(self):
        """Databricks job run must use API 2.1."""
        self.assertIn("/api/2.1/jobs/run-now", self.dag_text)

    def test_run_databricks_job_polls_for_completion(self):
        """Databricks job task must poll for run completion."""
        self.assertIn("/api/2.1/jobs/runs/get", self.dag_text)

    def test_reconcile_compares_postgres_and_silver(self):
        """Reconcile task must compare Postgres and Silver row counts."""
        self.assertIn("row-count mismatch", self.dag_text)

    def test_terminal_job_states_defined(self):
        """Terminal job states must be defined."""
        self.assertIn("TERMINATED", self.dag_text)
        self.assertIn("INTERNAL_ERROR", self.dag_text)
        self.assertIn("SKIPPED", self.dag_text)


class TestAirflowDagImports(unittest.TestCase):
    """Validate DAG imports required modules."""

    @classmethod
    def setUpClass(cls):
        cls.dag_text = DAG_PATH.read_text(encoding="utf-8")

    def test_imports_confluent_kafka(self):
        self.assertIn("from confluent_kafka import", self.dag_text)

    def test_imports_requests(self):
        self.assertIn("import requests", self.dag_text)

    def test_imports_airflow(self):
        self.assertIn("from airflow import DAG", self.dag_text)

    def test_imports_python_operator(self):
        self.assertIn("from airflow.operators.python import PythonOperator", self.dag_text)

    def test_imports_bash_operator(self):
        self.assertIn("from airflow.operators.bash import BashOperator", self.dag_text)


if __name__ == "__main__":
    unittest.main()
