"""Static contracts for the Airflow-to-Databricks batch handoff."""
import ast
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class TestAirflowBatchContract(unittest.TestCase):
    def test_orchestrator_and_notebook_parse_as_python(self):
        files = (
            ROOT / "airflow" / "dags" / "retailsync_cdc_batch.py",
            ROOT / "databricks" / "jobs" / "bronze_silver_batch.py",
        )
        for path in files:
            with self.subTest(path=path.name):
                ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    def test_airflow_runs_required_steps_in_order(self):
        dag = (ROOT / "airflow" / "dags" / "retailsync_cdc_batch.py").read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "check_connector >> export_files >> upload_files >> databricks_job >> dbt_build >> reconcile",
            dag,
        )

    def test_databricks_job_accepts_airflow_batch_parameters(self):
        notebook = (ROOT / "databricks" / "jobs" / "bronze_silver_batch.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('dbutils.widgets.text("landing_path", "")', notebook)
        self.assertIn('dbutils.widgets.text("entities_json", "{}")', notebook)
        self.assertIn('"topic"', notebook)
        self.assertIn('"partition"', notebook)
        self.assertIn('"offset"', notebook)

    def test_debezium_decimal_values_are_json_parseable(self):
        connector = json.loads(
            (ROOT / "debezium" / "connectors" / "postgres-retail.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(connector["config"]["decimal.handling.mode"], "string")


if __name__ == "__main__":
    unittest.main()
