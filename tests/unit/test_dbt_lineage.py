"""Integration-style validation for dbt model lineage and contracts.

Validates the complete dbt model graph from Silver sources through
Staging → Intermediate → Marts, ensuring every entity flows end-to-end.

Run: python -m pytest tests/unit -q
"""
import re
import unittest
from pathlib import Path

import yaml

MODELS_DIR = Path(__file__).resolve().parents[2] / "dbt" / "models"


def _sql_files():
    return sorted(MODELS_DIR.rglob("*.sql"))


def _model_name(path):
    return path.stem


def _defined_models():
    return {_model_name(p): p for p in _sql_files()}


def _refs_in(text):
    return set(re.findall(r"ref\(\s*['\"](\w+)['\"]", text))


def _sources_in(text):
    return set(re.findall(r"source\(\s*['\"](\w+)['\"]\s*,\s*['\"](\w+)['\"]", text))


def _load_dbt_project():
    return yaml.safe_load((MODELS_DIR.parent / "dbt_project.yml").read_text(encoding="utf-8"))


def _load_sources():
    return yaml.safe_load((MODELS_DIR / "sources.yml").read_text(encoding="utf-8"))


class TestDbtLineage(unittest.TestCase):
    """Validate the complete dbt model lineage end-to-end."""

    @classmethod
    def setUpClass(cls):
        cls.models = _defined_models()
        cls.dbt_project = _load_dbt_project()
        cls.sources = _load_sources()

    def test_silver_sources_defined(self):
        """sources.yml must define retailsync_silver source with all 5 tables."""
        silver_source = None
        for src in self.sources.get("sources", []):
            if src["name"] == "retailsync_silver":
                silver_source = src
                break
        self.assertIsNotNone(silver_source, "sources.yml must define retailsync_silver source")
        table_names = {t["name"] for t in silver_source.get("tables", [])}
        for table in ("customers", "products", "orders", "order_items", "payments"):
            self.assertIn(table, table_names,
                          f"retailsync_silver must define table {table}")

    def test_bronze_sources_defined(self):
        """sources.yml must define retailsync_bronze source with all 5 CDC tables."""
        bronze_source = None
        for src in self.sources.get("sources", []):
            if src["name"] == "retailsync_bronze":
                bronze_source = src
                break
        self.assertIsNotNone(bronze_source, "sources.yml must define retailsync_bronze source")
        table_names = {t["name"] for t in bronze_source.get("tables", [])}
        for table in ("customers_cdc", "products_cdc", "orders_cdc",
                      "order_items_cdc", "payments_cdc"):
            self.assertIn(table, table_names,
                          f"retailsync_bronze must define table {table}")

    def test_staging_models_exist_for_all_entities(self):
        """Every Silver entity must have a staging model."""
        for entity in ("customers", "products", "orders", "order_items", "payments"):
            self.assertIn(f"stg_{entity}", self.models,
                          f"Missing staging model: stg_{entity}")

    def test_staging_models_source_from_silver(self):
        """Every staging model must source from retailsync_silver."""
        for entity in ("customers", "products", "orders", "order_items", "payments"):
            model = self.models[f"stg_{entity}"]
            text = model.read_text(encoding="utf-8")
            srcs = _sources_in(text)
            self.assertIn(("retailsync_silver", entity), srcs,
                          f"stg_{entity} must source from retailsync_silver.{entity}")

    def test_intermediate_models_exist_for_all_entities(self):
        """Every entity must have an intermediate model."""
        for entity in ("customers", "products", "orders", "order_items", "payments"):
            self.assertIn(f"int_{entity}", self.models,
                          f"Missing intermediate model: int_{entity}")

    def test_intermediate_models_source_from_staging(self):
        """Every intermediate model must ref its staging model."""
        for entity in ("customers", "products", "orders", "order_items", "payments"):
            model = self.models[f"int_{entity}"]
            text = model.read_text(encoding="utf-8")
            self.assertIn(f"stg_{entity}", text,
                          f"int_{entity} must ref stg_{entity}")

    def test_mart_models_exist(self):
        """All required mart models must exist."""
        for name in ("fact_sales", "fact_orders", "dim_customer",
                     "dim_product", "dim_date", "daily_sales"):
            self.assertIn(name, self.models,
                          f"Missing mart model: {name}")

    def test_fact_sales_lineage(self):
        """fact_sales must join int_order_items, int_orders, dim_customer, dim_product, dim_date."""
        text = self.models["fact_sales"].read_text(encoding="utf-8")
        for dep in ("int_order_items", "int_orders", "dim_customer", "dim_product", "dim_date"):
            self.assertIn(f"ref('{dep}')", text,
                          f"fact_sales must ref {dep}")

    def test_fact_orders_sources_from_silver(self):
        """fact_orders must source from retailsync_silver.orders and retailsync_silver.customers."""
        text = self.models["fact_orders"].read_text(encoding="utf-8")
        srcs = _sources_in(text)
        self.assertIn(("retailsync_silver", "orders"), srcs,
                      "fact_orders must source from retailsync_silver.orders")
        self.assertIn(("retailsync_silver", "customers"), srcs,
                      "fact_orders must source from retailsync_silver.customers")

    def test_daily_sales_lineage(self):
        """daily_sales must ref stg_orders."""
        text = self.models["daily_sales"].read_text(encoding="utf-8")
        self.assertIn("stg_orders", text,
                      "daily_sales must ref stg_orders")

    def test_dim_customer_sources_from_silver(self):
        """dim_customer must source from retailsync_silver.customers."""
        text = self.models["dim_customer"].read_text(encoding="utf-8")
        srcs = _sources_in(text)
        self.assertIn(("retailsync_silver", "customers"), srcs,
                      "dim_customer must source from retailsync_silver.customers")

    def test_dim_product_sources_from_silver(self):
        """dim_product must source from retailsync_silver.products."""
        text = self.models["dim_product"].read_text(encoding="utf-8")
        srcs = _sources_in(text)
        self.assertIn(("retailsync_silver", "products"), srcs,
                      "dim_product must source from retailsync_silver.products")

    def test_dim_date_sources_from_silver(self):
        """dim_date must source from retailsync_silver.orders."""
        text = self.models["dim_date"].read_text(encoding="utf-8")
        srcs = _sources_in(text)
        self.assertIn(("retailsync_silver", "orders"), srcs,
                      "dim_date must source from retailsync_silver.orders")

    def test_dbt_project_staging_materialized_as_view(self):
        """dbt_project.yml must set staging materialization to view."""
        staging_cfg = self.dbt_project["models"]["retailsync"]["staging"]
        self.assertEqual(staging_cfg["+materialized"], "view")

    def test_dbt_project_intermediate_materialized_as_ephemeral(self):
        """dbt_project.yml must set intermediate materialization to ephemeral."""
        int_cfg = self.dbt_project["models"]["retailsync"]["intermediate"]
        self.assertEqual(int_cfg["+materialized"], "ephemeral")

    def test_dbt_project_marts_materialized_as_table(self):
        """dbt_project.yml must set marts materialization to table."""
        marts_cfg = self.dbt_project["models"]["retailsync"]["marts"]
        self.assertEqual(marts_cfg["+materialized"], "table")

    def test_mart_models_materialized_as_table(self):
        """Explicitly configured mart models must use table materialization."""
        for name in ("fact_sales", "fact_orders", "dim_customer",
                     "dim_product", "dim_date"):
            text = self.models[name].read_text(encoding="utf-8")
            m = re.search(r"materialized\s*=\s*['\"](\w+)['\"]", text)
            self.assertIsNotNone(m, f"{name} must have config(materialized=...)")
            self.assertEqual(m.group(1), "table",
                             f"{name} must be materialized as table")

    def test_no_orphan_staging_models(self):
        """Every staging model must be referenced by an intermediate model."""
        referenced = set()
        for p in _sql_files():
            text = p.read_text(encoding="utf-8")
            referenced |= _refs_in(text)

        for entity in ("customers", "products", "orders", "order_items", "payments"):
            self.assertIn(f"stg_{entity}", referenced,
                          f"stg_{entity} must be referenced by an intermediate model")

    def test_no_orphan_intermediate_models(self):
        """Intermediate models used by marts must be referenced."""
        referenced = set()
        for p in _sql_files():
            text = p.read_text(encoding="utf-8")
            referenced |= _refs_in(text)

        # int_order_items and int_orders are referenced by fact_sales
        # int_customers, int_products, int_payments exist for future use
        self.assertIn("int_order_items", referenced,
                      "int_order_items must be referenced by fact_sales")
        self.assertIn("int_orders", referenced,
                      "int_orders must be referenced by fact_sales")


if __name__ == "__main__":
    unittest.main()
