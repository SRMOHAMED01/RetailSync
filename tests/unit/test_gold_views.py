"""Static validation tests for Gold layer views (no Spark/Databricks required).

Checks:
  - All 3 gold views defined: daily_sales_bi, product_sales_bi, customer_360_bi
  - Each view uses CREATE OR REPLACE VIEW (idempotent)
  - Each view references correct Silver source tables
  - Each view has expected output columns
  - No SELECT * usage
  - Balanced parentheses
  - Status filter uses valid order statuses

Run: python -m pytest tests/unit -q
"""
import unittest
from pathlib import Path

GOLD_VIEWS_PATH = Path(__file__).resolve().parents[2] / "databricks" / "gold" / "gold_views.sql"


class TestGoldViews(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = GOLD_VIEWS_PATH.read_text(encoding="utf-8")

    def test_file_exists(self):
        self.assertTrue(GOLD_VIEWS_PATH.exists(), "gold_views.sql must exist")

    def test_all_three_views_defined(self):
        for view in ("daily_sales_bi", "product_sales_bi", "customer_360_bi"):
            self.assertIn(
                f"gold.{view}", self.sql,
                f"View gold.{view} must be defined",
            )

    def test_views_are_idempotent(self):
        """Each view uses CREATE OR REPLACE VIEW."""
        for view in ("daily_sales_bi", "product_sales_bi", "customer_360_bi"):
            pattern = rf"CREATE\s+OR\s+REPLACE\s+VIEW\s+gold\.{view}"
            self.assertRegex(self.sql, pattern,
                             f"gold.{view} must use CREATE OR REPLACE VIEW")

    def test_no_select_star(self):
        self.assertNotIn("SELECT *", self.sql.upper(),
                         "Gold views must not use SELECT *")

    def test_daily_sales_bi_columns(self):
        """daily_sales_bi must have: sales_date, orders_count, revenue, avg_order_value."""
        for col in ("sales_date", "orders_count", "revenue", "avg_order_value"):
            self.assertIn(col, self.sql,
                          f"daily_sales_bi must reference column {col}")

    def test_daily_sales_bi_sources_silver_orders(self):
        self.assertIn("silver.orders", self.sql,
                      "daily_sales_bi must source from silver.orders")

    def test_daily_sales_bi_status_filter(self):
        """Only PAID/SHIPPED/DELIVERED orders count toward daily sales."""
        for status in ("PAID", "SHIPPED", "DELIVERED"):
            self.assertIn(f"'{status}'", self.sql,
                          f"daily_sales_bi must filter on status '{status}'")

    def test_product_sales_bi_columns(self):
        """product_sales_bi must have: product_id, product_name, category, units_sold, orders_count, revenue."""
        for col in ("product_id", "product_name", "category", "units_sold", "orders_count", "revenue"):
            self.assertIn(col, self.sql,
                          f"product_sales_bi must reference column {col}")

    def test_product_sales_bi_sources(self):
        """product_sales_bi joins silver.order_items, silver.products, silver.orders."""
        for table in ("silver.order_items", "silver.products", "silver.orders"):
            self.assertIn(table, self.sql,
                          f"product_sales_bi must join {table}")

    def test_customer_360_bi_columns(self):
        """customer_360_bi must have: customer_id, first_name, last_name, email, city, orders_count, lifetime_spend, avg_basket."""
        for col in ("customer_id", "first_name", "last_name", "email", "city",
                    "orders_count", "lifetime_spend", "avg_basket"):
            self.assertIn(col, self.sql,
                          f"customer_360_bi must reference column {col}")

    def test_customer_360_bi_sources(self):
        """customer_360_bi joins silver.customers with aggregated silver.orders."""
        self.assertIn("silver.customers", self.sql,
                      "customer_360_bi must source from silver.customers")
        self.assertIn("silver.orders", self.sql,
                      "customer_360_bi must aggregate from silver.orders")

    def test_customer_360_uses_coalesce_for_null_orders(self):
        """Customers with no orders should show 0, not NULL."""
        self.assertIn("COALESCE", self.sql,
                      "customer_360_bi must use COALESCE for null order aggregates")

    def test_parentheses_balanced(self):
        depth = 0
        for ch in self.sql:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            if depth < 0:
                break
        self.assertEqual(depth, 0, "gold_views.sql has unbalanced parentheses")

    def test_uses_cast_created_at_as_date(self):
        """daily_sales_bi groups by CAST(created_at AS DATE)."""
        self.assertIn("CAST(o.created_at AS DATE)", self.sql,
                      "daily_sales_bi must group by CAST(created_at AS DATE)")


if __name__ == "__main__":
    unittest.main()
