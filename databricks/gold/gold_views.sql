-- RetailSync Gold layer — analytics marts consumed by Power BI and DLT quality.
--
-- These views sit on top of the Silver current-state tables
-- (retailsync.silver.*) and expose star-schema marts for BI.
--
-- Deploy: run in a Databricks SQL warehouse or notebook against the
-- `retailsync` catalog. Views are idempotent (CREATE OR REPLACE VIEW).
--
-- Views:
--   daily_sales_bi    — daily rollup: orders, revenue, avg order value
--   product_sales_bi  — product-level sales: units sold, revenue
--   customer_360_bi   — customer-level: lifetime spend, order count, avg basket

USE CATALOG retailsync;

-- ---------------------------------------------------------------------------
-- Daily sales rollup (from Silver orders)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW gold.daily_sales_bi
COMMENT "Daily sales rollup: orders count, revenue, average order value per sales_date."
AS
SELECT
    CAST(o.created_at AS DATE) AS sales_date,
    COUNT(DISTINCT o.order_id) AS orders_count,
    SUM(o.total_amount) AS revenue,
    AVG(o.total_amount) AS avg_order_value
FROM silver.orders AS o
WHERE o.status IN ('PAID', 'SHIPPED', 'DELIVERED')
GROUP BY CAST(o.created_at AS DATE);

-- ---------------------------------------------------------------------------
-- Product sales rollup (from Silver order_items + orders + products)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW gold.product_sales_bi
COMMENT "Product-level sales: units sold, revenue, orders count per product."
AS
SELECT
    p.product_id,
    p.name AS product_name,
    p.category,
    SUM(oi.quantity) AS units_sold,
    COUNT(DISTINCT oi.order_id) AS orders_count,
    SUM(oi.quantity * oi.unit_price) AS revenue
FROM silver.order_items AS oi
JOIN silver.products AS p
    ON p.product_id = oi.product_id
JOIN silver.orders AS o
    ON o.order_id = oi.order_id
WHERE o.status IN ('PAID', 'SHIPPED', 'DELIVERED')
GROUP BY p.product_id, p.name, p.category;

-- ---------------------------------------------------------------------------
-- Customer 360 (from Silver customers + orders + order_items + payments)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW gold.customer_360_bi
COMMENT "Customer 360: lifetime spend, order count, average basket, city."
AS
WITH customer_orders AS (
    SELECT
        o.customer_id,
        COUNT(DISTINCT o.order_id) AS orders_count,
        SUM(o.total_amount) AS lifetime_spend,
        AVG(o.total_amount) AS avg_basket
    FROM silver.orders AS o
    WHERE o.status IN ('PAID', 'SHIPPED', 'DELIVERED')
    GROUP BY o.customer_id
)
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.city,
    COALESCE(co.orders_count, 0) AS orders_count,
    COALESCE(co.lifetime_spend, 0) AS lifetime_spend,
    COALESCE(co.avg_basket, 0) AS avg_basket,
    c.created_at,
    c.updated_at
FROM silver.customers AS c
LEFT JOIN customer_orders AS co
    ON co.customer_id = c.customer_id;
