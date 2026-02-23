-- =============================================================================
-- Silver to Gold SDP Pipeline
-- Aggregates silver tables into gold business-ready views
-- Pipeline target: ${catalog}.gold
-- Silver tables referenced via: ${silver_catalog}.${silver_schema}.*
-- =============================================================================

-- Gold Customer Summary: per-customer aggregated metrics
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_summary
CLUSTER BY (segment)
AS
SELECT
  c.customer_id,
  c.name,
  c.email,
  c.segment,
  c.region,
  c.created_at AS customer_since,
  COUNT(o.order_id) AS total_orders,
  COALESCE(SUM(o.total), 0) AS total_revenue,
  COALESCE(AVG(o.total), 0) AS avg_order_value,
  MIN(o.order_date) AS first_order_date,
  MAX(o.order_date) AS last_order_date
FROM ${silver_catalog}.${silver_schema}.silver_customers c
LEFT JOIN ${silver_catalog}.${silver_schema}.silver_orders o
  ON c.customer_id = o.customer_id
GROUP BY
  c.customer_id, c.name, c.email, c.segment, c.region, c.created_at;

-- Gold Order Metrics: daily order aggregations
CREATE OR REFRESH MATERIALIZED VIEW gold_order_metrics
CLUSTER BY (order_date)
AS
SELECT
  order_date,
  COUNT(*) AS daily_orders,
  SUM(total) AS daily_revenue,
  AVG(total) AS avg_order_value,
  SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_count,
  SUM(CASE WHEN status = 'returned' THEN 1 ELSE 0 END) AS returned_count,
  SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_count
FROM ${silver_catalog}.${silver_schema}.silver_orders
GROUP BY order_date;

-- Gold Product Performance: per-product metrics with reviews
CREATE OR REFRESH MATERIALIZED VIEW gold_product_performance
CLUSTER BY (category)
AS
SELECT
  p.product_id,
  p.name,
  p.category,
  p.price AS list_price,
  COALESCE(SUM(o.quantity), 0) AS total_sold,
  COALESCE(SUM(o.total), 0) AS total_revenue,
  COALESCE(AVG(r.rating), 0) AS avg_rating,
  COUNT(DISTINCT r.review_id) AS review_count
FROM ${silver_catalog}.${silver_schema}.silver_products p
LEFT JOIN ${silver_catalog}.${silver_schema}.silver_orders o
  ON p.product_id = o.product_id
LEFT JOIN ${silver_catalog}.${silver_schema}.silver_product_reviews r
  ON p.product_id = r.product_id
GROUP BY
  p.product_id, p.name, p.category, p.price;

-- Gold Category Trends: monthly revenue and orders by category
CREATE OR REFRESH MATERIALIZED VIEW gold_category_trends
CLUSTER BY (category)
AS
SELECT
  p.category,
  DATE_TRUNC('month', o.order_date) AS month,
  COUNT(*) AS monthly_orders,
  SUM(o.total) AS monthly_revenue,
  AVG(o.total) AS avg_order_value
FROM ${silver_catalog}.${silver_schema}.silver_orders o
JOIN ${silver_catalog}.${silver_schema}.silver_products p
  ON o.product_id = p.product_id
GROUP BY p.category, DATE_TRUNC('month', o.order_date);

-- Gold Regional Summary: per-region aggregated metrics
CREATE OR REFRESH MATERIALIZED VIEW gold_regional_summary
CLUSTER BY (region)
AS
SELECT
  c.region,
  COUNT(DISTINCT c.customer_id) AS customer_count,
  COUNT(o.order_id) AS total_orders,
  COALESCE(SUM(o.total), 0) AS total_revenue,
  COALESCE(AVG(o.total), 0) AS avg_order_value
FROM ${silver_catalog}.${silver_schema}.silver_customers c
LEFT JOIN ${silver_catalog}.${silver_schema}.silver_orders o
  ON c.customer_id = o.customer_id
GROUP BY c.region;
