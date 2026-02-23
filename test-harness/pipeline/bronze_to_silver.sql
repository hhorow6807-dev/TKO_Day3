-- =============================================================================
-- Bronze to Silver SDP Pipeline
-- Cleans, validates, and deduplicates raw bronze tables into silver
-- Pipeline target: ${catalog}.silver
-- =============================================================================

-- Silver Customers: deduplicated, validated
CREATE OR REFRESH MATERIALIZED VIEW silver_customers
CLUSTER BY (segment)
AS
SELECT
  customer_id,
  name,
  email,
  segment,
  region,
  created_at,
  current_timestamp() AS _processed_at
FROM (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY created_at DESC) AS rn
  FROM ${source_catalog}.${source_schema}.customers
  WHERE customer_id IS NOT NULL
)
WHERE rn = 1;

-- Silver Products: validated, standardized categories
CREATE OR REFRESH MATERIALIZED VIEW silver_products
CLUSTER BY (category)
AS
SELECT
  product_id,
  name,
  UPPER(category) AS category,
  price,
  description,
  current_timestamp() AS _processed_at
FROM (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY product_id) AS rn
  FROM ${source_catalog}.${source_schema}.products
  WHERE product_id IS NOT NULL
    AND name IS NOT NULL
    AND price > 0
)
WHERE rn = 1;

-- Silver Orders: streaming from CDF-enabled bronze table
CREATE OR REFRESH STREAMING TABLE silver_orders
CLUSTER BY (order_date)
AS
SELECT
  order_id,
  customer_id,
  product_id,
  quantity,
  total,
  order_date,
  status,
  current_timestamp() AS _processed_at
FROM STREAM(${source_catalog}.${source_schema}.orders)
WHERE order_id IS NOT NULL
  AND total > 0;

-- Silver Order Events: streaming from CDF-enabled bronze table
CREATE OR REFRESH STREAMING TABLE silver_order_events
CLUSTER BY (event_timestamp)
AS
SELECT
  event_id,
  order_id,
  event_type,
  event_timestamp,
  current_timestamp() AS _processed_at
FROM STREAM(${source_catalog}.${source_schema}.order_events)
WHERE event_id IS NOT NULL
  AND event_type IS NOT NULL;

-- Silver Product Reviews: validated ratings and text
CREATE OR REFRESH MATERIALIZED VIEW silver_product_reviews
CLUSTER BY (product_id)
AS
SELECT
  review_id,
  product_id,
  customer_id,
  rating,
  review_text,
  created_at,
  current_timestamp() AS _processed_at
FROM ${source_catalog}.${source_schema}.product_reviews
WHERE review_id IS NOT NULL
  AND rating BETWEEN 1 AND 5
  AND review_text IS NOT NULL;

-- Silver Support Tickets: validated, standardized priority
CREATE OR REFRESH MATERIALIZED VIEW silver_support_tickets
CLUSTER BY (priority)
AS
SELECT
  ticket_id,
  customer_id,
  subject,
  body,
  status,
  LOWER(priority) AS priority,
  created_at,
  current_timestamp() AS _processed_at
FROM ${source_catalog}.${source_schema}.support_tickets
WHERE ticket_id IS NOT NULL;
