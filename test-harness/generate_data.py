"""
Generate sample e-commerce data for the test harness.
Runs on Databricks serverless compute using dbldatagen.
"""
import os
import sys
from datetime import datetime, timedelta

# Configuration
CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
NUM_CUSTOMERS = 10_000
NUM_PRODUCTS = 1_000
NUM_ORDERS = 100_000
NUM_ORDER_EVENTS = 500_000
NUM_REVIEWS = 20_000
NUM_TICKETS = 5_000

# Date range: last 6 months
END_DATE = datetime.now()
START_DATE = END_DATE - timedelta(days=180)

# --- Spark Session ---
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# --- Create schemas ---
print(f"Setting up catalog: {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")

import dbldatagen as dg
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DecimalType,
    TimestampType, DateType, FloatType
)
from pyspark.sql import functions as F

print(f"Generating data: {NUM_CUSTOMERS:,} customers, {NUM_PRODUCTS:,} products, "
      f"{NUM_ORDERS:,} orders, {NUM_ORDER_EVENTS:,} events, "
      f"{NUM_REVIEWS:,} reviews, {NUM_TICKETS:,} tickets")

# =============================================================================
# 1. CUSTOMERS
# =============================================================================
print("\n--- Generating customers ---")
customers_gen = (
    dg.DataGenerator(spark, name="customers", rows=NUM_CUSTOMERS, seedColumnName="customer_id")
    .withColumn("name", StringType(),
                template=r"\w \w|\w \w \w",
                omit=False)
    .withColumn("email", StringType(),
                template=r"\w.\w@\w.com",
                omit=False)
    .withColumn("segment", StringType(),
                values=["Consumer", "Corporate", "Enterprise"],
                weights=[60, 30, 10],
                random=True)
    .withColumn("region", StringType(),
                values=["Northeast", "Southeast", "Midwest", "West", "Northwest"],
                weights=[25, 20, 20, 25, 10],
                random=True)
    .withColumn("created_at", TimestampType(),
                begin=START_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                end=END_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                interval="1 second",
                random=True)
)
customers_df = customers_gen.build()
customers_df = customers_df.withColumn("customer_id", F.monotonically_increasing_id())
customers_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.customers")
count = spark.table(f"{CATALOG}.bronze.customers").count()
print(f"  Wrote {count:,} customers")

# =============================================================================
# 2. PRODUCTS
# =============================================================================
print("\n--- Generating products ---")
categories = ["Electronics", "Clothing", "Home", "Sports", "Books", "Food", "Beauty", "Toys"]
products_gen = (
    dg.DataGenerator(spark, name="products", rows=NUM_PRODUCTS, seedColumnName="product_id")
    .withColumn("name", StringType(),
                template=r"\w \w \w",
                omit=False)
    .withColumn("category", StringType(),
                values=categories,
                weights=[20, 15, 15, 12, 10, 10, 10, 8],
                random=True)
    .withColumn("price", FloatType(),
                minValue=5.0, maxValue=500.0,
                distribution="normal",
                random=True)
    .withColumn("description", StringType(),
                template=r"High quality \w \w for everyday use. Features \w \w \w design.",
                omit=False)
)
products_df = products_gen.build()
products_df = products_df.withColumn("product_id", F.monotonically_increasing_id())
# Round price to 2 decimal places
products_df = products_df.withColumn("price", F.round(F.col("price"), 2))
products_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.products")
count = spark.table(f"{CATALOG}.bronze.products").count()
print(f"  Wrote {count:,} products")

# =============================================================================
# 3. ORDERS
# =============================================================================
print("\n--- Generating orders ---")
orders_gen = (
    dg.DataGenerator(spark, name="orders", rows=NUM_ORDERS, seedColumnName="order_id")
    .withColumn("customer_id", IntegerType(),
                minValue=0, maxValue=NUM_CUSTOMERS - 1,
                random=True)
    .withColumn("product_id", IntegerType(),
                minValue=0, maxValue=NUM_PRODUCTS - 1,
                random=True)
    .withColumn("quantity", IntegerType(),
                minValue=1, maxValue=10,
                distribution="normal",
                random=True)
    .withColumn("total", FloatType(),
                minValue=5.0, maxValue=2500.0,
                distribution="normal",
                random=True)
    .withColumn("order_date", DateType(),
                begin=START_DATE.strftime("%Y-%m-%d"),
                end=END_DATE.strftime("%Y-%m-%d"),
                interval="1 day",
                random=True)
    .withColumn("status", StringType(),
                values=["completed", "processing", "shipped", "cancelled", "returned"],
                weights=[70, 10, 10, 7, 3],
                random=True)
)
orders_df = orders_gen.build()
orders_df = orders_df.withColumn("order_id", F.monotonically_increasing_id())
orders_df = orders_df.withColumn("total", F.round(F.col("total"), 2))
orders_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.orders")
count = spark.table(f"{CATALOG}.bronze.orders").count()
print(f"  Wrote {count:,} orders")

# Enable CDF on orders
spark.sql(f"ALTER TABLE {CATALOG}.bronze.orders SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
print("  Enabled Change Data Feed on orders")

# =============================================================================
# 4. ORDER EVENTS
# =============================================================================
print("\n--- Generating order_events ---")
event_types = ["created", "payment_received", "packed", "shipped", "delivered", "returned", "cancelled"]
order_events_gen = (
    dg.DataGenerator(spark, name="order_events", rows=NUM_ORDER_EVENTS, seedColumnName="event_id")
    .withColumn("order_id", IntegerType(),
                minValue=0, maxValue=NUM_ORDERS - 1,
                random=True)
    .withColumn("event_type", StringType(),
                values=event_types,
                weights=[25, 22, 18, 15, 12, 4, 4],
                random=True)
    .withColumn("event_timestamp", TimestampType(),
                begin=START_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                end=END_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                interval="1 second",
                random=True)
)
order_events_df = order_events_gen.build()
order_events_df = order_events_df.withColumn("event_id", F.monotonically_increasing_id())
order_events_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.order_events")
count = spark.table(f"{CATALOG}.bronze.order_events").count()
print(f"  Wrote {count:,} order events")

# Enable CDF on order_events
spark.sql(f"ALTER TABLE {CATALOG}.bronze.order_events SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
print("  Enabled Change Data Feed on order_events")

# =============================================================================
# 5. PRODUCT REVIEWS
# =============================================================================
print("\n--- Generating product_reviews ---")
review_templates = [
    r"Great \w product, highly recommend!",
    r"Good value for \w. Works as \w.",
    r"Not bad, but could be \w. Decent \w.",
    r"Excellent \w quality. Would buy again.",
    r"Average product. The \w was okay.",
    r"Love this \w! Perfect for my \w needs.",
    r"Disappointing \w quality. Expected better \w.",
    r"Solid \w. Good \w for the price.",
]
reviews_gen = (
    dg.DataGenerator(spark, name="product_reviews", rows=NUM_REVIEWS, seedColumnName="review_id")
    .withColumn("product_id", IntegerType(),
                minValue=0, maxValue=NUM_PRODUCTS - 1,
                random=True)
    .withColumn("customer_id", IntegerType(),
                minValue=0, maxValue=NUM_CUSTOMERS - 1,
                random=True)
    .withColumn("rating", IntegerType(),
                values=[1, 2, 3, 4, 5],
                weights=[5, 8, 15, 35, 37],
                random=True)
    .withColumn("review_text", StringType(),
                template=r"This \w is \w. I \w it for \w use and it \w my expectations.",
                omit=False)
    .withColumn("created_at", TimestampType(),
                begin=START_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                end=END_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                interval="1 second",
                random=True)
)
reviews_df = reviews_gen.build()
reviews_df = reviews_df.withColumn("review_id", F.monotonically_increasing_id())
reviews_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.product_reviews")
count = spark.table(f"{CATALOG}.bronze.product_reviews").count()
print(f"  Wrote {count:,} product reviews")

# =============================================================================
# 6. SUPPORT TICKETS
# =============================================================================
print("\n--- Generating support_tickets ---")
subjects = [
    "Order not delivered",
    "Wrong item received",
    "Refund request",
    "Product defective",
    "Billing issue",
    "Account access problem",
    "Shipping delay inquiry",
    "Return label needed",
    "Price match request",
    "Product information question",
]
tickets_gen = (
    dg.DataGenerator(spark, name="support_tickets", rows=NUM_TICKETS, seedColumnName="ticket_id")
    .withColumn("customer_id", IntegerType(),
                minValue=0, maxValue=NUM_CUSTOMERS - 1,
                random=True)
    .withColumn("subject", StringType(),
                values=subjects,
                random=True)
    .withColumn("body", StringType(),
                template=r"I need help with my \w. The issue is \w and it happened on \w. Please \w.",
                omit=False)
    .withColumn("status", StringType(),
                values=["open", "in_progress", "resolved", "closed"],
                weights=[15, 20, 30, 35],
                random=True)
    .withColumn("priority", StringType(),
                values=["low", "medium", "high", "critical"],
                weights=[30, 40, 22, 8],
                random=True)
    .withColumn("created_at", TimestampType(),
                begin=START_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                end=END_DATE.strftime("%Y-%m-%d %H:%M:%S"),
                interval="1 second",
                random=True)
)
tickets_df = tickets_gen.build()
tickets_df = tickets_df.withColumn("ticket_id", F.monotonically_increasing_id())
tickets_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.bronze.support_tickets")
count = spark.table(f"{CATALOG}.bronze.support_tickets").count()
print(f"  Wrote {count:,} support tickets")

# =============================================================================
# VALIDATION SUMMARY
# =============================================================================
print("\n" + "=" * 60)
print("  DATA GENERATION COMPLETE")
print("=" * 60)
tables = ["customers", "products", "orders", "order_events", "product_reviews", "support_tickets"]
for table in tables:
    cnt = spark.table(f"{CATALOG}.bronze.{table}").count()
    print(f"  {CATALOG}.bronze.{table}: {cnt:,} rows")

# Verify CDF
for table in ["orders", "order_events"]:
    props = spark.sql(f"SHOW TBLPROPERTIES {CATALOG}.bronze.{table}").collect()
    cdf = any(r[0] == "delta.enableChangeDataFeed" and r[1] == "true" for r in props)
    print(f"  {table} CDF enabled: {cdf}")

print("\nDone!")
