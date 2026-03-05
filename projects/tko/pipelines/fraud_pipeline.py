"""
fraud_pipeline.py — Lakeflow Spark Declarative Pipeline

Ingests mock banking data from UC Volume into Bronze and Silver tables,
applying real-time fraud detection logic:
  - Impossible travel (geolocation jump > 500 miles in < 10 min)
  - Account takeover signals (MFA change + IP change + wire transfer)
  - Composite session risk scoring

Target schema: test_harness_catalog.tko
Source volume: /Volumes/test_harness_catalog/tko/fraud_raw_files/
"""

import dlt
import math
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    DoubleType, StringType, BooleanType, TimestampType, StructType, StructField, IntegerType
)

CATALOG = "test_harness_catalog"
SCHEMA = "tko"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/fraud_raw_files"


# ---------------------------------------------------------------------------
# UDF: Haversine distance in miles
# ---------------------------------------------------------------------------
@F.udf(returnType=DoubleType())
def haversine_miles(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    R = 3958.8  # Earth radius in miles
    phi1 = math.radians(float(lat1))
    phi2 = math.radians(float(lat2))
    dphi = math.radians(float(lat2) - float(lat1))
    dlam = math.radians(float(lon2) - float(lon1))
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    return 2 * R * math.asin(math.sqrt(min(1.0, a)))


# ===========================================================================
# BRONZE LAYER — raw ingestion from Volume using Auto Loader
# ===========================================================================

@dlt.table(
    name="bronze_transactions",
    comment="Raw transaction events ingested from UC Volume via Auto Loader",
    table_properties={"quality": "bronze"},
)
def bronze_transactions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("pathGlobFilter", "transactions.csv")
        .load(VOLUME_PATH)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dlt.table(
    name="bronze_login_logs",
    comment="Raw login events ingested from UC Volume via Auto Loader",
    table_properties={"quality": "bronze"},
)
def bronze_login_logs():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("pathGlobFilter", "login_logs.csv")
        .load(VOLUME_PATH)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dlt.table(
    name="fraud_signatures",
    comment="Known fraud pattern signatures with embeddings (reference table)",
    table_properties={"quality": "bronze"},
)
def fraud_signatures():
    """Reference table — full refresh on each pipeline run."""
    return (
        spark.read.format("json")
        .option("multiline", "false")  # JSON Lines format
        .load(VOLUME_PATH + "/fraud_signatures.jsonl")
        .withColumn("_ingest_ts", F.current_timestamp())
    )


# ===========================================================================
# SILVER LAYER — cleaned, enriched, fraud-flagged
# ===========================================================================

@dlt.table(
    name="silver_login_events",
    comment="""
    Cleaned login events with impossible travel detection.
    impossible_travel_flag = True when geolocation jumps > 500 miles
    within 10 minutes compared to the user's previous login.
    """,
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
@dlt.expect_or_drop("valid_timestamp", "timestamp IS NOT NULL")
def silver_login_events():
    df = dlt.read("bronze_login_logs")

    df = (
        df
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .withColumn("geolocation_lat", F.col("geolocation_lat").cast(DoubleType()))
        .withColumn("geolocation_lon", F.col("geolocation_lon").cast(DoubleType()))
        .withColumn("mfa_change_flag", F.col("mfa_change_flag").cast(BooleanType()))
        .withColumn("login_success", F.col("login_success").cast(BooleanType()))
        .dropDuplicates(["log_id"])
    )

    # Window for consecutive login comparison per user
    user_time_window = Window.partitionBy("user_id").orderBy("timestamp")

    df = (
        df
        .withColumn("prev_lat", F.lag("geolocation_lat").over(user_time_window))
        .withColumn("prev_lon", F.lag("geolocation_lon").over(user_time_window))
        .withColumn("prev_ts", F.lag("timestamp").over(user_time_window))
        .withColumn(
            "minutes_since_prev_login",
            (F.unix_timestamp("timestamp") - F.unix_timestamp("prev_ts")) / 60.0,
        )
        .withColumn(
            "distance_from_prev_miles",
            haversine_miles("prev_lat", "prev_lon", "geolocation_lat", "geolocation_lon"),
        )
        .withColumn(
            "impossible_travel_flag",
            F.when(
                (F.col("distance_from_prev_miles") > 500)
                & (F.col("minutes_since_prev_login") < 10)
                & F.col("minutes_since_prev_login").isNotNull(),
                True,
            ).otherwise(False),
        )
        .drop("prev_lat", "prev_lon", "prev_ts", "_source_file")
    )

    return df


@dlt.table(
    name="silver_transactions",
    comment="""
    Cleaned transactions with account-takeover risk flags.
    wire_risk_flag = True when: wire transfer > $10k AND the user changed
    their IP address within the 60 minutes prior to the transaction.
    """,
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_amount", "amount >= 0")
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
def silver_transactions():
    tx = (
        dlt.read("bronze_transactions")
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .withColumn("amount", F.col("amount").cast(DoubleType()))
        .dropDuplicates(["transaction_id"])
    )

    # Get latest IP per user from login_logs (as a reference for "home IP")
    # We flag a transaction if the transaction IP differs from the prior-login IP
    logins = (
        dlt.read("bronze_login_logs")
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .withColumn("login_success", F.col("login_success").cast(BooleanType()))
        .filter(F.col("login_success") == True)
        .select("user_id", "ip_address", "timestamp", "mfa_change_flag")
        .withColumnRenamed("ip_address", "login_ip")
        .withColumnRenamed("timestamp", "login_ts")
        .withColumn("mfa_change_flag", F.col("mfa_change_flag").cast(BooleanType()))
    )

    # For each transaction, find the most recent login in the prior 60 minutes
    joined = tx.alias("tx").join(
        logins.alias("lg"),
        on=(
            (F.col("tx.user_id") == F.col("lg.user_id"))
            & (F.col("lg.login_ts") <= F.col("tx.timestamp"))
            & (F.col("lg.login_ts") >= F.col("tx.timestamp") - F.expr("INTERVAL 60 MINUTES"))
        ),
        how="left",
    )

    # Aggregate: did any recent login show an IP different from the transaction IP,
    # or did a recent login include an MFA change?
    agg = joined.groupBy("tx.transaction_id").agg(
        F.max(
            F.when(
                (F.col("lg.login_ip") != F.col("tx.ip_address"))
                & F.col("lg.login_ip").isNotNull(),
                True,
            ).otherwise(False)
        ).alias("ip_changed_recently"),
        F.max(
            F.when(F.col("lg.mfa_change_flag") == True, True).otherwise(False)
        ).alias("mfa_changed_recently"),
    )

    tx_enriched = tx.join(agg, on="transaction_id", how="left").fillna(
        {"ip_changed_recently": False, "mfa_changed_recently": False}
    )

    tx_enriched = tx_enriched.withColumn(
        "wire_risk_flag",
        F.when(
            (F.col("amount") > 10_000)
            & (F.col("transaction_type") == "wire")
            & (F.col("ip_changed_recently") == True),
            True,
        ).otherwise(False),
    ).withColumn(
        "account_takeover_flag",
        F.when(
            (F.col("wire_risk_flag") == True) & (F.col("mfa_changed_recently") == True),
            True,
        ).otherwise(False),
    ).drop("_source_file")

    return tx_enriched


@dlt.table(
    name="silver_session_risk",
    comment="""
    Composite session risk view joining transactions and login events.
    risk_score: float 0.0-1.0 derived from weighted fraud signals.
    risk_label: GREEN / YELLOW / RED
    This table feeds Lakebase and the Genie Space.
    """,
    table_properties={"quality": "silver"},
)
def silver_session_risk():
    tx = dlt.read("silver_transactions").select(
        "transaction_id",
        "user_id",
        F.col("timestamp").alias("tx_ts"),
        "amount",
        "transaction_type",
        "channel",
        "ip_address",
        "wire_risk_flag",
        "account_takeover_flag",
        "mfa_changed_recently",
        "ip_changed_recently",
    )

    logins = dlt.read("silver_login_events").select(
        "user_id",
        F.col("timestamp").alias("login_ts"),
        "impossible_travel_flag",
        "mfa_change_flag",
        "distance_from_prev_miles",
        "minutes_since_prev_login",
    )

    # Latest login event per user (within 2 hours of each transaction)
    joined = tx.alias("tx").join(
        logins.alias("lg"),
        on=(
            (F.col("tx.user_id") == F.col("lg.user_id"))
            & (F.col("lg.login_ts") >= F.col("tx.tx_ts") - F.expr("INTERVAL 2 HOURS"))
            & (F.col("lg.login_ts") <= F.col("tx.tx_ts"))
        ),
        how="left",
    )

    # Aggregate worst-case signals per transaction
    agg = joined.groupBy("tx.transaction_id").agg(
        F.first("tx.user_id").alias("user_id"),
        F.first("tx.tx_ts").alias("tx_ts"),
        F.first("tx.amount").alias("amount"),
        F.first("tx.transaction_type").alias("transaction_type"),
        F.first("tx.channel").alias("channel"),
        F.first("tx.ip_address").alias("ip_address"),
        F.max("tx.wire_risk_flag").alias("wire_risk_flag"),
        F.max("tx.account_takeover_flag").alias("account_takeover_flag"),
        F.max("tx.mfa_changed_recently").alias("mfa_changed_recently"),
        F.max("tx.ip_changed_recently").alias("ip_changed_recently"),
        F.max("lg.impossible_travel_flag").alias("impossible_travel_flag"),
        F.max("lg.mfa_change_flag").alias("login_mfa_flag"),
        F.max("lg.distance_from_prev_miles").alias("max_travel_miles"),
        F.min("lg.minutes_since_prev_login").alias("min_travel_minutes"),
    )

    # Weighted risk score (0.0 – 1.0)
    # Signals and weights:
    #   account_takeover_flag  = 0.50 (highest — MFA + IP + wire)
    #   wire_risk_flag         = 0.25 (wire > 10k + IP change)
    #   impossible_travel_flag = 0.20
    #   mfa_changed_recently   = 0.10
    #   ip_changed_recently    = 0.05
    scored = agg.withColumn(
        "raw_score",
        (
            F.when(F.col("account_takeover_flag") == True, 0.50).otherwise(0.0)
            + F.when(F.col("wire_risk_flag") == True, 0.25).otherwise(0.0)
            + F.when(F.col("impossible_travel_flag") == True, 0.20).otherwise(0.0)
            + F.when(F.col("mfa_changed_recently") == True, 0.10).otherwise(0.0)
            + F.when(F.col("ip_changed_recently") == True, 0.05).otherwise(0.0)
        ),
    ).withColumn(
        "risk_score",
        F.round(F.least(F.col("raw_score"), F.lit(1.0)), 3),
    ).withColumn(
        "risk_label",
        F.when(F.col("risk_score") >= 0.75, "RED")
        .when(F.col("risk_score") >= 0.40, "YELLOW")
        .otherwise("GREEN"),
    ).withColumn(
        "automated_action",
        F.when(F.col("risk_score") >= 0.75, "BLOCK")
        .when(F.col("risk_score") >= 0.40, "REVIEW")
        .otherwise("ALLOW"),
    ).withColumn(
        "scored_at", F.current_timestamp()
    ).drop("raw_score")

    return scored
