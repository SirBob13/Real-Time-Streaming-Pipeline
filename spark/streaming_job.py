"""
Spark Structured Streaming job.

Reads raw e-commerce events from a Kafka topic and runs three
concurrent streaming queries against the same source:

  1. raw_events          -> append every event as-is (audit trail)
  2. revenue_by_minute    -> tumbling 1-min window: orders + revenue
  3. activity_by_category -> tumbling 1-min window: event counts per category

All three are upserted into Postgres via foreachBatch + psycopg2,
since structured streaming has no native JDBC sink.
"""

import os

import psycopg2
import psycopg2.extras
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, sum as _sum, count as _count, window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "ecommerce_events")

PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "ecommerce")
PG_USER = os.environ.get("POSTGRES_USER", "analytics")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "analytics")

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("product_id", StringType()),
    StructField("category", StringType()),
    StructField("price", DoubleType()),
    StructField("quantity", IntegerType()),
    StructField("event_timestamp", TimestampType()),
])


def pg_connection():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )


def write_raw_events(batch_df, batch_id):
    rows = batch_df.select(
        "event_id", "event_type", "user_id", "product_id",
        "category", "price", "quantity", "event_timestamp",
    ).collect()
    if not rows:
        return

    conn = pg_connection()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO raw_events
                    (event_id, event_type, user_id, product_id, category,
                     price, quantity, event_timestamp)
                VALUES %s
                ON CONFLICT (event_id) DO NOTHING
                """,
                [(r.event_id, r.event_type, r.user_id, r.product_id, r.category,
                  r.price, r.quantity, r.event_timestamp) for r in rows],
            )
        conn.commit()
        print(f"[spark] batch {batch_id}: wrote {len(rows)} raw events")
    finally:
        conn.close()


def write_revenue_by_minute(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    conn = pg_connection()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO revenue_by_minute
                    (window_start, window_end, total_orders, total_revenue)
                VALUES %s
                ON CONFLICT (window_start, window_end)
                DO UPDATE SET
                    total_orders = EXCLUDED.total_orders,
                    total_revenue = EXCLUDED.total_revenue,
                    updated_at = now()
                """,
                [(r["window"]["start"], r["window"]["end"],
                  r["total_orders"], float(r["total_revenue"])) for r in rows],
            )
        conn.commit()
        print(f"[spark] batch {batch_id}: upserted {len(rows)} revenue windows")
    finally:
        conn.close()


def write_activity_by_category(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    conn = pg_connection()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO activity_by_category
                    (window_start, window_end, category, event_type, event_count)
                VALUES %s
                ON CONFLICT (window_start, window_end, category, event_type)
                DO UPDATE SET
                    event_count = EXCLUDED.event_count,
                    updated_at = now()
                """,
                [(r["window"]["start"], r["window"]["end"], r["category"],
                  r["event_type"], r["event_count"]) for r in rows],
            )
        conn.commit()
        print(f"[spark] batch {batch_id}: upserted {len(rows)} category windows")
    finally:
        conn.close()


def main():
    spark = (
        SparkSession.builder
        .appName("EcommerceStreamingPipeline")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    events = (
        raw.select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withWatermark("event_timestamp", "1 minute")
    )

    # --- Query 1: raw event audit trail ---
    raw_query = (
        events.writeStream
        .foreachBatch(write_raw_events)
        .outputMode("append")
        .option("checkpointLocation", "/tmp/checkpoints/raw_events")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # --- Query 2: revenue + order count per 1-minute window ---
    orders_only = events.filter(col("event_type") == "order_placed")
    revenue_agg = (
        orders_only
        .groupBy(window(col("event_timestamp"), "1 minute"))
        .agg(
            _count("*").alias("total_orders"),
            _sum(col("price") * col("quantity")).alias("total_revenue"),
        )
    )
    revenue_query = (
        revenue_agg.writeStream
        .foreachBatch(write_revenue_by_minute)
        .outputMode("update")
        .option("checkpointLocation", "/tmp/checkpoints/revenue_by_minute")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # --- Query 3: click/order activity per category per 1-minute window ---
    category_agg = (
        events
        .groupBy(window(col("event_timestamp"), "1 minute"), col("category"), col("event_type"))
        .agg(_count("*").alias("event_count"))
    )
    category_query = (
        category_agg.writeStream
        .foreachBatch(write_activity_by_category)
        .outputMode("update")
        .option("checkpointLocation", "/tmp/checkpoints/activity_by_category")
        .trigger(processingTime="10 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
