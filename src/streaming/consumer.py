"""
Spark Structured Streaming Consumer Module (Jour 15)

Consumes e-commerce user activity events:
1. Reads from Kafka topic 'stream_events' or from simulated stream directory
2. Applies strict explicit JSON schema (no type inference)
3. Discards and tracks invalid/corrupt events
4. Computes sliding/tumbling windowed aggregations (events by type per 1-minute window)
5. Writes streaming output to Parquet sink with checkpointing for fault-tolerance
"""

import argparse
import logging
from pathlib import Path
import sys
from typing import Dict, Optional

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.utils.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("stream_consumer")

VALID_EVENT_TYPES = ["view", "add_to_cart", "purchase", "search", "remove_from_cart"]

# Explicit JSON Schema for stream events (fields nullable to allow safe capture of malformed payloads)
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("customer_id_anonymized", StringType(), True),
])


def process_event_stream(
    df_raw_stream: DataFrame,
    is_kafka: bool = False,
) -> DataFrame:
    """
    Parse JSON payload, filter out invalid/corrupted records, and format timestamps.
    """
    if is_kafka:
        df_parsed = df_raw_stream \
            .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data")) \
            .select("data.*")
    else:
        df_parsed = df_raw_stream.select(
            "event_id", "event_time", "event_type", "product_id", "customer_id_anonymized"
        )

    # Convert event_time to ISO timestamp
    df_with_ts = df_parsed.withColumn(
        "timestamp",
        F.try_to_timestamp(F.col("event_time"), F.lit("yyyy-MM-dd HH:mm:ss"))
    )

    # Filter valid events (event_id not null, valid event_type, valid timestamp)
    df_valid = df_with_ts.filter(
        F.col("event_id").isNotNull() &
        (F.trim(F.col("event_id")) != "") &
        F.col("timestamp").isNotNull() &
        F.col("event_type").isin(VALID_EVENT_TYPES)
    )

    return df_valid


def enrich_with_product_catalog(
    df_stream: DataFrame,
    df_products: Optional[DataFrame] = None,
) -> DataFrame:
    """
    Perform a Stream-Static join between stream events and static product catalog.
    Enriches events with 'product_name' and 'category'.
    """
    if df_products is None:
        return df_stream.withColumn("product_name", F.lit("Unknown Product")) \
                        .withColumn("category", F.lit("General"))

    static_cat = df_products.select(
        F.col("product_id"),
        F.col("product_name"),
        F.col("category"),
    )

    df_enriched = df_stream.join(static_cat, on="product_id", how="left") \
        .withColumn(
            "category",
            F.when(F.col("category").isNull() | (F.trim(F.col("category")) == ""), F.lit("Uncategorized"))
             .otherwise(F.col("category"))
        ) \
        .withColumn(
            "product_name",
            F.when(F.col("product_name").isNull() | (F.trim(F.col("product_name")) == ""), F.lit("Unknown Product"))
             .otherwise(F.col("product_name"))
        )

    return df_enriched


def aggregate_by_window(df_valid: DataFrame, include_category: bool = True) -> DataFrame:
    """
    Aggregate events within a 1-minute tumbling window with a 2-minute watermark.
    Groups by window, event_type, and optionally category.
    """
    has_cat = include_category and ("category" in df_valid.columns)
    group_cols = [F.window(F.col("timestamp"), "1 minute"), F.col("event_type")]
    if has_cat:
        group_cols.append(F.col("category"))

    df_windowed = df_valid \
        .withWatermark("timestamp", "2 minutes") \
        .groupBy(*group_cols) \
        .count()

    select_cols = [
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("event_type"),
    ]
    if has_cat:
        select_cols.append(F.col("category"))
    select_cols.append(F.col("count").alias("event_count"))

    return df_windowed.select(*select_cols)


def run_streaming_pipeline(
    spark: Optional[SparkSession] = None,
    kafka_servers: Optional[str] = None,
    topic: str = "stream_events",
    simulate_dir: str = "data/streaming/events_raw",
    output_dir: str = "data/streaming/events_aggregated",
    checkpoint_dir: str = "data/streaming/checkpoints",
    trigger_once: bool = False,
) -> None:
    """Run Spark Structured Streaming pipeline reading Kafka or simulation files."""
    own_spark = False
    if spark is None:
        spark = get_spark_session(app_name="SparkStructuredStreaming")
        own_spark = True

    out_path = Path(output_dir)
    chk_path = Path(checkpoint_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    chk_path.mkdir(parents=True, exist_ok=True)

    is_kafka = bool(kafka_servers)
    logger.info("=== Initializing Spark Structured Streaming Pipeline (Jour 15) ===")

    if is_kafka:
        logger.info("Connecting to Kafka topic '%s' at: %s...", topic, kafka_servers)
        raw_stream = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "earliest") \
            .load()
    else:
        sim_path = Path(simulate_dir)
        sim_path.mkdir(parents=True, exist_ok=True)
        logger.info("Reading streaming input from directory: %s...", sim_path)
        raw_stream = spark.readStream \
            .schema(EVENT_SCHEMA) \
            .option("maxFilesPerTrigger", 1) \
            .json(str(sim_path))

    # Load static product catalog for Stream-Static join (SF-04)
    products_path = Path("data/silver/products")
    if not products_path.exists() or not list(products_path.glob("*.parquet")):
        products_path = Path("data/bronze/products")

    df_products_static = None
    if products_path.exists() and list(products_path.glob("*.parquet")):
        logger.info("Loading static product catalog for Stream-Static join from: %s", products_path)
        df_products_static = spark.read.parquet(str(products_path))

    df_valid = process_event_stream(raw_stream, is_kafka=is_kafka)
    df_enriched = enrich_with_product_catalog(df_valid, df_products_static)
    df_aggregated = aggregate_by_window(df_enriched, include_category=True)

    # Sink configuration
    logger.info("Writing streaming aggregations to: %s (Checkpoints: %s)", out_path, chk_path)
    writer = df_aggregated.writeStream \
        .format("parquet") \
        .outputMode("append") \
        .option("path", str(out_path)) \
        .option("checkpointLocation", str(chk_path))

    if trigger_once:
        logger.info("Triggering micro-batch stream execution (availableNow=True)...")
        query = writer.trigger(availableNow=True).start()
    else:
        logger.info("Starting continuous streaming query (5-second trigger interval)...")
        query = writer.trigger(processingTime="5 seconds").start()

    query.awaitTermination(timeout=30 if trigger_once else None)
    logger.info("Streaming query execution completed successfully.")

    if own_spark:
        spark.stop()


def verify_streaming_results(
    spark: Optional[SparkSession] = None,
    output_dir: str = "data/streaming/events_aggregated",
) -> int:
    """Read back aggregated streaming Parquet sink and print summary table."""
    own_spark = False
    if spark is None:
        spark = get_spark_session(app_name="VerifyStreaming")
        own_spark = True

    out_path = Path(output_dir)
    if not out_path.exists() or not list(out_path.glob("*.parquet")):
        logger.warning("No aggregated Parquet files found in %s", out_path)
        return 0

    df_results = spark.read.parquet(str(out_path))
    row_count = df_results.count()
    logger.info("=== Streaming Aggregated Results Verification ===")
    logger.info("Total windowed aggregation records found: %d", row_count)
    df_results.orderBy("window_start", "event_type").show(truncate=False)

    if own_spark:
        spark.stop()

    return row_count


def main():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Consumer")
    parser.add_argument("--kafka-servers", type=str, default=None, help="Kafka bootstrap servers")
    parser.add_argument("--topic", type=str, default="stream_events", help="Kafka topic")
    parser.add_argument("--simulate-dir", type=str, default="data/streaming/events_raw", help="Dir for simulated stream")
    parser.add_argument("--output-dir", type=str, default="data/streaming/events_aggregated", help="Sink directory")
    parser.add_argument("--checkpoint-dir", type=str, default="data/streaming/checkpoints", help="Checkpoint directory")
    parser.add_argument("--verify-only", action="store_true", help="Only verify existing aggregated output")
    parser.add_argument("--trigger-once", action="store_true", help="Execute available micro-batches once and stop")
    args = parser.parse_args()

    if args.verify_only:
        verify_streaming_results(output_dir=args.output_dir)
    else:
        run_streaming_pipeline(
            kafka_servers=args.kafka_servers,
            topic=args.topic,
            simulate_dir=args.simulate_dir,
            output_dir=args.output_dir,
            checkpoint_dir=args.checkpoint_dir,
            trigger_once=args.trigger_once,
        )
        verify_streaming_results(output_dir=args.output_dir)


if __name__ == "__main__":
    main()
