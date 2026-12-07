"""
Unit Tests for Streaming Producer and Consumer (Jour 14 & 15)
"""

from datetime import datetime
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

import json
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from src.streaming.consumer import (
    EVENT_SCHEMA,
    VALID_EVENT_TYPES,
    aggregate_by_window,
    enrich_with_product_catalog,
    process_event_stream,
)
from src.streaming.producer import generate_single_event


def test_producer_event_generation():
    """Verify that generated events contain expected keys and format."""
    payload_str, is_anomaly, anomaly_type = generate_single_event(
        event_seq=1,
        anomaly_rate=0.0,
    )
    assert not is_anomaly
    assert anomaly_type is None
    event = json.loads(payload_str)
    assert "event_id" in event
    assert "event_time" in event
    assert "event_type" in event
    assert "product_id" in event
    assert "customer_id_anonymized" in event
    assert event["event_type"] in VALID_EVENT_TYPES


def test_producer_anomaly_injection():
    """Verify that injected anomalies produce invalid fields or malformed JSON."""
    anomaly_found = False
    for i in range(1, 100):
        payload_str, is_anomaly, anomaly_type = generate_single_event(
            event_seq=i,
            anomaly_rate=1.0,  # 100% anomaly injection
        )
        if is_anomaly:
            anomaly_found = True
            break
    assert anomaly_found, "Anomaly injection should flag at least one anomaly"


def test_consumer_filter_invalid_events(spark: SparkSession):
    """Verify that process_event_stream discards corrupted rows."""
    test_data = [
        # Valid row 1
        ("evt_1", "2026-11-15 10:00:00", "view", "PROD_001", "CUST_001"),
        # Valid row 2
        ("evt_2", "2026-11-15 10:00:30", "purchase", "PROD_002", "CUST_002"),
        # Invalid event_id (empty)
        ("", "2026-11-15 10:01:00", "view", "PROD_003", "CUST_003"),
        # Invalid event_time (unparseable)
        ("evt_4", "BAD_DATE_FORMAT", "view", "PROD_004", "CUST_004"),
        # Invalid event_type
        ("evt_5", "2026-11-15 10:02:00", "corrupted_action", "PROD_005", "CUST_005"),
    ]

    df_raw = spark.createDataFrame(test_data, schema=EVENT_SCHEMA)
    df_valid = process_event_stream(df_raw, is_kafka=False)

    valid_rows = df_valid.collect()
    assert len(valid_rows) == 2
    valid_ids = [r["event_id"] for r in valid_rows]
    assert "evt_1" in valid_ids
    assert "evt_2" in valid_ids
    assert "evt_4" not in valid_ids
    assert "evt_5" not in valid_ids


def test_consumer_aggregation_batch(spark: SparkSession):
    """Verify tumbling window aggregation logic."""
    test_data = [
        ("evt_1", "2026-11-15 10:00:10", "view", "PROD_001", "CUST_001"),
        ("evt_2", "2026-11-15 10:00:20", "view", "PROD_002", "CUST_002"),
        ("evt_3", "2026-11-15 10:00:30", "purchase", "PROD_003", "CUST_003"),
        ("evt_4", "2026-11-15 10:05:10", "view", "PROD_004", "CUST_004"),
    ]

    df_raw = spark.createDataFrame(test_data, schema=EVENT_SCHEMA)
    df_valid = process_event_stream(df_raw, is_kafka=False)
    df_agg = aggregate_by_window(df_valid)

    results = df_agg.collect()
    assert len(results) == 3

    # Check 10:00:00 window counts
    view_10_00 = [r for r in results if r["event_type"] == "view" and str(r["window_start"]).startswith("2026-11-15 10:00:00")]
    assert len(view_10_00) == 1
    assert view_10_00[0]["event_count"] == 2


def test_stream_static_product_enrichment(spark: SparkSession):
    """Verify stream-static join enriches events with product catalog details."""
    products_schema = StructType([
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
    ])
    products_data = [
        ("PROD_001", "Smartphone X", "Electronics"),
        ("PROD_002", "Running Shoes", "Sports"),
    ]
    df_products = spark.createDataFrame(products_data, schema=products_schema)

    events_data = [
        ("evt_1", "2026-11-15 10:00:10", "view", "PROD_001", "CUST_001"),
        ("evt_2", "2026-11-15 10:00:20", "purchase", "PROD_UNKNOWN", "CUST_002"),
    ]
    df_raw = spark.createDataFrame(events_data, schema=EVENT_SCHEMA)
    df_valid = process_event_stream(df_raw, is_kafka=False)
    df_enriched = enrich_with_product_catalog(df_valid, df_products)

    enriched_rows = df_enriched.collect()
    assert len(enriched_rows) == 2
    row_prod1 = [r for r in enriched_rows if r["product_id"] == "PROD_001"][0]
    assert row_prod1["category"] == "Electronics"
    assert row_prod1["product_name"] == "Smartphone X"

    row_unknown = [r for r in enriched_rows if r["product_id"] == "PROD_UNKNOWN"][0]
    assert row_unknown["category"] == "Uncategorized"

