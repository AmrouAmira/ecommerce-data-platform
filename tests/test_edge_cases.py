"""
Edge Cases and Robustness Unit Tests (Jour 16)

Tests handling of anomalous inputs and edge cases:
1. Missing CSV input files (clear error without silent crash)
2. Duplicates (deduplication keeping latest ingestion_ts, tagged with duplicate_record)
3. Invalid / out-of-bound dates (safe timestamp parsing and routing to rejects)
4. Inconsistent amounts (zero, negative, and order total != sum(items))
5. Malformed streaming / Kafka events (corrupt JSON, empty ID, unknown event_type)
"""

from datetime import datetime
from pathlib import Path
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.ingestion.ingest_bronze import ingest_entity
from src.quality.rules import (
    deduplicate_dataframe,
    validate_customers,
    validate_order_items,
    validate_order_total_consistency,
    validate_orders,
)
from src.streaming.consumer import EVENT_SCHEMA, process_event_stream
from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Session-scoped SparkSession for edge-case unit tests."""
    session = get_spark_session(app_name="TestEdgeCases")
    yield session
    session.stop()


# ----------------------------------------------------------------------
# 1. Missing CSV Input File
# ----------------------------------------------------------------------
def test_missing_csv_file_raises_clear_error(spark: SparkSession, tmp_path: Path):
    """Verify that a missing CSV raises FileNotFoundError with a clear message."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)
    bronze_dir = tmp_path / "bronze"

    with pytest.raises(FileNotFoundError) as exc_info:
        ingest_entity(spark, entity="orders", raw_dir=raw_dir, bronze_dir=bronze_dir)

    assert "Raw source file not found" in str(exc_info.value)
    assert "orders.csv" in str(exc_info.value)


# ----------------------------------------------------------------------
# 2. Duplicate Records Handling
# ----------------------------------------------------------------------
def test_duplicate_records_quarantined_with_reason(spark: SparkSession):
    """Verify deduplication keeps the latest record and flags older duplicates."""
    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("status", StringType(), True),
        StructField("ingestion_ts", TimestampType(), False),
    ])

    test_data = [
        ("ORD-001", "PENDING", datetime(2026, 11, 15, 10, 0, 0)),
        ("ORD-001", "COMPLETED", datetime(2026, 11, 15, 10, 5, 0)),  # Latest
        ("ORD-002", "SHIPPED", datetime(2026, 11, 15, 10, 0, 0)),
    ]

    df = spark.createDataFrame(test_data, schema=schema)
    unique_df, duplicates_df = deduplicate_dataframe(df, ["order_id"])

    # Unique DataFrame should contain 2 rows
    assert unique_df.count() == 2
    ord_1 = unique_df.filter(F.col("order_id") == "ORD-001").collect()[0]
    assert ord_1["status"] == "COMPLETED"

    # Duplicates DataFrame should contain 1 row with reject_reason='duplicate_record'
    duplicates = duplicates_df.collect()
    assert len(duplicates) == 1
    assert duplicates[0]["order_id"] == "ORD-001"
    assert duplicates[0]["status"] == "PENDING"
    assert duplicates[0]["reject_reason"] == "duplicate_record"


# ----------------------------------------------------------------------
# 3. Invalid Order Date Handling
# ----------------------------------------------------------------------
def test_invalid_dates_quarantined_with_reason(spark: SparkSession):
    """Verify that invalid or unparseable dates are routed to rejects."""
    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("order_date", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("ingestion_ts", TimestampType(), False),
    ])

    cust_schema = StructType([
        StructField("customer_id", StringType(), False),
    ])
    valid_customers = spark.createDataFrame([("CUST-001",)], schema=cust_schema)

    test_data = [
        # Valid date
        ("ORD-001", "CUST-001", datetime(2026, 6, 1, 12, 0, 0), "COMPLETED", 150.0, datetime(2026, 11, 15, 10, 0, 0)),
        # Invalid / parsed-to-null date
        ("ORD-002", "CUST-001", None, "COMPLETED", 200.0, datetime(2026, 11, 15, 10, 0, 0)),
    ]

    df_orders = spark.createDataFrame(test_data, schema=schema)
    valid_orders, reject_orders = validate_orders(df_orders, valid_customers)

    assert valid_orders.count() == 1
    assert valid_orders.collect()[0]["order_id"] == "ORD-001"

    rejects = reject_orders.collect()
    assert len(rejects) == 1
    assert rejects[0]["order_id"] == "ORD-002"
    assert rejects[0]["reject_reason"] == "invalid_or_missing_order_date"


# ----------------------------------------------------------------------
# 4. Inconsistent Amounts Handling (Zero, Negative, Total != Sum of Items)
# ----------------------------------------------------------------------
def test_negative_or_zero_amounts_quarantined(spark: SparkSession):
    """Verify zero and negative amounts in orders and order_items are quarantined."""
    orders_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("order_date", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("ingestion_ts", TimestampType(), False),
    ])

    valid_customers = spark.createDataFrame([("CUST-001",)], ["customer_id"])

    orders_data = [
        ("ORD-001", "CUST-001", datetime(2026, 6, 1), "COMPLETED", 100.0, datetime(2026, 11, 15)),
        ("ORD-002", "CUST-001", datetime(2026, 6, 1), "COMPLETED", 0.0, datetime(2026, 11, 15)),    # Zero
        ("ORD-003", "CUST-001", datetime(2026, 6, 1), "COMPLETED", -45.5, datetime(2026, 11, 15)),  # Negative
    ]
    df_orders = spark.createDataFrame(orders_data, schema=orders_schema)
    valid_orders, reject_orders = validate_orders(df_orders, valid_customers)

    assert valid_orders.count() == 1
    reject_reasons = [r["reject_reason"] for r in reject_orders.collect()]
    assert reject_reasons == ["negative_or_zero_amount", "negative_or_zero_amount"]


def test_order_total_vs_items_sum_consistency(spark: SparkSession):
    """Verify that orders where total_amount != sum(items) are flagged."""
    orders_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("total_amount", DoubleType(), True),
    ])
    items_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
    ])

    # ORD-001: total 100.0 == (2 * 50.0) -> Consistent
    # ORD-002: total 150.0 != (1 * 50.0) = 50.0 -> Inconsistent
    orders_data = [("ORD-001", 100.0), ("ORD-002", 150.0)]
    items_data = [
        ("ORD-001", "P-1", 2, 50.0),
        ("ORD-002", "P-2", 1, 50.0),
    ]

    df_orders = spark.createDataFrame(orders_data, schema=orders_schema)
    df_items = spark.createDataFrame(items_data, schema=items_schema)

    valid_orders, inconsistent_orders = validate_order_total_consistency(df_orders, df_items, tolerance=0.01)

    assert valid_orders.count() == 1
    assert valid_orders.collect()[0]["order_id"] == "ORD-001"

    inconsistent = inconsistent_orders.collect()
    assert len(inconsistent) == 1
    assert inconsistent[0]["order_id"] == "ORD-002"
    assert inconsistent[0]["reject_reason"] == "inconsistent_order_total"


# ----------------------------------------------------------------------
# 5. Malformed Streaming / Kafka Events
# ----------------------------------------------------------------------
def test_malformed_streaming_events_filtered_out(spark: SparkSession):
    """Verify that corrupt JSON, empty event_id, unknown event_type, and bad timestamps are filtered."""
    test_data = [
        # 1. Valid event
        ("EVT-001", "2026-11-15 10:00:00", "purchase", "PROD-001", "CUST_HASH_1"),
        # 2. Corrupt/empty event_id
        ("", "2026-11-15 10:00:00", "purchase", "PROD-002", "CUST_HASH_2"),
        # 3. Invalid/unknown event_type
        ("EVT-003", "2026-11-15 10:00:00", "UNKNOWN_ACTION", "PROD-003", "CUST_HASH_3"),
        # 4. Malformed date format
        ("EVT-004", "NOT_A_DATE", "view", "PROD-004", "CUST_HASH_4"),
        # 5. Null event_id
        (None, "2026-11-15 10:00:00", "view", "PROD-005", "CUST_HASH_5"),
    ]

    df_raw = spark.createDataFrame(test_data, schema=EVENT_SCHEMA)
    df_valid = process_event_stream(df_raw, is_kafka=False)

    valid_rows = df_valid.collect()
    assert len(valid_rows) == 1
    assert valid_rows[0]["event_id"] == "EVT-001"
    assert valid_rows[0]["event_type"] == "purchase"
