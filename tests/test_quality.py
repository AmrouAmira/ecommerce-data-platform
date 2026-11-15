"""
Unit Tests for Quality Rules & Deduplication (Jour 10)

Covers:
- Deduplication rule (keeping latest ingestion_ts, rejecting older duplicates)
- Order validation rules (negative amount, invalid date, status, orphan customer)
- Order item validation rules (negative quantity, price, orphan FKs)
"""

from datetime import datetime, timedelta
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.quality.rules import (
    deduplicate_dataframe,
    validate_customers,
    validate_order_items,
    validate_orders,
    validate_products,
)
from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Session fixture for quality tests."""
    session = get_spark_session(app_name="PytestQualityRules", master="local[1]")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_deduplication_keeps_latest_record(spark: SparkSession):
    """Test deduplication keeps record with latest ingestion_ts and rejects older."""
    t_older = datetime(2026, 1, 1, 10, 0, 0)
    t_newer = datetime(2026, 1, 1, 12, 0, 0)

    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("val", StringType(), True),
        StructField("ingestion_ts", TimestampType(), False),
    ])

    data = [
        ("ORD-001", "old_val", t_older),
        ("ORD-001", "new_val", t_newer),
        ("ORD-002", "unique_val", t_older),
    ]

    df = spark.createDataFrame(data, schema)
    unique_df, duplicates_df = deduplicate_dataframe(df, ["order_id"])

    # Unique DataFrame assertions
    assert unique_df.count() == 2
    row_001 = unique_df.filter("order_id = 'ORD-001'").first()
    assert row_001["val"] == "new_val"
    assert row_001["ingestion_ts"] == t_newer

    # Duplicates assertions
    assert duplicates_df.count() == 1
    dup_row = duplicates_df.first()
    assert dup_row["order_id"] == "ORD-001"
    assert dup_row["val"] == "old_val"
    assert dup_row["reject_reason"] == "duplicate_record"


def test_orders_validation_rules(spark: SparkSession):
    """Test business rules on orders: invalid date, negative amount, invalid status, orphan customer."""
    t = datetime(2026, 1, 1, 10, 0, 0)

    cust_schema = StructType([
        StructField("customer_id", StringType(), False),
        StructField("country", StringType(), True),
    ])
    valid_customers = spark.createDataFrame([("CUST-1", "FR"), ("CUST-2", "DE")], cust_schema)

    order_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("order_date", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("ingestion_ts", TimestampType(), False),
    ])

    data = [
        ("ORD-OK", "CUST-1", t, "COMPLETED", 150.0, t),
        ("ORD-BAD-DATE", "CUST-1", None, "COMPLETED", 50.0, t),  # date parsing failed
        ("ORD-NEG-AMT", "CUST-2", t, "COMPLETED", -20.0, t),     # negative amount
        ("ORD-BAD-STATUS", "CUST-1", t, "UNKNOWN_STATUS", 80.0, t), # invalid status
        ("ORD-ORPHAN-CUST", "CUST-999", t, "PENDING", 100.0, t),  # orphan customer
    ]

    df_orders = spark.createDataFrame(data, order_schema)
    valid_orders, rejects = validate_orders(df_orders, valid_customers)

    assert valid_orders.count() == 1
    assert valid_orders.first()["order_id"] == "ORD-OK"

    assert rejects.count() == 4
    reasons = {r["order_id"]: r["reject_reason"] for r in rejects.collect()}
    assert reasons["ORD-BAD-DATE"] == "invalid_or_missing_order_date"
    assert reasons["ORD-NEG-AMT"] == "negative_or_zero_amount"
    assert reasons["ORD-BAD-STATUS"] == "invalid_order_status"
    assert reasons["ORD-ORPHAN-CUST"] == "orphan_customer_id"


def test_order_items_validation_rules(spark: SparkSession):
    """Test business rules on order items: negative quantity, negative unit price, orphan order/product."""
    t = datetime(2026, 1, 1, 10, 0, 0)

    valid_orders = spark.createDataFrame([("ORD-1",)], ["order_id"])
    valid_products = spark.createDataFrame([("PROD-1",), ("PROD-2",), ("PROD-3",)], ["product_id"])

    item_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("ingestion_ts", TimestampType(), False),
    ])

    data = [
        ("ORD-1", "PROD-1", 2, 25.0, t),         # Valid
        ("ORD-1", "PROD-1", 2, 25.0, t),         # Duplicate
        ("ORD-1", "PROD-2", 0, 15.0, t),         # Zero quantity
        ("ORD-1", "PROD-3", 3, -5.0, t),         # Negative price
        ("ORD-999", "PROD-1", 1, 30.0, t),       # Orphan order
        ("ORD-1", "PROD-999", 1, 30.0, t),       # Orphan product
    ]

    df_items = spark.createDataFrame(data, item_schema)
    valid_items, rejects = validate_order_items(df_items, valid_orders, valid_products)

    assert valid_items.count() == 1
    assert valid_items.first()["quantity"] == 2

    assert rejects.count() == 5
    reject_reasons = [r["reject_reason"] for r in rejects.collect()]
    assert "duplicate_record" in reject_reasons
    assert "negative_or_zero_quantity" in reject_reasons
    assert "negative_unit_price" in reject_reasons
    assert "orphan_order_id" in reject_reasons
    assert "orphan_product_id" in reject_reasons
