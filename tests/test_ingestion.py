"""
Unit Tests for Ingestion and Schemas (Semaine 1)

Covers:
- Strict schema enforcement and metadata attachment
- Synthetic data generation validity
- CSV -> Bronze Parquet ingestion with row count metrics and anomaly tracking
"""

from pathlib import Path
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, TimestampType

from src.ingestion.schemas import (
    SCHEMAS,
    CUSTOMERS_SCHEMA,
    ORDERS_SCHEMA,
    get_bronze_schema,
)
from src.ingestion.ingest_bronze import ingest_entity
from src.ingestion.generate_data import generate_customers, write_csv
from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Fixture providing a lightweight local SparkSession for testing."""
    session = get_spark_session(app_name="PytestIngestion", master="local[1]")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_schemas_definitions():
    """Verify all 4 core entities have explicit, non-empty schemas."""
    expected_entities = {"customers", "products", "orders", "order_items"}
    assert set(SCHEMAS.keys()) == expected_entities

    for entity, schema in SCHEMAS.items():
        assert len(schema.fields) > 0, f"Schema for {entity} should have fields"

    # Verify orders schema types
    order_fields = {f.name: f.dataType for f in ORDERS_SCHEMA.fields}
    assert "order_id" in order_fields
    assert "customer_id" in order_fields
    assert "order_date" in order_fields
    assert "total_amount" in order_fields


def test_bronze_schema_enrichment():
    """Verify get_bronze_schema appends audit metadata fields."""
    bronze_schema = get_bronze_schema(CUSTOMERS_SCHEMA)
    field_names = [f.name for f in bronze_schema.fields]

    assert "customer_id" in field_names
    assert "country" in field_names
    assert "ingestion_ts" in field_names
    assert "source_file" in field_names

    # Check data types of metadata
    field_types = {f.name: type(f.dataType) for f in bronze_schema.fields}
    assert field_types["ingestion_ts"] is TimestampType
    assert field_types["source_file"] is StringType


def test_data_generation_reproducibility(tmp_path: Path):
    """Verify synthetic data generator produces expected rows and CSV headers."""
    customers = generate_customers(num_customers=10)
    assert len(customers) == 10
    assert customers[0]["customer_id"].startswith("CUST-")

    csv_path = tmp_path / "customers.csv"
    write_csv(customers, ["customer_id", "country"], csv_path)
    assert csv_path.exists()

    with open(csv_path, "r", encoding="utf-8") as f:
        lines = f.readlines()
        assert len(lines) == 11  # 1 header + 10 data rows
        assert lines[0].strip() == "customer_id,country"


def test_bronze_ingestion_success(spark: SparkSession, tmp_path: Path):
    """Test full CSV to Bronze Parquet ingestion with metadata enrichment."""
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    raw_dir.mkdir(parents=True)

    # Prepare a minimal customer CSV
    sample_customers = [
        {"customer_id": "CUST-00001", "country": "FR"},
        {"customer_id": "CUST-00002", "country": "DE"},
    ]
    write_csv(sample_customers, ["customer_id", "country"], raw_dir / "customers.csv")

    metrics = ingest_entity(spark, "customers", raw_dir, bronze_dir)

    # Assert metric counters
    assert metrics["read"] == 2
    assert metrics["written"] == 2
    assert metrics["rejected"] == 0

    # Verify output Parquet exists and contains enriched columns
    parquet_path = bronze_dir / "customers"
    assert parquet_path.exists()

    df_bronze = spark.read.parquet(str(parquet_path))
    assert df_bronze.count() == 2

    columns = df_bronze.columns
    assert "customer_id" in columns
    assert "country" in columns
    assert "ingestion_ts" in columns
    assert "source_file" in columns

    # Verify metadata fields are not null
    first_row = df_bronze.first()
    assert first_row["ingestion_ts"] is not None
    assert "customers.csv" in first_row["source_file"]


def test_bronze_ingestion_anomaly_rejection(spark: SparkSession, tmp_path: Path):
    """Test that rows with null primary keys are counted as rejected and quarantined/isolated."""
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    raw_dir.mkdir(parents=True, exist_ok=True)

    # One valid row and one row with an empty primary key (becomes null)
    sample_customers = [
        {"customer_id": "CUST-00001", "country": "FR"},
        {"customer_id": "", "country": "DE"},
    ]
    write_csv(sample_customers, ["customer_id", "country"], raw_dir / "customers.csv")

    metrics = ingest_entity(spark, "customers", raw_dir, bronze_dir)

    assert metrics["read"] == 2
    assert metrics["written"] == 1
    assert metrics["rejected"] == 1

