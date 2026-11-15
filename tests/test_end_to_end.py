"""
End-to-End Pipeline Integration Test (Jour 10)

Runs a complete execution on a minimal isolated dataset:
CSV Landing -> Bronze Parquet -> Silver (Cleaned + Rejects) -> Gold Datamarts -> Relational DB
"""

from pathlib import Path
import pytest
from pyspark.sql import SparkSession

from src.ingestion.generate_data import (
    generate_customers,
    generate_orders_and_items,
    generate_products,
    write_csv,
)
from src.ingestion.ingest_bronze import run_bronze_ingestion
from src.transformations.silver import run_silver_pipeline
from src.transformations.gold import run_gold_pipeline
from src.loading.load_postgres import run_postgres_loading
from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = get_spark_session(app_name="PytestEndToEnd", master="local[1]")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_end_to_end_pipeline(spark: SparkSession, tmp_path: Path):
    """Execute complete batch pipeline and assert end-to-end consistency."""
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    db_path = tmp_path / "test_ecommerce.db"

    # 1. Generate mini synthetic dataset
    customers = generate_customers(num_customers=10)
    products, prices = generate_products(num_products=5)
    orders, order_items, _ = generate_orders_and_items(
        num_orders=20,
        customers=customers,
        products=products,
        prices=prices,
        anomaly_rate=0.1,  # 10% anomalies
    )

    write_csv(customers, ["customer_id", "country"], raw_dir / "customers.csv")
    write_csv(products, ["product_id", "product_name", "category"], raw_dir / "products.csv")
    write_csv(orders, ["order_id", "customer_id", "order_date", "status", "total_amount"], raw_dir / "orders.csv")
    write_csv(order_items, ["order_id", "product_id", "quantity", "unit_price"], raw_dir / "order_items.csv")

    # Create dummy config
    test_config = {
        "paths": {
            "raw_data_dir": str(raw_dir),
            "bronze_data_dir": str(bronze_dir),
            "silver_data_dir": str(silver_dir),
            "gold_data_dir": str(gold_dir),
        }
    }
    config_file = tmp_path / "config.yaml"
    import yaml
    with open(config_file, "w") as f:
        yaml.dump(test_config, f)

    # 2. Bronze Ingestion
    bronze_metrics = run_bronze_ingestion(spark=spark, config_path=str(config_file))
    assert bronze_metrics["customers"]["written"] == 10
    assert bronze_metrics["products"]["written"] == 5
    assert bronze_metrics["orders"]["written"] >= 20

    # 3. Silver Cleaning & Quality
    silver_metrics = run_silver_pipeline(spark=spark, config_path=str(config_file))
    assert silver_metrics["customers"]["written"] == 10
    assert silver_metrics["products"]["written"] == 5
    assert silver_metrics["orders"]["written"] > 0
    assert (silver_dir / "customers").exists()
    assert (silver_dir / "orders").exists()

    # 4. Gold Datamarts
    gold_metrics = run_gold_pipeline(spark=spark, config_path=str(config_file))
    assert "gold_daily_sales" in gold_metrics
    assert "gold_product_performance" in gold_metrics
    assert "gold_order_status" in gold_metrics

    # Cross-mart revenue identity
    daily_rev = gold_metrics["gold_daily_sales"]["revenue"]
    prod_rev = gold_metrics["gold_product_performance"]["revenue"]
    assert abs(daily_rev - prod_rev) < 0.01

    # 5. Relational Load (SQLite test mode)
    db_metrics = run_postgres_loading(
        gold_dir_str=str(gold_dir),
        schema_path="sql/schema.sql",
        sqlite_fallback=str(db_path),
    )

    assert db_metrics["gold_daily_sales"]["verified"] is True
    assert db_metrics["gold_product_performance"]["verified"] is True
    assert db_metrics["gold_order_status"]["verified"] is True
    assert abs(db_metrics["gold_daily_sales"]["revenue"] - daily_rev) < 0.01

