"""
Silver Transformation & Data Quality Pipeline (Jours 6 & 7)

Performs:
1. Data cleaning and standardization (column trimming, ISO date casting, documented imputations)
2. Strict deduplication (retaining latest ingestion_ts)
3. Quality & business validation rules (status, positive amounts/quantities, referential integrity)
4. Routing of clean data to data/silver/<entity>
5. Routing of rejected anomalies to data/silver/rejects/<entity> with explicit `reject_reason`
6. Comprehensive logging of rows read, written, and rejected per rule
"""

import argparse
import logging
from pathlib import Path
import sys
from typing import Dict, Optional
import yaml

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType

from src.quality.rules import (
    validate_customers,
    validate_order_items,
    validate_orders,
    validate_products,
)
from src.utils.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("silver_pipeline")


def load_config(config_path: str = "config/config.yaml") -> dict:
    """Load configuration with safe defaults."""
    cfg_file = Path(config_path)
    if cfg_file.exists():
        with open(cfg_file, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    return {
        "paths": {
            "bronze_data_dir": "data/bronze",
            "silver_data_dir": "data/silver",
        }
    }


def clean_customers(df_bronze: DataFrame) -> DataFrame:
    """Clean customers DataFrame."""
    return df_bronze \
        .withColumn("customer_id", F.trim(F.col("customer_id")).cast(StringType())) \
        .withColumn(
            "country",
            F.when(
                F.trim(F.col("country")).isNull() | (F.trim(F.col("country")) == ""),
                F.lit("UNKNOWN")
            ).otherwise(F.upper(F.trim(F.col("country"))))
        )


def clean_products(df_bronze: DataFrame) -> DataFrame:
    """Clean products DataFrame."""
    return df_bronze \
        .withColumn("product_id", F.trim(F.col("product_id")).cast(StringType())) \
        .withColumn(
            "product_name",
            F.when(
                F.trim(F.col("product_name")).isNull() | (F.trim(F.col("product_name")) == ""),
                F.lit("Unknown Product")
            ).otherwise(F.trim(F.col("product_name")))
        ) \
        .withColumn(
            "category",
            F.when(
                F.trim(F.col("category")).isNull() | (F.trim(F.col("category")) == ""),
                F.lit("Uncategorized")
            ).otherwise(F.trim(F.col("category")))
        )


def clean_orders(df_bronze: DataFrame) -> DataFrame:
    """Clean orders DataFrame."""
    return df_bronze \
        .withColumn("order_id", F.trim(F.col("order_id")).cast(StringType())) \
        .withColumn("customer_id", F.trim(F.col("customer_id")).cast(StringType())) \
        .withColumn("order_date_raw", F.trim(F.col("order_date"))) \
        .withColumn(
            "order_date",
            F.try_to_timestamp(F.trim(F.col("order_date")), F.lit("yyyy-MM-dd HH:mm:ss"))
        ) \
        .withColumn(
            "status",
            F.when(
                F.trim(F.col("status")).isNull() | (F.trim(F.col("status")) == ""),
                F.lit("PENDING")
            ).otherwise(F.upper(F.trim(F.col("status"))))
        ) \
        .withColumn("total_amount", F.round(F.col("total_amount").cast(DoubleType()), 2))


def clean_order_items(df_bronze: DataFrame) -> DataFrame:
    """Clean order_items DataFrame."""
    return df_bronze \
        .withColumn("order_id", F.trim(F.col("order_id")).cast(StringType())) \
        .withColumn("product_id", F.trim(F.col("product_id")).cast(StringType())) \
        .withColumn("quantity", F.col("quantity").cast(IntegerType())) \
        .withColumn("unit_price", F.round(F.col("unit_price").cast(DoubleType()), 2))


def log_rejects_breakdown(entity: str, df_rejects: DataFrame) -> Dict[str, int]:
    """Log counts of rejects grouped by reject_reason."""
    if df_rejects.count() == 0:
        return {}
    breakdown_rows = df_rejects.groupBy("reject_reason").count().collect()
    breakdown = {row["reject_reason"]: row["count"] for row in breakdown_rows}
    for reason, count in sorted(breakdown.items()):
        logger.info("  [%s] - Reason '%-30s': %d records", entity, reason, count)
    return breakdown


def run_silver_pipeline(
    spark: Optional[SparkSession] = None,
    config_path: str = "config/config.yaml",
) -> Dict[str, Dict]:
    """
    Run full Silver pipeline: cleaning, deduplication, quality rules, and quarantine.
    """
    config = load_config(config_path)
    bronze_dir = Path(config.get("paths", {}).get("bronze_data_dir", "data/bronze"))
    silver_dir = Path(config.get("paths", {}).get("silver_data_dir", "data/silver"))
    rejects_dir = silver_dir / "rejects"

    own_spark = False
    if spark is None:
        spark = get_spark_session(app_name="SilverQualityPipeline")
        own_spark = True

    metrics = {}
    logger.info("=== Starting Silver & Quality Pipeline (Jours 6 & 7) ===")
    logger.info("Bronze source directory : %s", bronze_dir)
    logger.info("Silver target directory : %s", silver_dir)
    logger.info("Rejects target directory: %s", rejects_dir)

    try:
        # 1. Customers
        df_bronze_customers = spark.read.parquet(str(bronze_dir / "customers"))
        read_customers = df_bronze_customers.count()
        df_clean_customers = clean_customers(df_bronze_customers)
        valid_customers, reject_customers = validate_customers(df_clean_customers)
        valid_customers.cache()

        written_customers = valid_customers.count()
        rejected_customers = reject_customers.count()

        valid_customers.write.mode("overwrite").parquet(str(silver_dir / "customers"))
        if rejected_customers > 0:
            reject_customers.write.mode("overwrite").parquet(str(rejects_dir / "customers"))
        logger.info("Entity: %-12s | Read: %-6d | Written: %-6d | Rejected: %-4d",
                    "customers", read_customers, written_customers, rejected_customers)
        cust_breakdown = log_rejects_breakdown("customers", reject_customers)

        metrics["customers"] = {
            "read": read_customers,
            "written": written_customers,
            "rejected": rejected_customers,
            "reasons": cust_breakdown,
        }

        # 2. Products
        df_bronze_products = spark.read.parquet(str(bronze_dir / "products"))
        read_products = df_bronze_products.count()
        df_clean_products = clean_products(df_bronze_products)
        valid_products, reject_products = validate_products(df_clean_products)
        valid_products.cache()

        written_products = valid_products.count()
        rejected_products = reject_products.count()

        valid_products.write.mode("overwrite").parquet(str(silver_dir / "products"))
        if rejected_products > 0:
            reject_products.write.mode("overwrite").parquet(str(rejects_dir / "products"))
        logger.info("Entity: %-12s | Read: %-6d | Written: %-6d | Rejected: %-4d",
                    "products", read_products, written_products, rejected_products)
        prod_breakdown = log_rejects_breakdown("products", reject_products)

        metrics["products"] = {
            "read": read_products,
            "written": written_products,
            "rejected": rejected_products,
            "reasons": prod_breakdown,
        }

        # 3. Orders (depends on valid_customers)
        df_bronze_orders = spark.read.parquet(str(bronze_dir / "orders"))
        read_orders = df_bronze_orders.count()
        df_clean_orders = clean_orders(df_bronze_orders)
        valid_orders, reject_orders = validate_orders(df_clean_orders, valid_customers)
        valid_orders.cache()

        written_orders = valid_orders.count()
        rejected_orders = reject_orders.count()

        valid_orders.write.mode("overwrite").parquet(str(silver_dir / "orders"))
        if rejected_orders > 0:
            reject_orders.write.mode("overwrite").parquet(str(rejects_dir / "orders"))
        logger.info("Entity: %-12s | Read: %-6d | Written: %-6d | Rejected: %-4d",
                    "orders", read_orders, written_orders, rejected_orders)
        order_breakdown = log_rejects_breakdown("orders", reject_orders)

        metrics["orders"] = {
            "read": read_orders,
            "written": written_orders,
            "rejected": rejected_orders,
            "reasons": order_breakdown,
        }

        # 4. Order Items (depends on valid_orders and valid_products)
        df_bronze_items = spark.read.parquet(str(bronze_dir / "order_items"))
        read_items = df_bronze_items.count()
        df_clean_items = clean_order_items(df_bronze_items)
        valid_items, reject_items = validate_order_items(df_clean_items, valid_orders, valid_products)

        written_items = valid_items.count()
        rejected_items = reject_items.count()

        valid_items.write.mode("overwrite").parquet(str(silver_dir / "order_items"))
        if rejected_items > 0:
            reject_items.write.mode("overwrite").parquet(str(rejects_dir / "order_items"))
        logger.info("Entity: %-12s | Read: %-6d | Written: %-6d | Rejected: %-4d",
                    "order_items", read_items, written_items, rejected_items)
        items_breakdown = log_rejects_breakdown("order_items", reject_items)

        metrics["order_items"] = {
            "read": read_items,
            "written": written_items,
            "rejected": rejected_items,
            "reasons": items_breakdown,
        }

        logger.info("=== Silver & Quality Pipeline Completed Successfully ===")
    finally:
        if own_spark:
            spark.stop()

    return metrics


def main():
    parser = argparse.ArgumentParser(description="Silver Pipeline with Quality Rules & Quarantine")
    parser.add_argument("--config", type=str, default="config/config.yaml", help="Path to config.yaml")
    args = parser.parse_args()

    run_silver_pipeline(config_path=args.config)


if __name__ == "__main__":
    main()
