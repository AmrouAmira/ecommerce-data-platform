"""
Silver Transformation & Cleaning Module (Jour 6)

Reads Bronze Parquet layer, standardizes columns and types, and applies documented
missing value policies:
- Normalizes column names (snake_case) and trims string fields
- Standardizes timestamps to ISO format (yyyy-MM-dd HH:mm:ss)
- Imputes missing values based on documented domain policies:
    * customers.country -> 'UNKNOWN'
    * products.category -> 'Uncategorized'
    * products.product_name -> 'Unknown Product'
    * orders.status -> 'PENDING'
    * order_items.quantity, unit_price -> strictly required (no silent imputation)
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

from src.utils.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("silver_cleaning")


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
    """
    Clean customers DataFrame:
    - Trim strings
    - Impute null/empty country with 'UNKNOWN'
    """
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
    """
    Clean products DataFrame:
    - Trim strings
    - Impute null/empty category with 'Uncategorized'
    - Impute null/empty product_name with 'Unknown Product'
    """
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
    """
    Clean orders DataFrame:
    - Trim strings
    - Standardize order_date into ISO timestamp (yyyy-MM-dd HH:mm:ss)
    - Preserve order_date_raw for validation/quarantine in Day 7
    - Impute null/empty status with 'PENDING'
    - Cast total_amount to Double rounded to 2 decimals
    """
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
    """
    Clean order_items DataFrame:
    - Trim strings
    - Cast quantity to Integer and unit_price to Double rounded to 2 decimals
    - Strict missing values: no imputation (handled by quality rules in Day 7)
    """
    return df_bronze \
        .withColumn("order_id", F.trim(F.col("order_id")).cast(StringType())) \
        .withColumn("product_id", F.trim(F.col("product_id")).cast(StringType())) \
        .withColumn("quantity", F.col("quantity").cast(IntegerType())) \
        .withColumn("unit_price", F.round(F.col("unit_price").cast(DoubleType()), 2))


CLEANING_FUNCTIONS = {
    "customers": clean_customers,
    "products": clean_products,
    "orders": clean_orders,
    "order_items": clean_order_items,
}


def run_silver_cleaning(
    spark: Optional[SparkSession] = None,
    config_path: str = "config/config.yaml",
) -> Dict[str, Dict[str, int]]:
    """Execute Silver cleaning transformations on all Bronze tables."""
    config = load_config(config_path)
    bronze_dir = Path(config.get("paths", {}).get("bronze_data_dir", "data/bronze"))
    silver_dir = Path(config.get("paths", {}).get("silver_data_dir", "data/silver"))

    own_spark = False
    if spark is None:
        spark = get_spark_session(app_name="SilverCleaning")
        own_spark = True

    metrics = {}
    logger.info("=== Starting Silver Cleaning (Jour 6) ===")
    logger.info("Bronze source directory : %s", bronze_dir)
    logger.info("Silver target directory : %s", silver_dir)

    try:
        for entity, clean_fn in CLEANING_FUNCTIONS.items():
            bronze_path = bronze_dir / entity
            if not bronze_path.exists():
                logger.warning("Bronze table not found for entity '%s' at %s, skipping.", entity, bronze_path)
                continue

            df_bronze = spark.read.parquet(str(bronze_path))
            rows_read = df_bronze.count()

            df_silver_clean = clean_fn(df_bronze)
            rows_cleaned = df_silver_clean.count()

            output_path = silver_dir / entity
            output_path.parent.mkdir(parents=True, exist_ok=True)
            df_silver_clean.write.mode("overwrite").parquet(str(output_path))

            metrics[entity] = {
                "read": rows_read,
                "written": rows_cleaned,
            }

            logger.info(
                "Entity: %-12s | Rows Read: %-6d | Rows Written: %-6d | Target: %s",
                entity, rows_read, rows_cleaned, output_path
            )

        logger.info("=== Silver Cleaning Completed Successfully ===")
    finally:
        if own_spark:
            spark.stop()

    return metrics


def main():
    parser = argparse.ArgumentParser(description="Silver Transformation & Cleaning")
    parser.add_argument("--config", type=str, default="config/config.yaml", help="Path to config.yaml")
    args = parser.parse_args()

    run_silver_cleaning(config_path=args.config)


if __name__ == "__main__":
    main()
