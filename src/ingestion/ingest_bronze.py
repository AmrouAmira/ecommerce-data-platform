"""
Bronze Ingestion Pipeline (CSV -> Parquet)

Ingests raw CSV files with explicit PySpark schemas into Bronze Parquet layer:
- Ingests customers, products, orders, order_items
- Injects audit metadata: ingestion_ts, source_file
- Tracks and logs exact row metrics: rows read, rows written, rows rejected
- Preserves raw data fidelity without silent drops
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

from src.ingestion.schemas import SCHEMAS
from src.utils.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("ingest_bronze")

PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_id",
}


def load_config(config_path: str = "config/config.yaml") -> dict:
    """Load project configuration safely with fallback defaults."""
    cfg_file = Path(config_path)
    if cfg_file.exists():
        with open(cfg_file, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    return {
        "paths": {
            "raw_data_dir": "data/raw",
            "bronze_data_dir": "data/bronze",
        }
    }


def ingest_entity(
    spark: SparkSession,
    entity: str,
    raw_dir: Path,
    bronze_dir: Path,
    write_mode: str = "overwrite",
) -> Dict[str, int]:
    """
    Ingest a single CSV entity into Bronze Parquet with explicit schema and audit metadata.

    Returns:
        dict: Metrics containing 'read', 'written', and 'rejected' counts.
    """
    if entity not in SCHEMAS:
        raise ValueError(f"No schema defined for entity: '{entity}'. Available: {list(SCHEMAS.keys())}")

    csv_path = raw_dir / f"{entity}.csv"
    if not csv_path.exists():
        logger.error("Raw source CSV file not found for entity '%s' at: %s", entity, csv_path)
        raise FileNotFoundError(f"Raw source file not found: {csv_path}")

    schema = SCHEMAS[entity]
    pk_col = PRIMARY_KEYS.get(entity)

    # 1. Read CSV using explicit schema (no inferSchema)
    df_raw: DataFrame = spark.read \
        .format("csv") \
        .option("header", "true") \
        .option("mode", "PERMISSIVE") \
        .schema(schema) \
        .load(str(csv_path))

    rows_read = df_raw.count()

    # 2. Enrich with Bronze Medallion audit metadata
    df_bronze: DataFrame = df_raw \
        .withColumn("ingestion_ts", F.current_timestamp()) \
        .withColumn("source_file", F.input_file_name())

    # 3. Assess rejected/corrupted records (e.g., null primary key)
    if pk_col:
        rows_rejected = df_bronze.filter(F.col(pk_col).isNull()).count()
    else:
        rows_rejected = 0

    rows_written = rows_read - rows_rejected

    # 4. Write to Bronze Parquet destination
    output_path = bronze_dir / entity
    output_path.parent.mkdir(parents=True, exist_ok=True)

    df_to_write = df_bronze.filter(F.col(pk_col).isNotNull()) if pk_col else df_bronze
    df_to_write.write.mode(write_mode).parquet(str(output_path))

    # 5. Log metrics
    logger.info(
        "Entity: %-12s | Rows Read: %-6d | Rows Written: %-6d | Rows Rejected: %-4d | Output: %s",
        entity, rows_read, rows_written, rows_rejected, output_path
    )

    return {
        "read": rows_read,
        "written": rows_written,
        "rejected": rows_rejected,
    }


def run_bronze_ingestion(
    spark: Optional[SparkSession] = None,
    config_path: str = "config/config.yaml",
) -> Dict[str, Dict[str, int]]:
    """Run Bronze ingestion for all configured entities."""
    config = load_config(config_path)
    raw_dir = Path(config.get("paths", {}).get("raw_data_dir", "data/raw"))
    bronze_dir = Path(config.get("paths", {}).get("bronze_data_dir", "data/bronze"))

    own_spark = False
    if spark is None:
        spark = get_spark_session(app_name="BronzeIngestion")
        own_spark = True

    results = {}
    logger.info("=== Starting Bronze Ingestion Pipeline ===")
    logger.info("Source directory : %s", raw_dir)
    logger.info("Target directory : %s", bronze_dir)

    try:
        for entity in ["customers", "products", "orders", "order_items"]:
            results[entity] = ingest_entity(spark, entity, raw_dir, bronze_dir)
        logger.info("=== Bronze Ingestion Completed Successfully ===")
    finally:
        if own_spark:
            spark.stop()

    return results


def main():
    parser = argparse.ArgumentParser(description="Bronze Ingestion Pipeline (CSV -> Parquet)")
    parser.add_argument("--config", type=str, default="config/config.yaml", help="Path to config.yaml")
    args = parser.parse_args()

    run_bronze_ingestion(config_path=args.config)


if __name__ == "__main__":
    main()
