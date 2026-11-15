"""
End-to-End Batch Pipeline Runner (Jour 10)

Orchestrates the entire batch pipeline:
CSV Landing -> Bronze Parquet -> Silver (Cleaned + Rejects) -> Gold Datamarts -> Relational DB

Measures real execution times (via time.perf_counter) and displays a consolidated
operational report of rows read, written, and rejected.
"""

import argparse
import logging
from pathlib import Path
import sys
import time
from typing import Dict, List

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.ingest_bronze import run_bronze_ingestion
from src.transformations.silver import run_silver_pipeline
from src.transformations.gold import run_gold_pipeline
from src.loading.load_postgres import run_postgres_loading
from src.utils.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("run_pipeline")


def run_full_pipeline(
    config_path: str = "config/config.yaml",
    sqlite_fallback: str = "ecommerce.db",
) -> List[Dict]:
    """Execute all pipeline steps sequentially with real performance tracking."""
    total_start = time.perf_counter()
    summary_records = []

    logger.info("================================================================================")
    logger.info("           STARTING END-TO-END E-COMMERCE BATCH DATA PIPELINE                   ")
    logger.info("================================================================================")

    # Initialize shared SparkSession
    spark = get_spark_session(app_name="EcommerceBatchPipeline")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        # ----------------------------------------------------------------------
        # Stage 1: CSV Ingestion -> Bronze Parquet
        # ----------------------------------------------------------------------
        logger.info("\n>>> [STAGE 1/4] CSV Landing -> Bronze Ingestion")
        t0 = time.perf_counter()
        bronze_results = run_bronze_ingestion(spark=spark, config_path=config_path)
        bronze_duration = time.perf_counter() - t0

        bronze_read = sum(m["read"] for m in bronze_results.values())
        bronze_written = sum(m["written"] for m in bronze_results.values())
        bronze_rejected = sum(m["rejected"] for m in bronze_results.values())

        summary_records.append({
            "stage": "1. Bronze Ingestion",
            "entity": "All 4 Raw Entities",
            "read": bronze_read,
            "written": bronze_written,
            "rejected": bronze_rejected,
            "duration": bronze_duration,
        })

        # ----------------------------------------------------------------------
        # Stage 2: Bronze -> Silver (Cleaning, Deduplication & Quality Rules)
        # ----------------------------------------------------------------------
        logger.info("\n>>> [STAGE 2/4] Bronze -> Silver Transformation & Quality Quarantine")
        t0 = time.perf_counter()
        silver_results = run_silver_pipeline(spark=spark, config_path=config_path)
        silver_duration = time.perf_counter() - t0

        silver_read = sum(m["read"] for m in silver_results.values())
        silver_written = sum(m["written"] for m in silver_results.values())
        silver_rejected = sum(m["rejected"] for m in silver_results.values())

        summary_records.append({
            "stage": "2. Silver Quality",
            "entity": "Cleaned + Rejects",
            "read": silver_read,
            "written": silver_written,
            "rejected": silver_rejected,
            "duration": silver_duration,
        })

        # ----------------------------------------------------------------------
        # Stage 3: Silver -> Gold (Analytical Datamarts)
        # ----------------------------------------------------------------------
        logger.info("\n>>> [STAGE 3/4] Silver -> Gold Analytical Aggregations")
        t0 = time.perf_counter()
        gold_results = run_gold_pipeline(spark=spark, config_path=config_path)
        gold_duration = time.perf_counter() - t0

        gold_written = sum(m["rows"] for m in gold_results.values())

        summary_records.append({
            "stage": "3. Gold Datamarts",
            "entity": "Daily / Product / Status",
            "read": silver_written,
            "written": gold_written,
            "rejected": 0,
            "duration": gold_duration,
        })

    finally:
        spark.stop()

    # ----------------------------------------------------------------------
    # Stage 4: Gold Parquet -> Relational Database (PostgreSQL / SQLite)
    # ----------------------------------------------------------------------
    logger.info("\n>>> [STAGE 4/4] Gold Parquet -> Relational Serving Layer Loading")
    t0 = time.perf_counter()
    db_results = run_postgres_loading(
        gold_dir_str="data/gold",
        schema_path="sql/schema.sql",
        sqlite_fallback=sqlite_fallback,
    )
    db_duration = time.perf_counter() - t0

    db_written = sum(m["rows"] for m in db_results.values())
    summary_records.append({
        "stage": "4. Relational Load",
        "entity": "PostgreSQL / SQLite",
        "read": gold_written,
        "written": db_written,
        "rejected": 0,
        "duration": db_duration,
    })

    total_duration = time.perf_counter() - total_start

    # ----------------------------------------------------------------------
    # Final Executive Summary Table
    # ----------------------------------------------------------------------
    print("\n" + "=" * 90)
    print("                     E-COMMERCE DATA PLATFORM - BATCH EXECUTION REPORT")
    print("=" * 90)
    header = f"| {'Pipeline Stage':<22} | {'Scope / Entity':<24} | {'Read':>6} | {'Written':>7} | {'Rejected':>8} | {'Duration':>8} |"
    print(header)
    print("|" + "-" * 24 + "|" + "-" * 26 + "|" + "-" * 8 + "|" + "-" * 9 + "|" + "-" * 10 + "|" + "-" * 10 + "|")

    for rec in summary_records:
        line = (
            f"| {rec['stage']:<22} | {rec['entity']:<24} | "
            f"{rec['read']:>6d} | {rec['written']:>7d} | {rec['rejected']:>8d} | "
            f"{rec['duration']:>7.2f}s |"
        )
        print(line)

    print("=" * 90)
    print(f"  TOTAL END-TO-END PIPELINE DURATION : {total_duration:.2f} seconds")
    print("=" * 90 + "\n")

    return summary_records


def main():
    parser = argparse.ArgumentParser(description="End-to-End Batch Pipeline Runner")
    parser.add_argument("--config", type=str, default="config/config.yaml", help="Path to config.yaml")
    parser.add_argument("--sqlite", type=str, default="ecommerce.db", help="Path for SQLite fallback database")
    args = parser.parse_args()

    run_full_pipeline(config_path=args.config, sqlite_fallback=args.sqlite)


if __name__ == "__main__":
    main()

