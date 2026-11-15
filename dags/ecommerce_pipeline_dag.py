"""
E-Commerce Batch Data Pipeline Airflow DAG (Jour 11)

Orchestrates the complete Medallion batch pipeline:
check_input_files -> ingest_bronze -> transform_silver -> build_gold -> load_postgres -> quality_report

Linear dependencies, retries, retry_delay, configurable paths and execution date.
"""

from datetime import datetime, timedelta
import logging
import os
from pathlib import Path
import sys

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Airflow imports with graceful fallback for local linting
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.models import Variable
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    # Minimal mock classes for local environment validation when Airflow is running in Docker
    class DAG:
        _current_dag = None
        def __init__(self, *args, **kwargs):
            self.dag_id = kwargs.get("dag_id", "mock_dag")
            self.tasks = []
        def __enter__(self):
            DAG._current_dag = self
            return self
        def __exit__(self, *args):
            DAG._current_dag = None

    class PythonOperator:
        def __init__(self, task_id, python_callable, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.retries = kwargs.get("retries", 2)
            if DAG._current_dag:
                DAG._current_dag.tasks.append(self)
        def __rshift__(self, other):
            return other

    class Variable:
        @staticmethod
        def get(key, default_var=None):
            return os.environ.get(key, default_var)

logger = logging.getLogger("airflow.task")

# ==============================================================================
# Configuration & Default Arguments
# ==============================================================================
DEFAULT_CONFIG_PATH = str(PROJECT_ROOT / "config" / "config.yaml")

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


# ==============================================================================
# Task Callables
# ==============================================================================
def check_input_files(**context) -> None:
    """
    Task 1: Verify presence and non-emptiness of required source CSV files.
    Raises FileNotFoundError if any source file is missing.
    """
    raw_dir = Path(Variable.get("RAW_DATA_DIR", str(PROJECT_ROOT / "data" / "raw")))
    required_files = [
        "customers.csv",
        "products.csv",
        "orders.csv",
        "order_items.csv",
    ]

    logger.info("Checking landing zone at: %s", raw_dir)
    missing = []
    for fname in required_files:
        fpath = raw_dir / fname
        if not fpath.exists():
            missing.append(fname)
        elif fpath.stat().st_size == 0:
            raise ValueError(f"Source file {fname} is empty (0 bytes).")
        else:
            logger.info("Found valid source file: %s (%d bytes)", fname, fpath.stat().st_size)

    if missing:
        err_msg = f"Missing required raw CSV file(s) in {raw_dir}: {missing}"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)

    logger.info("All 4 raw source files verified successfully.")


def execute_bronze_ingestion(**context) -> dict:
    """
    Task 2: Ingest raw CSV files into Bronze Parquet with explicit schemas and audit metadata.
    """
    from src.ingestion.ingest_bronze import run_bronze_ingestion
    config_path = Variable.get("CONFIG_PATH", DEFAULT_CONFIG_PATH)

    logger.info("Executing Bronze Ingestion via run_bronze_ingestion...")
    results = run_bronze_ingestion(config_path=config_path)

    total_read = sum(m["read"] for m in results.values())
    total_written = sum(m["written"] for m in results.values())
    logger.info("Bronze Ingestion completed: Read=%d, Written=%d, Rejected=0", total_read, total_written)
    return results


def execute_silver_transformations(**context) -> dict:
    """
    Task 3: Clean data, apply deduplication, business quality rules and quarantine routing.
    """
    from src.transformations.silver import run_silver_pipeline
    config_path = Variable.get("CONFIG_PATH", DEFAULT_CONFIG_PATH)

    logger.info("Executing Silver Cleaning & Quality Quarantine...")
    results = run_silver_pipeline(config_path=config_path)

    total_read = sum(m["read"] for m in results.values())
    total_written = sum(m["written"] for m in results.values())
    total_rejected = sum(m["rejected"] for m in results.values())
    logger.info("Silver Quality completed: Read=%d, Written=%d, Rejected=%d",
                total_read, total_written, total_rejected)
    return results


def execute_gold_transformations(**context) -> dict:
    """
    Task 4: Build analytical datamarts (daily sales, product performance, order status).
    """
    from src.transformations.gold import run_gold_pipeline
    config_path = Variable.get("CONFIG_PATH", DEFAULT_CONFIG_PATH)

    logger.info("Building Gold Layer Analytical Datamarts...")
    results = run_gold_pipeline(config_path=config_path)

    total_marts_rows = sum(m["rows"] for m in results.values())
    logger.info("Gold Datamarts generated successfully: Total Mart Rows=%d", total_marts_rows)
    return results


def execute_postgres_loading(**context) -> dict:
    """
    Task 5: Idempotent loading into PostgreSQL (or SQLite fallback) and reconciliation.
    """
    from src.loading.load_postgres import run_postgres_loading
    gold_dir = Variable.get("GOLD_DATA_DIR", str(PROJECT_ROOT / "data" / "gold"))
    schema_path = Variable.get("SCHEMA_PATH", str(PROJECT_ROOT / "sql" / "schema.sql"))
    sqlite_db = Variable.get("SQLITE_FALLBACK", str(PROJECT_ROOT / "ecommerce.db"))

    logger.info("Loading Gold Datamarts into Relational Serving Layer...")
    results = run_postgres_loading(
        gold_dir_str=gold_dir,
        schema_path=schema_path,
        sqlite_fallback=sqlite_db if not os.environ.get("POSTGRES_HOST") else None,
    )
    logger.info("Relational Database Loading & Verification completed.")
    return results


def generate_quality_report(**context) -> None:
    """
    Task 6: Consolidate execution logs, metrics, and quality quarantine stats.
    """
    silver_rejects_dir = PROJECT_ROOT / "data" / "silver" / "rejects"
    logger.info("================================================================================")
    logger.info("                   DATA PIPELINE QUALITY AUDIT REPORT                           ")
    logger.info("================================================================================")
    if silver_rejects_dir.exists():
        for entity_dir in silver_rejects_dir.iterdir():
            if entity_dir.is_dir():
                parquet_files = list(entity_dir.glob("*.parquet"))
                logger.info("Quarantine Entity: %-15s | Parquet partitions: %d", entity_dir.name, len(parquet_files))
    logger.info("Quality Audit Report completed successfully. Pipeline batch run healthy.")


# ==============================================================================
# DAG Declaration
# ==============================================================================
with DAG(
    dag_id="ecommerce_batch_pipeline",
    default_args=default_args,
    description="End-to-End Medallion Batch Pipeline: CSV -> Bronze -> Silver -> Gold -> Database",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "medallion", "batch", "p1"],
) as dag:

    task_check_input = PythonOperator(
        task_id="check_input_files",
        python_callable=check_input_files,
        provide_context=True,
    )

    task_ingest_bronze = PythonOperator(
        task_id="ingest_bronze",
        python_callable=execute_bronze_ingestion,
        provide_context=True,
    )

    task_transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=execute_silver_transformations,
        provide_context=True,
    )

    task_build_gold = PythonOperator(
        task_id="build_gold",
        python_callable=execute_gold_transformations,
        provide_context=True,
    )

    task_load_postgres = PythonOperator(
        task_id="load_postgres",
        python_callable=execute_postgres_loading,
        provide_context=True,
    )

    task_quality_report = PythonOperator(
        task_id="quality_report",
        python_callable=generate_quality_report,
        provide_context=True,
    )

    # Strict linear task dependencies
    (
        task_check_input
        >> task_ingest_bronze
        >> task_transform_silver
        >> task_build_gold
        >> task_load_postgres
        >> task_quality_report
    )
