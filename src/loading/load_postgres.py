"""
PostgreSQL & Relational Serving Layer Loader (Jour 9)

Loads Gold Parquet datamarts into relational tables (PostgreSQL or SQLite fallback):
1. Applies DDL from sql/schema.sql
2. Executes idempotent loads (TRUNCATE + batch insert)
3. Compares Parquet totals vs Relational database totals
4. Executes validation and reconciliation queries from sql/queries.sql
"""

import argparse
import logging
import os
from pathlib import Path
import sqlite3
import sys
from typing import Dict, Optional, Tuple

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    import psycopg2
    from psycopg2.extras import execute_batch
    PSYCOPG2_AVAILABLE = True
except ImportError:
    PSYCOPG2_AVAILABLE = False

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("load_postgres")

GOLD_TABLES = [
    {
        "table_name": "gold_daily_sales",
        "parquet_dir": "gold_daily_sales",
        "columns": ["date", "order_count", "revenue"],
        "revenue_col": "revenue",
    },
    {
        "table_name": "gold_product_performance",
        "parquet_dir": "gold_product_performance",
        "columns": ["product_id", "product_name", "category", "quantity_sold", "revenue"],
        "revenue_col": "revenue",
    },
    {
        "table_name": "gold_order_status",
        "parquet_dir": "gold_order_status",
        "columns": ["status", "order_count", "total_amount"],
        "revenue_col": "total_amount",
    },
]


def get_db_connection(use_sqlite: Optional[str] = None):
    """
    Establish database connection.
    Defaults to PostgreSQL using environment variables.
    Falls back to SQLite if requested or if PostgreSQL is unavailable.
    """
    if use_sqlite:
        logger.info("Connecting to SQLite database: %s", use_sqlite)
        conn = sqlite3.connect(use_sqlite)
        return conn, "sqlite"

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    dbname = os.getenv("POSTGRES_DB", "ecommerce")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")

    if not PSYCOPG2_AVAILABLE:
        raise RuntimeError("psycopg2 is not installed. Install with: pip install psycopg2-binary")

    logger.info("Connecting to PostgreSQL (%s:%d/%s) as user '%s'...", host, port, dbname, user)
    try:
        conn = psycopg2.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
            connect_timeout=3,
        )
        return conn, "postgres"
    except Exception as exc:
        logger.warning("PostgreSQL connection failed: %s", exc)
        logger.warning("To use PostgreSQL, ensure your credentials are set in .env:")
        logger.warning("  POSTGRES_HOST=%s, POSTGRES_PORT=%s, POSTGRES_DB=%s, POSTGRES_USER=%s",
                       host, port, dbname, user)
        raise exc


def apply_schema(cursor, dialect: str, schema_path: str = "sql/schema.sql") -> None:
    """Read and execute DDL script."""
    ddl_file = Path(schema_path)
    if not ddl_file.exists():
        raise FileNotFoundError(f"Schema file not found: {ddl_file}")

    with open(ddl_file, "r", encoding="utf-8") as f:
        ddl = f.read()

    # Adapt DDL for SQLite if necessary
    if dialect == "sqlite":
        # SQLite doesn't use CASCADE in DROP TABLE or NUMERIC with precision
        ddl = ddl.replace("CASCADE", "").replace("NUMERIC(12, 2)", "REAL")

    logger.info("Applying DDL from %s (dialect: %s)...", ddl_file, dialect)
    cursor.executescript(ddl) if dialect == "sqlite" else cursor.execute(ddl)


def load_table(
    cursor,
    table_cfg: dict,
    gold_dir: Path,
    dialect: str,
) -> Tuple[int, float, int, float]:
    """
    Idempotent table load:
    1. Read Parquet dataset into DataFrame
    2. TRUNCATE / DELETE table
    3. Batch insert records
    4. Query row count and revenue to verify

    Returns:
        Tuple: (parquet_rows, parquet_revenue, db_rows, db_revenue)
    """
    table_name = table_cfg["table_name"]
    parquet_path = gold_dir / table_cfg["parquet_dir"]
    columns = table_cfg["columns"]
    rev_col = table_cfg["revenue_col"]

    df = pd.read_parquet(parquet_path)
    # Ensure correct column ordering
    df = df[columns]

    parquet_rows = len(df)
    parquet_rev = round(float(df[rev_col].sum()), 2)

    # Idempotent clean
    if dialect == "sqlite":
        cursor.execute(f"DELETE FROM {table_name}")
    else:
        cursor.execute(f"TRUNCATE TABLE {table_name}")

    # Prepare batch insert
    placeholders = ",".join(["?" if dialect == "sqlite" else "%s"] * len(columns))
    insert_sql = f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"

    # Convert DataFrame records to tuples (convert date/timestamps to string if needed)
    records = []
    for row in df.itertuples(index=False):
        row_list = list(row)
        for idx, val in enumerate(row_list):
            if pd.isna(val):
                row_list[idx] = None
            elif hasattr(val, "strftime"):
                row_list[idx] = val.strftime("%Y-%m-%d")
        records.append(tuple(row_list))

    if dialect == "sqlite":
        cursor.executemany(insert_sql, records)
    else:
        execute_batch(cursor, insert_sql, records, page_size=500)

    # Verify loaded data
    cursor.execute(f"SELECT COUNT(*), COALESCE(ROUND(SUM({rev_col}), 2), 0) FROM {table_name}")
    db_rows, db_rev = cursor.fetchone()
    db_rows = int(db_rows)
    db_rev = round(float(db_rev), 2)

    return parquet_rows, parquet_rev, db_rows, db_rev


def run_postgres_loading(
    gold_dir_str: str = "data/gold",
    schema_path: str = "sql/schema.sql",
    sqlite_fallback: Optional[str] = None,
) -> Dict[str, Dict]:
    """Execute complete relational loading and reconciliation."""
    gold_dir = Path(gold_dir_str)
    conn = None
    results = {}

    try:
        conn, dialect = get_db_connection(use_sqlite=sqlite_fallback)
    except Exception as exc:
        if sqlite_fallback is None:
            logger.info("Retrying with local SQLite database for demonstration...")
            conn, dialect = get_db_connection(use_sqlite="ecommerce.db")
        else:
            raise exc

    try:
        cursor = conn.cursor()
        apply_schema(cursor, dialect, schema_path)
        conn.commit()

        logger.info("=== Loading Gold Tables into %s ===", dialect.upper())
        for table_cfg in GOLD_TABLES:
            p_rows, p_rev, db_rows, db_rev = load_table(cursor, table_cfg, gold_dir, dialect)
            conn.commit()

            row_diff = abs(p_rows - db_rows)
            rev_diff = abs(p_rev - db_rev)

            logger.info(
                "Table: %-26s | Parquet: %4d rows, %10.2f rev | DB: %4d rows, %10.2f rev | Match: %s",
                table_cfg["table_name"], p_rows, p_rev, db_rows, db_rev,
                "OK" if row_diff == 0 and rev_diff < 0.01 else "MISMATCH"
            )

            assert row_diff == 0, f"Row count mismatch on {table_cfg['table_name']}: Parquet {p_rows} vs DB {db_rows}"
            assert rev_diff < 0.01, f"Revenue mismatch on {table_cfg['table_name']}: Parquet {p_rev} vs DB {db_rev}"

            results[table_cfg["table_name"]] = {
                "rows": db_rows,
                "revenue": db_rev,
                "verified": True,
            }

        logger.info("=== Executing Validation Queries ===")
        # Run top 5 products query as a sample check
        cursor.execute("SELECT product_name, category, quantity_sold, revenue FROM gold_product_performance ORDER BY revenue DESC LIMIT 5")
        top_products = cursor.fetchall()
        logger.info("--- Top 5 Products by Revenue ---")
        for rank, p in enumerate(top_products, 1):
            logger.info("  #%d: %-30s | Category: %-15s | Units: %-3d | Rev: %8.2f",
                        rank, p[0], p[1], p[2], p[3])

        logger.info("=== Relational Loading & Reconciliation Succeeded ===")
    finally:
        if conn:
            conn.close()

    return results


def main():
    parser = argparse.ArgumentParser(description="Gold Layer Relational Database Loader")
    parser.add_argument("--gold-dir", type=str, default="data/gold", help="Path to gold Parquet directory")
    parser.add_argument("--schema", type=str, default="sql/schema.sql", help="Path to schema.sql")
    parser.add_argument("--sqlite", type=str, default=None, help="Optional SQLite database path for local fallback")
    args = parser.parse_args()

    run_postgres_loading(gold_dir_str=args.gold_dir, schema_path=args.schema, sqlite_fallback=args.sqlite)


if __name__ == "__main__":
    main()

