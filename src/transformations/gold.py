"""
Gold Layer Analytical Datamarts Transformation Module (Jour 8)

Aggregates validated Silver data into business-ready analytical datamarts:
1. gold_daily_sales (date, order_count, revenue)
2. gold_product_performance (product_id, product_name, category, quantity_sold, revenue)
3. gold_order_status (status, order_count, total_amount)

================================================================================
Revenue Definition & Architectural Justification:
--------------------------------------------------------------------------------
1. Source of Truth:
   Revenue is calculated from line-item granularity: SUM(order_items.quantity * order_items.unit_price)
   for completed and shipped orders.

2. Justification:
   - Strict Cross-Mart Consistency: Using order_items ensures an exact match between
     total revenue in `gold_daily_sales` and total revenue in `gold_product_performance`.
   - Economic Reality: Line-item pricing reflects the actual SKU prices sold, avoiding
     discrepancies caused by manual entry errors at the order header level.
   - Cross-Layer Reconciliation: `orders.total_amount` is used in `gold_order_status`
     and serves as an independent control metric for pipeline variance auditing.
================================================================================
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

from src.utils.spark_session import get_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("gold_transformations")

REVENUE_ELIGIBLE_STATUSES = ["COMPLETED", "SHIPPED"]


def load_config(config_path: str = "config/config.yaml") -> dict:
    """Load configuration with safe defaults."""
    cfg_file = Path(config_path)
    if cfg_file.exists():
        with open(cfg_file, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    return {
        "paths": {
            "silver_data_dir": "data/silver",
            "gold_data_dir": "data/gold",
        }
    }


def build_daily_sales(df_orders: DataFrame, df_order_items: DataFrame) -> DataFrame:
    """
    Build gold_daily_sales datamart:
    date, order_count, revenue
    """
    eligible_orders = df_orders.filter(F.col("status").isin(REVENUE_ELIGIBLE_STATUSES))

    # Join orders and items to compute daily aggregates
    df_sales = eligible_orders.join(df_order_items, on="order_id", how="inner") \
        .withColumn("order_date_day", F.to_date(F.col("order_date"))) \
        .withColumn("item_revenue", F.col("quantity") * F.col("unit_price"))

    gold_daily_sales = df_sales.groupBy("order_date_day") \
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("item_revenue"), 2).alias("revenue"),
        ) \
        .withColumnRenamed("order_date_day", "date") \
        .orderBy("date")

    return gold_daily_sales


def build_product_performance(
    df_products: DataFrame,
    df_orders: DataFrame,
    df_order_items: DataFrame,
) -> DataFrame:
    """
    Build gold_product_performance datamart:
    product_id, product_name, category, quantity_sold, revenue
    """
    eligible_orders = df_orders.filter(F.col("status").isin(REVENUE_ELIGIBLE_STATUSES))

    df_sales = eligible_orders.join(df_order_items, on="order_id", how="inner") \
        .withColumn("item_revenue", F.col("quantity") * F.col("unit_price"))

    agg_products = df_sales.groupBy("product_id") \
        .agg(
            F.sum("quantity").alias("quantity_sold"),
            F.round(F.sum("item_revenue"), 2).alias("revenue"),
        )

    gold_product_perf = df_products.join(agg_products, on="product_id", how="left") \
        .fillna({"quantity_sold": 0, "revenue": 0.0}) \
        .select(
            "product_id",
            "product_name",
            "category",
            "quantity_sold",
            "revenue",
        ) \
        .orderBy(F.col("revenue").desc(), F.col("quantity_sold").desc())

    return gold_product_perf


def build_order_status(df_orders: DataFrame) -> DataFrame:
    """
    Build gold_order_status datamart:
    status, order_count, total_amount
    """
    gold_status = df_orders.groupBy("status") \
        .agg(
            F.count("order_id").alias("order_count"),
            F.round(F.sum("total_amount"), 2).alias("total_amount"),
        ) \
        .orderBy(F.col("order_count").desc())

    return gold_status


def run_gold_pipeline(
    spark: Optional[SparkSession] = None,
    config_path: str = "config/config.yaml",
) -> Dict[str, Dict]:
    """Execute Gold layer transformations and write Parquet datamarts."""
    config = load_config(config_path)
    silver_dir = Path(config.get("paths", {}).get("silver_data_dir", "data/silver"))
    gold_dir = Path(config.get("paths", {}).get("gold_data_dir", "data/gold"))

    own_spark = False
    if spark is None:
        spark = get_spark_session(app_name="GoldTransformations")
        own_spark = True

    metrics = {}
    logger.info("=== Starting Gold Analytical Transformation (Jour 8) ===")
    logger.info("Silver source directory: %s", silver_dir)
    logger.info("Gold target directory  : %s", gold_dir)

    try:
        # Load Silver tables
        df_silver_orders = spark.read.parquet(str(silver_dir / "orders"))
        df_silver_items = spark.read.parquet(str(silver_dir / "order_items"))
        df_silver_products = spark.read.parquet(str(silver_dir / "products"))

        # 1. Build gold_daily_sales
        daily_sales = build_daily_sales(df_silver_orders, df_silver_items)
        daily_sales_path = gold_dir / "gold_daily_sales"
        daily_sales.write.mode("overwrite").parquet(str(daily_sales_path))
        daily_sales_count = daily_sales.count()
        total_daily_revenue = daily_sales.agg(F.round(F.sum("revenue"), 2)).collect()[0][0] or 0.0

        logger.info("Datamart: %-26s | Rows: %-5d | Total Revenue: %10.2f",
                    "gold_daily_sales", daily_sales_count, total_daily_revenue)
        metrics["gold_daily_sales"] = {
            "rows": daily_sales_count,
            "revenue": total_daily_revenue,
        }

        # 2. Build gold_product_performance
        product_perf = build_product_performance(df_silver_products, df_silver_orders, df_silver_items)
        product_perf_path = gold_dir / "gold_product_performance"
        product_perf.write.mode("overwrite").parquet(str(product_perf_path))
        product_perf_count = product_perf.count()
        total_prod_revenue = product_perf.agg(F.round(F.sum("revenue"), 2)).collect()[0][0] or 0.0

        logger.info("Datamart: %-26s | Rows: %-5d | Total Revenue: %10.2f",
                    "gold_product_performance", product_perf_count, total_prod_revenue)
        metrics["gold_product_performance"] = {
            "rows": product_perf_count,
            "revenue": total_prod_revenue,
        }

        # 3. Build gold_order_status
        order_status = build_order_status(df_silver_orders)
        order_status_path = gold_dir / "gold_order_status"
        order_status.write.mode("overwrite").parquet(str(order_status_path))
        order_status_count = order_status.count()

        logger.info("Datamart: %-26s | Rows: %-5d", "gold_order_status", order_status_count)
        metrics["gold_order_status"] = {
            "rows": order_status_count,
        }

        # 4. Consistency check
        revenue_diff = abs(total_daily_revenue - total_prod_revenue)
        logger.info("Cross-Mart Revenue Reconciliation Check: Daily=%.2f vs Product=%.2f | Diff=%.2f",
                    total_daily_revenue, total_prod_revenue, revenue_diff)
        assert revenue_diff < 0.01, f"Reconciliation error: Daily sales revenue ({total_daily_revenue}) != Product revenue ({total_prod_revenue})"

        logger.info("=== Gold Transformation Completed Successfully ===")
    finally:
        if own_spark:
            spark.stop()

    return metrics


def main():
    parser = argparse.ArgumentParser(description="Gold Analytical Datamarts Pipeline")
    parser.add_argument("--config", type=str, default="config/config.yaml", help="Path to config.yaml")
    args = parser.parse_args()

    run_gold_pipeline(config_path=args.config)


if __name__ == "__main__":
    main()

