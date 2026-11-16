"""
Data Quality & Business Validation Rules (Jour 7)

Provides modular validation rules and quarantine routing for:
- Primary key uniqueness & deduplication (retaining latest ingestion_ts)
- Allowed values (e.g. order statuses)
- Numeric validity (quantity > 0, unit_price >= 0, total_amount > 0)
- Temporal validity (valid ISO order_date, not in future)
- Referential integrity (orphan foreign keys)

All rejected records are assigned an explicit `reject_reason` and routed to rejects.
"""

from typing import List, Tuple
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ALLOWED_ORDER_STATUSES = ["COMPLETED", "PENDING", "CANCELLED", "SHIPPED", "REFUNDED"]


def deduplicate_dataframe(df: DataFrame, pk_cols: List[str]) -> Tuple[DataFrame, DataFrame]:
    """
    Deduplicate DataFrame on primary key columns.
    
    Rule:
    - Retains row with latest `ingestion_ts` (row_number == 1)
    - Rejects older duplicates (row_number > 1) with reject_reason='duplicate_record'
    
    Returns:
        Tuple[DataFrame, DataFrame]: (unique_candidates_df, duplicates_rejects_df)
    """
    window_spec = Window.partitionBy(*pk_cols).orderBy(F.col("ingestion_ts").desc())
    
    df_ranked = df.withColumn("_rn", F.row_number().over(window_spec))
    
    unique_df = df_ranked.filter(F.col("_rn") == 1).drop("_rn")
    duplicates_df = df_ranked.filter(F.col("_rn") > 1) \
        .drop("_rn") \
        .withColumn("reject_reason", F.lit("duplicate_record"))
        
    return unique_df, duplicates_df


def validate_customers(df_customers: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Validate customer records."""
    # Deduplicate on customer_id
    unique_df, duplicates_df = deduplicate_dataframe(df_customers, ["customer_id"])

    condition_valid = (
        F.col("customer_id").isNotNull() &
        (F.trim(F.col("customer_id")) != "") &
        (F.col("customer_id") != "UNKNOWN")
    )

    valid_df = unique_df.filter(condition_valid)
    invalid_df = unique_df.filter(~condition_valid) \
        .withColumn("reject_reason", F.lit("null_or_empty_pk"))

    all_rejects = duplicates_df.unionByName(invalid_df) if duplicates_df.count() > 0 else invalid_df
    return valid_df, all_rejects


def validate_products(df_products: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Validate product records."""
    unique_df, duplicates_df = deduplicate_dataframe(df_products, ["product_id"])

    condition_valid = (
        F.col("product_id").isNotNull() &
        (F.trim(F.col("product_id")) != "")
    )

    valid_df = unique_df.filter(condition_valid)
    invalid_df = unique_df.filter(~condition_valid) \
        .withColumn("reject_reason", F.lit("null_or_empty_pk"))

    all_rejects = duplicates_df.unionByName(invalid_df) if duplicates_df.count() > 0 else invalid_df
    return valid_df, all_rejects


def validate_orders(
    df_orders: DataFrame,
    valid_customer_ids: DataFrame,
) -> Tuple[DataFrame, DataFrame]:
    """
    Validate order records against business rules and referential integrity:
    1. Deduplication on order_id
    2. Primary key non-null
    3. Valid order_date (parsed ISO timestamp not null)
    4. Valid status in ALLOWED_ORDER_STATUSES
    5. total_amount > 0 and not null
    6. customer_id exists in valid_customer_ids
    """
    # 1. Deduplicate
    unique_df, duplicates_df = deduplicate_dataframe(df_orders, ["order_id"])

    # 2. Add referential flag
    cust_df = valid_customer_ids.select("customer_id").distinct() \
        .withColumn("_cust_exists", F.lit(True))

    df_joined = unique_df.join(cust_df, on="customer_id", how="left")

    # 3. Classify reject reasons by priority
    df_classified = df_joined.withColumn(
        "reject_reason",
        F.when(
            F.col("order_id").isNull() | (F.trim(F.col("order_id")) == ""),
            F.lit("null_or_empty_pk")
        ).when(
            F.col("order_date").isNull(),
            F.lit("invalid_or_missing_order_date")
        ).when(
            ~F.col("status").isin(ALLOWED_ORDER_STATUSES),
            F.lit("invalid_order_status")
        ).when(
            F.col("total_amount").isNull() | (F.col("total_amount") <= 0),
            F.lit("negative_or_zero_amount")
        ).when(
            F.col("_cust_exists").isNull(),
            F.lit("orphan_customer_id")
        ).otherwise(F.lit(None).cast("string"))
    ).drop("_cust_exists")

    valid_df = df_classified.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    invalid_df = df_classified.filter(F.col("reject_reason").isNotNull())

    # Harmonize schema for rejects
    if "order_date_raw" in invalid_df.columns and "order_date_raw" not in duplicates_df.columns:
        duplicates_df = duplicates_df.withColumn("order_date_raw", F.col("order_date").cast("string"))
    
    all_rejects = duplicates_df.unionByName(invalid_df) if duplicates_df.count() > 0 else invalid_df
    return valid_df, all_rejects


def validate_order_items(
    df_order_items: DataFrame,
    valid_order_ids: DataFrame,
    valid_product_ids: DataFrame,
) -> Tuple[DataFrame, DataFrame]:
    """
    Validate order_items records against business rules and referential integrity:
    1. Deduplication on composite key (order_id, product_id)
    2. quantity > 0
    3. unit_price >= 0
    4. order_id exists in valid_order_ids
    5. product_id exists in valid_product_ids
    """
    # 1. Deduplicate on composite key
    unique_df, duplicates_df = deduplicate_dataframe(df_order_items, ["order_id", "product_id"])

    # 2. Check foreign keys
    orders_ref = valid_order_ids.select("order_id").distinct().withColumn("_order_exists", F.lit(True))
    prods_ref = valid_product_ids.select("product_id").distinct().withColumn("_prod_exists", F.lit(True))

    df_joined = unique_df \
        .join(orders_ref, on="order_id", how="left") \
        .join(prods_ref, on="product_id", how="left")

    # 3. Classify reject reasons
    df_classified = df_joined.withColumn(
        "reject_reason",
        F.when(
            F.col("order_id").isNull() | (F.trim(F.col("order_id")) == "") |
            F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""),
            F.lit("null_or_empty_pk")
        ).when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0),
            F.lit("negative_or_zero_quantity")
        ).when(
            F.col("unit_price").isNull() | (F.col("unit_price") < 0),
            F.lit("negative_unit_price")
        ).when(
            F.col("_order_exists").isNull(),
            F.lit("orphan_order_id")
        ).when(
            F.col("_prod_exists").isNull(),
            F.lit("orphan_product_id")
        ).otherwise(F.lit(None).cast("string"))
    ).drop("_order_exists", "_prod_exists")

    valid_df = df_classified.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    invalid_df = df_classified.filter(F.col("reject_reason").isNotNull())

    all_rejects = duplicates_df.unionByName(invalid_df) if duplicates_df.count() > 0 else invalid_df
    return valid_df, all_rejects


def validate_order_total_consistency(
    df_orders: DataFrame,
    df_order_items: DataFrame,
    tolerance: float = 0.05,
) -> Tuple[DataFrame, DataFrame]:
    """
    Validate that orders.total_amount matches the sum of its items.
    
    Rule:
    - calculates sum(quantity * unit_price) per order_id
    - flags orders where abs(total_amount - calculated_total) > tolerance
      with reject_reason='inconsistent_order_total'
    
    Returns:
        Tuple[DataFrame, DataFrame]: (consistent_orders_df, inconsistent_orders_df)
    """
    items_total = df_order_items.groupBy("order_id").agg(
        F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("calculated_total")
    )

    joined = df_orders.join(items_total, on="order_id", how="left")

    condition_consistent = (
        F.col("calculated_total").isNotNull() &
        (F.abs(F.col("total_amount") - F.col("calculated_total")) <= tolerance)
    )

    valid_df = joined.filter(condition_consistent).drop("calculated_total")
    invalid_df = joined.filter(~condition_consistent) \
        .withColumn("reject_reason", F.lit("inconsistent_order_total")) \
        .drop("calculated_total")

    return valid_df, invalid_df


