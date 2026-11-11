"""
Explicit PySpark Schemas for Raw and Bronze Ingestion

Enforces strict schema definition without type inference:
- customers
- products
- orders
- order_items

Provides metadata fields for Medallion auditability (ingestion_ts, source_file).
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Customers raw schema
CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("country", StringType(), nullable=True),
])

# Products raw schema
PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType(), nullable=False),
    StructField("product_name", StringType(), nullable=False),
    StructField("category", StringType(), nullable=True),
])

# Orders raw schema
# Note: order_date is kept as StringType during raw ingestion to preserve malformed dates
# for quality validation & quarantine in Silver layer rather than silently converting to null.
ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=True),
    StructField("order_date", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("total_amount", DoubleType(), nullable=True),
])

# Order Items raw schema
ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("product_id", StringType(), nullable=False),
    StructField("quantity", IntegerType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
])

# Bronze metadata fields added during landing to Bronze layer
BRONZE_METADATA_FIELDS = [
    StructField("ingestion_ts", TimestampType(), nullable=False),
    StructField("source_file", StringType(), nullable=False),
]

# Mapping of entity names to their explicit raw schema
SCHEMAS = {
    "customers": CUSTOMERS_SCHEMA,
    "products": PRODUCTS_SCHEMA,
    "orders": ORDERS_SCHEMA,
    "order_items": ORDER_ITEMS_SCHEMA,
}


def get_bronze_schema(base_schema: StructType) -> StructType:
    """Return schema enriched with Bronze audit metadata fields."""
    return StructType(list(base_schema.fields) + BRONZE_METADATA_FIELDS)

