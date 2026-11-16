# Platform Data Dictionary & Schema Specifications

This document provides a comprehensive data dictionary for all entities across the **Bronze**, **Silver**, **Gold**, **PostgreSQL**, and **Streaming** layers.

---

## 1. Bronze Layer (Raw Parquet Fidelity)

All Bronze tables inherit raw CSV columns cast with strict PySpark schemas, plus two standardized audit metadata columns.

### Audit Metadata Columns (All Bronze Entities)
| Column Name | PySpark Type | Nullable | Description |
|---|---|---|---|
| `ingestion_ts` | `TimestampType` | No | UTC timestamp when the record was ingested into Bronze |
| `source_file` | `StringType` | No | Absolute or relative path of the source CSV file |

### Table: `bronze/customers`
| Column Name | PySpark Type | Nullable | Description |
|---|---|---|---|
| `customer_id` | `StringType` | No | Customer identifier (e.g. `CUST-00001`) |
| `country` | `StringType` | Yes | Country of customer |

### Table: `bronze/products`
| Column Name | PySpark Type | Nullable | Description |
|---|---|---|---|
| `product_id` | `StringType` | No | SKU product identifier (e.g. `PROD-0001`) |
| `product_name` | `StringType` | Yes | Human-readable product name |
| `category` | `StringType` | Yes | Product category (e.g. `Electronics`, `Books`) |

### Table: `bronze/orders`
| Column Name | PySpark Type | Nullable | Description |
|---|---|---|---|
| `order_id` | `StringType` | No | Order identifier (e.g. `ORD-000001`) |
| `customer_id` | `StringType` | Yes | Foreign key reference to customer |
| `order_date` | `StringType` | Yes | Raw string date from landing CSV |
| `status` | `StringType` | Yes | Raw order status string |
| `total_amount` | `DoubleType` | Yes | Order header total amount |

### Table: `bronze/order_items`
| Column Name | PySpark Type | Nullable | Description |
|---|---|---|---|
| `order_id` | `StringType` | No | Composite foreign key part 1 (order reference) |
| `product_id` | `StringType` | No | Composite foreign key part 2 (product reference) |
| `quantity` | `IntegerType` | Yes | Units ordered |
| `unit_price` | `DoubleType` | Yes | Price per unit in Euros |

---

## 2. Silver Layer (Conformed & Validated Truth)

Cleaned data, deduplicated across time (keeping latest `ingestion_ts`), with documented imputations.

### Table: `silver/customers`
- **Primary Key**: `customer_id`
- **Cleaning & Imputation**: String trimmed, country uppercase; missing/empty country imputed with `'UNKNOWN'`.
- **Validation Rule**: `customer_id IS NOT NULL AND customer_id != '' AND customer_id != 'UNKNOWN'`.

### Table: `silver/products`
- **Primary Key**: `product_id`
- **Cleaning & Imputation**: String trimmed; missing `product_name` imputed with `'Unknown Product'`; missing `category` imputed with `'Uncategorized'`.
- **Validation Rule**: `product_id IS NOT NULL AND product_id != ''`.

### Table: `silver/orders`
- **Primary Key**: `order_id`
- **Cleaning & Imputation**:
  - `order_date`: converted to ISO timestamp `yyyy-MM-dd HH:mm:ss` using `try_to_timestamp`.
  - `status`: uppercase; missing status imputed with `'PENDING'`.
  - `total_amount`: rounded to 2 decimal places.
- **Validation Rules**:
  1. `order_id IS NOT NULL AND order_id != ''`
  2. `order_date IS NOT NULL` (invalid strings route to rejects)
  3. `status IN ('COMPLETED', 'PENDING', 'CANCELLED', 'SHIPPED', 'REFUNDED')`
  4. `total_amount > 0`
  5. `customer_id` must exist in `silver/customers`

### Table: `silver/order_items`
- **Composite Primary Key**: `(order_id, product_id)`
- **Cleaning**: `quantity` cast to Integer, `unit_price` rounded to 2 decimal places.
- **Validation Rules**:
  1. `order_id` and `product_id` non-null and non-empty
  2. `quantity > 0`
  3. `unit_price >= 0`
  4. `order_id` must exist in `silver/orders`
  5. `product_id` must exist in `silver/products`

---

## 3. Quarantined Rejects Catalogue (`silver/rejects/<entity>`)

Every quarantined record contains all original entity columns plus an explicit `reject_reason` field.

| Entity | `reject_reason` Code | Trigger Condition / Validation Failure |
|---|---|---|
| **All** | `duplicate_record` | Row is an older version of an existing PK (superseded by a later `ingestion_ts`) |
| **All** | `null_or_empty_pk` | Primary key column is null, empty string, or whitespace |
| **orders** | `invalid_or_missing_order_date` | Order date cannot be parsed to a valid timestamp (e.g. `2026-02-31`, `INVALID_DATE`) |
| **orders** | `invalid_order_status` | Status string is not in the allowed business statuses list |
| **orders** | `negative_or_zero_amount` | `total_amount <= 0.0` or null |
| **orders** | `orphan_customer_id` | `customer_id` does not exist in `silver/customers` |
| **orders** | `inconsistent_order_total` | $\| \text{total\_amount} - \sum(\text{order\_items}) \| > 0.05$ |
| **order_items** | `negative_or_zero_quantity` | `quantity <= 0` or null |
| **order_items** | `negative_unit_price` | `unit_price < 0.0` or null |
| **order_items** | `orphan_order_id` | `order_id` does not exist in `silver/orders` |
| **order_items** | `orphan_product_id` | `product_id` does not exist in `silver/products` |

---

## 4. Gold Layer (Curated Datamarts)

Optimized analytical datamarts stored in Parquet format.

### Mart: `gold_daily_sales`
Aggregates sales metrics at daily granularity.
| Column Name | PySpark Type | Description |
|---|---|---|
| `date` | `DateType` | Order date (YYYY-MM-DD) |
| `order_count` | `LongType` | Number of distinct valid orders placed on this date |
| `revenue` | `DoubleType` | Total revenue in Euros: $\sum(\text{quantity} \times \text{unit\_price})$ for COMPLETED/SHIPPED |

### Mart: `gold_product_performance`
Evaluates SKU performance and category revenues.
| Column Name | PySpark Type | Description |
|---|---|---|
| `product_id` | `StringType` | SKU product identifier |
| `product_name` | `StringType` | Product name |
| `category` | `StringType` | Product category |
| `quantity_sold` | `LongType` | Total unit quantity sold across all completed/shipped orders |
| `revenue` | `DoubleType` | Total revenue in Euros generated by this SKU |

### Mart: `gold_order_status`
Audits order volume and total financial throughput by fulfillment status.
| Column Name | PySpark Type | Description |
|---|---|---|
| `status` | `StringType` | Order status (`COMPLETED`, `SHIPPED`, `PENDING`, `CANCELLED`, `REFUNDED`) |
| `order_count` | `LongType` | Total number of orders in this status |
| `total_amount` | `DoubleType` | Sum of order header amounts $\sum(\text{orders.total\_amount})$ |

---

## 5. PostgreSQL Serving Layer (Relational DDL)

DDL definitions applied by `src/loading/load_postgres.py` from `sql/schema.sql`.

```sql
CREATE TABLE IF NOT EXISTS gold_daily_sales (
    date            DATE PRIMARY KEY,
    order_count     INTEGER NOT NULL,
    revenue         NUMERIC(12, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS gold_product_performance (
    product_id      VARCHAR(50) PRIMARY KEY,
    product_name    VARCHAR(255) NOT NULL,
    category        VARCHAR(100) NOT NULL,
    quantity_sold   INTEGER NOT NULL,
    revenue         NUMERIC(12, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS gold_order_status (
    status          VARCHAR(50) PRIMARY KEY,
    order_count     INTEGER NOT NULL,
    total_amount    NUMERIC(12, 2) NOT NULL
);
```

---

## 6. Real-Time Streaming Schema (`stream_events`)

### Raw Event Schema (Kafka / JSON landing)
| Field Name | Type | Constraints | Description |
|---|---|---|---|
| `event_id` | `STRING` | Mandatory, non-empty | Unique event ID (`EVT-00000001`) |
| `event_time` | `STRING` | Mandatory, ISO format | Timestamp of user interaction (`YYYY-MM-DD HH:MM:SS`) |
| `event_type` | `STRING` | Allowed enum | Action type: `view`, `add_to_cart`, `purchase`, `search`, `remove_from_cart` |
| `product_id` | `STRING` | Optional | Target product identifier |
| `customer_id_anonymized` | `STRING` | Optional | SHA-256 hashed customer pseudonym |

### Aggregated Streaming Parquet Sink (`data/streaming/events_aggregated/`)
Aggregated over tumbling 1-minute windows with a 2-minute watermark:
| Field Name | Type | Description |
|---|---|---|
| `window_start` | `TIMESTAMP` | Start boundary of the 1-minute tumbling window |
| `window_end` | `TIMESTAMP` | End boundary of the 1-minute tumbling window |
| `event_type` | `STRING` | User activity action category |
| `event_count` | `LONG` | Count of valid events recorded within the window |
