# Complete Platform Architecture Guide

This document describes the end-to-end architecture of the **E-Commerce Data Engineering Platform**, covering the batch Medallion pipeline, Apache Airflow orchestration, the near-real-time streaming pipeline (Kafka KRaft & Spark Structured Streaming), and the relational serving layer.

---

## 1. End-to-End Architectural Diagram

```mermaid
flowchart TD
    subgraph S1["1. Raw Landing Zone (CSV)"]
        CSV_CUST["customers.csv"]
        CSV_PROD["products.csv"]
        CSV_ORD["orders.csv"]
        CSV_ITEMS["order_items.csv"]
    end

    subgraph S2["2. Bronze Layer (Parquet - Raw History)"]
        BRZ_CUST["data/bronze/customers/"]
        BRZ_PROD["data/bronze/products/"]
        BRZ_ORD["data/bronze/orders/"]
        BRZ_ITEMS["data/bronze/order_items/"]
    end

    subgraph S3["3. Silver Layer (Cleaned & Quarantined)"]
        direction TB
        SLV_CUST["data/silver/customers/"]
        SLV_PROD["data/silver/products/"]
        SLV_ORD["data/silver/orders/"]
        SLV_ITEMS["data/silver/order_items/"]
        REJ["data/silver/rejects/<br/>(explicit reject_reason)"]
    end

    subgraph S4["4. Gold Layer (Curated Datamarts)"]
        GOLD_SALES["gold_daily_sales<br/>(date, order_count, revenue)"]
        GOLD_PROD["gold_product_performance<br/>(product, units_sold, revenue)"]
        GOLD_STATUS["gold_order_status<br/>(status, order_count, total_amount)"]
    end

    subgraph S5["5. Serving Layer (PostgreSQL / Relational)"]
        PG_SALES["PostgreSQL: gold_daily_sales"]
        PG_PROD["PostgreSQL: gold_product_performance"]
        PG_STATUS["PostgreSQL: gold_order_status"]
    end

    subgraph S6["6. Real-Time Streaming Subsystem (P2)"]
        PROD_EVT["Synthetic Event Producer<br/>(src/streaming/producer.py)"]
        KAFKA["Kafka Cluster (KRaft Mode)<br/>Topic: stream_events"]
        SPARK_STR["Spark Structured Streaming<br/>(1-min tumbling window + 2-min watermark)"]
        STR_SINK["data/streaming/events_aggregated/<br/>(Parquet Sink + Checkpoints)"]
    end

    subgraph S7["7. Orchestration Engine (P1)"]
        AIRFLOW["Apache Airflow 2.9<br/>DAG: ecommerce_batch_pipeline"]
    end

    %% Flow Connections
    CSV_CUST -->|Strict PySpark Schema + Audit Metadata| BRZ_CUST
    CSV_PROD -->|Strict PySpark Schema + Audit Metadata| BRZ_PROD
    CSV_ORD -->|Strict PySpark Schema + Audit Metadata| BRZ_ORD
    CSV_ITEMS -->|Strict PySpark Schema + Audit Metadata| BRZ_ITEMS

    BRZ_CUST -->|Deduplication & Country Imputation| SLV_CUST
    BRZ_PROD -->|Deduplication & Title Imputation| SLV_PROD
    BRZ_ORD -->|Deduplication & Referential FK Check| SLV_ORD
    BRZ_ITEMS -->|Composite Key & Numeric Validation| SLV_ITEMS

    BRZ_ORD -.->|Corrupted Records / Negative Amounts| REJ
    BRZ_ITEMS -.->|Negative Quantities / Orphan FKs| REJ
    BRZ_CUST -.->|Duplicates / Missing PK| REJ

    SLV_ORD & SLV_ITEMS -->|SUM quantity * unit_price| GOLD_SALES
    SLV_ITEMS & SLV_PROD -->|SKU Performance Aggregation| GOLD_PROD
    SLV_ORD -->|Header Amount Reconciliation| GOLD_STATUS

    GOLD_SALES -->|Idempotent TRUNCATE + INSERT| PG_SALES
    GOLD_PROD -->|Idempotent TRUNCATE + INSERT| PG_PROD
    GOLD_STATUS -->|Idempotent TRUNCATE + INSERT| PG_STATUS

    PROD_EVT -->|JSON Events (~5% Injected Anomalies)| KAFKA
    KAFKA -->|Kafka Source / Simulated Stream| SPARK_STR
    SPARK_STR -->|Fault-Tolerant Checkpoint| STR_SINK

    AIRFLOW -.->|Orchestrates Daily Batch Pipeline| S1
    AIRFLOW -.->|Validates Step Success & Retries| S5
```

---

## 2. Core Architectural Principles

### 1. Multi-Hop Medallion Flow
- **Raw (Landing)** : Ephemeral CSV files ingested without schema inference.
- **Bronze (Immutable History)** : Raw fidelity retained in Parquet format, enriched with audit metadata (`ingestion_ts`, `source_file`).
- **Silver (Conformed Truth)** : Standardized snake_case types, ISO timestamps, deduplicated across time (keeping latest `ingestion_ts`), and validated against strict business rules. All rejected records are routed to `data/silver/rejects/` with an explicit, queryable `reject_reason`.
- **Gold (Aggregated Analytics)** : Star-schema analytical datamarts optimized for business intelligence queries.
- **Relational Serving** : Target relational tables loaded idempotently in PostgreSQL (or SQLite).

### 2. Zero-Loss Data Quality & Observability
- No anomalous row is ever silently discarded or invisibly patched.
- Rejection metrics are logged per rule at every pipeline step.
- An independent quarantine layer (`rejects/`) preserves rejected rows for operator auditing.

### 3. Financial Reconciliation ($\Delta = 0.00$)
- Revenue source of truth is established strictly at the line-item level ($\text{quantity} \times \text{unit\_price}$) on completed and shipped orders.
- This guarantees mathematical equivalence:
  $$\sum \text{Revenue}(\text{gold\_daily\_sales}) \equiv \sum \text{Revenue}(\text{gold\_product\_performance})$$
- Order header amounts are independently audited in `gold_order_status`.

### 4. Near-Real-Time Streaming (KRaft)
- Apache Kafka 3.7 running in **KRaft mode** (no ZooKeeper dependency).
- PySpark Structured Streaming enforces explicit JSON schemas on stream consumption, filters malformed payloads, and writes tumbling 1-minute aggregations to Parquet with fault-tolerant checkpointing.

### 5. Orchestration & Resilience
- Scheduled daily with Apache Airflow 2.9.
- Tasks execute modular functions with automated retries (`retries=2`, `retry_delay=2 minutes`).
- Operators can clear failed tasks and resume pipeline execution downstream without reprocessing valid upstream data.
