# E-Commerce Data Engineering Platform

A modular, production-ready Proof of Concept (PoC) for an end-to-end data platform built on an individual local Windows workstation over 4 weeks.

## 1. Project Objectives & Scope

The goal of this platform is to reliably ingest, transform, validate, and serve e-commerce transactional data using modern data engineering patterns.

### Architecture Priorities
- **P0 (Critical Baseline - Weeks 1 & 2)**: Complete batch pipeline (CSV $\to$ Bronze $\to$ Silver $\to$ Gold Parquet $\to$ PostgreSQL / Relational DB) + Automated unit & integration tests + Full observability.
- **P1 (Orchestration & Observability - Week 3)**: Apache Airflow DAG scheduling, structured logging, row counting, and data quality metrics.
- **P2 (Near-Real-Time & Packaging - Week 4)**: Apache Kafka event producer + Spark Structured Streaming ingestion demo + Docker containerization.

> **Rule**: Batch consistency and data quality always take precedence over streaming or orchestration extensions.

---

## 2. Medallion Architecture

The platform implements a multi-hop Medallion Architecture:

```
[ Synthetic CSVs / Raw Data ]
             │
             ▼
      ┌──────────────┐
      │ Raw (Landing)│  data/raw/*.csv
      └──────┬───────┘
             │ Ingestion with explicit PySpark schemas + metadata (ingestion_ts, source_file)
             ▼
      ┌──────────────┐
      │    Bronze    │  data/bronze/<entity>/*.parquet
      └──────┬───────┘  Append-only, immutable raw history in Parquet
             │
             │ Cleaning, deduplication (latest ingestion_ts), quality rules & quarantine
             ▼
      ┌──────────────┐  --> Rejected records with reject_reason:
      │    Silver    │      data/silver/rejects/<entity>/*.parquet
      └──────┬───────┘  Cleaned, validated, normalized tabular data: data/silver/<entity>/*.parquet
             │
             │ Analytical aggregations, business metrics & star modeling
             ▼
      ┌──────────────┐
      │     Gold     │  data/gold/<mart>/*.parquet
      └──────┬───────┘  Curated analytical datamarts (daily sales, product performance, order status)
             │
             │ Idempotent relational loading (TRUNCATE + batch insert)
             ▼
      ┌──────────────┐
      │  PostgreSQL  │  gold_daily_sales, gold_product_performance, gold_order_status
      └──────────────┘  Serving layer for BI dashboards and analytical queries
```

---

## 3. Data Quality & Business Rules Catalogue

| Entity | Quality Rule / Constraint | Threshold / Condition | Action on Failure |
|---|---|---|---|
| **All** | Primary Key Uniqueness | Unique PK per entity | Deduplicate: keep latest `ingestion_ts`, route older duplicates to `rejects/` (`duplicate_record`) |
| **All** | Non-Null Primary Key | `PK IS NOT NULL AND PK != ''` | Route to `rejects/` (`null_or_empty_pk`) |
| **Orders** | Valid ISO Order Date | ISO timestamp `yyyy-MM-dd HH:mm:ss` | Route to `rejects/` (`invalid_or_missing_order_date`) |
| **Orders** | Positive Total Amount | `total_amount > 0` | Route to `rejects/` (`negative_or_zero_amount`) |
| **Orders** | Allowed Order Status | In `['COMPLETED', 'PENDING', 'CANCELLED', 'SHIPPED', 'REFUNDED']` | Route to `rejects/` (`invalid_order_status`) |
| **Orders** | Customer Referential Integrity | `customer_id` must exist in Silver `customers` | Route to `rejects/` (`orphan_customer_id`) |
| **Order Items** | Composite Key Uniqueness | Unique `(order_id, product_id)` | Route older duplicates to `rejects/` (`duplicate_record`) |
| **Order Items** | Positive Quantity | `quantity > 0` | Route to `rejects/` (`negative_or_zero_quantity`) |
| **Order Items** | Non-Negative Unit Price | `unit_price >= 0` | Route to `rejects/` (`negative_unit_price`) |
| **Order Items** | Order Referential Integrity | `order_id` must exist in Silver `orders` | Route to `rejects/` (`orphan_order_id`) |
| **Order Items** | Product Referential Integrity | `product_id` must exist in Silver `products` | Route to `rejects/` (`orphan_product_id`) |

### Missing Values Policy (Documented Imputations)
- `customers.country` : Imputed with `'UNKNOWN'` if missing or empty.
- `products.category` : Imputed with `'Uncategorized'` if missing or empty.
- `products.product_name` : Imputed with `'Unknown Product'` if missing.
- `orders.status` : Imputed with `'PENDING'` if missing.
- `order_items.quantity`, `unit_price` : **Strictly required** (no silent imputation; invalid values rejected).

---

## 4. Gold Layer Datamarts & Revenue Logic

1. `gold_daily_sales (date, order_count, revenue)`
2. `gold_product_performance (product_id, product_name, category, quantity_sold, revenue)`
3. `gold_order_status (status, order_count, total_amount)`

### Revenue Definition & Architectural Justification
- **Source of Truth**: Line-item calculation $\text{SUM}(\text{quantity} \times \text{unit_price})$ on orders with eligible status (`COMPLETED`, `SHIPPED`).
- **Justification**:
  1. *Cross-Mart Mathematical Identity*: Guarantees that total revenue in `gold_daily_sales` perfectly matches total revenue in `gold_product_performance` ($\Delta = 0.00$).
  2. *Granular Auditability*: Line items reflect actual product prices sold and avoid order header inconsistencies.
  3. *Reconciliation Control*: `orders.total_amount` is preserved in `gold_order_status` for cross-layer variance auditing.

---

## 5. Repository Structure

```text
Ecommerce_Data_Engineering/
├── config/
│   └── config.yaml             # Central project configuration
├── dags/
│   └── ecommerce_pipeline_dag.py # Airflow DAG (P1 orchestration)
├── data/
│   ├── raw/                    # Raw CSV landing zone
│   ├── bronze/                 # Bronze Parquet (raw fidelity + audit metadata)
│   ├── silver/                 # Silver cleaned Parquet
│   │   └── rejects/            # Quarantined invalid records with reject_reason
│   ├── gold/                   # Gold aggregated analytical datamarts
│   └── streaming/              # Kafka / Simulated streaming raw & aggregated Parquet sinks
│       ├── events_raw/
│       ├── events_aggregated/
│       └── checkpoints/
├── docs/
│   ├── architecture.md         # Full platform architecture diagram & data flows
│   ├── dag_architecture.md     # Airflow DAG topology & task specifications
│   ├── data_dictionary.md      # Comprehensive data dictionary (all layers)
│   ├── recovery_procedure.md   # Failure recovery guide & operator runbook
│   └── relaunch_runbook.md     # Batch & Airflow relaunch runbook
├── hadoop/bin/                 # Windows local Hadoop native binaries (winutils.exe, hadoop.dll)
├── sql/
│   ├── schema.sql              # DDL for Gold tables (PostgreSQL / SQLite)
│   └── queries.sql             # Analytical and reconciliation queries
├── src/
│   ├── ingestion/              # Data generation, schemas, Bronze ingestion
│   │   ├── generate_data.py
│   │   ├── schemas.py
│   │   └── ingest_bronze.py
│   ├── transformations/        # Silver cleaning and Gold aggregations
│   │   ├── silver.py
│   │   └── gold.py
│   ├── quality/                # Quality validation rules & quarantine
│   │   └── rules.py
│   ├── loading/                # Idempotent relational database loader
│   │   └── load_postgres.py
│   ├── streaming/              # Kafka producer & Structured Streaming consumer
│   │   ├── producer.py
│   │   └── consumer.py
│   └── utils/                  # PySpark factory & Windows compatibility
│       ├── config.py
│       └── spark_session.py
├── tests/                      # Pytest automated test suite (23 tests)
│   ├── test_ingestion.py
│   ├── test_quality.py
│   ├── test_edge_cases.py
│   ├── test_end_to_end.py
│   ├── test_dag_failure_recovery.py
│   └── test_streaming.py
├── docker-compose.yml          # Containerized Airflow + PostgreSQL + Kafka (KRaft)
├── Dockerfile                  # Airflow image with Java OpenJDK 17 & PySpark
├── run_pipeline.py             # End-to-end batch pipeline orchestrator
├── check_env.py                # Environment health check script
├── .env.example                # Sample environment variables template
├── .gitignore                  # Git ignore rules
├── requirements.txt            # Python dependencies
└── README.md                   # Project documentation
```

---

## 6. Airflow Orchestration & Docker Stack (P1)

Batch orchestration is scheduled with Apache Airflow 2.9 in [`dags/ecommerce_pipeline_dag.py`](file:///c:/Users/LENOVO/Desktop/Ecommerce_Data_Engineering/dags/ecommerce_pipeline_dag.py).

### Linear DAG Task Pipeline
```
check_input_files ──> ingest_bronze ──> transform_silver ──> build_gold ──> load_postgres ──> quality_report
```

- **Schedule**: `@daily` (`catchup=False`).
- **Resilience**: Configured with automatic retries (`retries=2`, `retry_delay=2 minutes`).
- **Failure Recovery**: Documented runbook with step-by-step UI actions in [`docs/recovery_procedure.md`](file:///c:/Users/LENOVO/Desktop/Ecommerce_Data_Engineering/docs/recovery_procedure.md).

### Launching with Docker Compose
```powershell
# 1. Initialize environment & database migrations
docker compose up airflow-init

# 2. Start services (PostgreSQL, Airflow Webserver/Scheduler, Kafka KRaft)
docker compose up -d

# 3. Open Airflow Web UI
# URL: http://localhost:8080 (credentials: airflow / airflow)
```

---

## 7. Real-Time Streaming Demo (P2: Kafka & Spark Structured Streaming)

The streaming pipeline ingests synthetic user actions (`view`, `add_to_cart`, `purchase`, `search`, `remove_from_cart`) with fault-tolerant checkpointing and controlled anomaly injection (~5%).

### Producer (`src/streaming/producer.py`)
- Publishes JSON event payloads to Kafka topic `stream_events` (or simulated directory `data/streaming/events_raw`).
- Command:
  ```powershell
  # Simulated file-based stream:
  .\.venv\Scripts\python.exe src/streaming/producer.py --simulate --total-events 60 --events-per-second 50

  # Kafka cluster stream:
  .\.venv\Scripts\python.exe src/streaming/producer.py --bootstrap-servers localhost:9094 --total-events 500
  ```

### Consumer (`src/streaming/consumer.py`)
- Reads stream, validates against strict `EVENT_SCHEMA`, discards malformed payloads, and aggregates event counts over tumbling 1-minute windows with watermarking.
- Appends results into Parquet sink with state checkpointing.
- Command:
  ```powershell
  # Process stream in micro-batch mode:
  .\.venv\Scripts\python.exe src/streaming/consumer.py --simulate-dir data/streaming/events_raw --trigger-once

  # Verify aggregated output records:
  .\.venv\Scripts\python.exe src/streaming/consumer.py --verify-only
  ```

---

## 8. Quickstart Guide (Local Windows Execution)

### Prerequisites
- Python 3.10+ (tested on Python 3.11)
- Java OpenJDK 11 or 17 (tested on Temurin-17)
- Local Hadoop binaries (`winutils.exe` and `hadoop.dll` automatically configured in `hadoop/bin`)
- PostgreSQL (or automated SQLite fallback mode)

### 1. Execute Complete End-to-End Batch Pipeline
To run the full pipeline (Ingestion $\to$ Silver $\to$ Gold $\to$ Database) with measured performance:
```powershell
.\.venv\Scripts\python.exe run_pipeline.py
```

### 2. Execute Pipeline Steps Individually

- **Generate synthetic CSV data with controlled anomalies**:
  ```powershell
  .\.venv\Scripts\python.exe src/ingestion/generate_data.py --orders 500 --customers 100 --products 30
  ```

- **Ingest CSV to Bronze (Parquet + metadata)**:
  ```powershell
  .\.venv\Scripts\python.exe src/ingestion/ingest_bronze.py
  ```

- **Run Silver cleaning & quality quarantine**:
  ```powershell
  .\.venv\Scripts\python.exe src/transformations/silver.py
  ```

- **Build Gold analytical datamarts**:
  ```powershell
  .\.venv\Scripts\python.exe src/transformations/gold.py
  ```

- **Load Gold datamarts into database (PostgreSQL or SQLite)**:
  ```powershell
  # PostgreSQL (configured in .env):
  .\.venv\Scripts\python.exe src/loading/load_postgres.py

  # SQLite fallback:
  .\.venv\Scripts\python.exe src/loading/load_postgres.py --sqlite ecommerce.db
  ```

### 3. Run Automated Tests
```powershell
# Run the complete test suite (23 tests: ingestion, quality, edge cases, DAG recovery, streaming)
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

---

## 9. Setup From Scratch (Step-by-Step for New Users)

```powershell
# 1. Clone the repository
git clone https://github.com/<your-username>/Ecommerce_Data_Engineering.git
cd Ecommerce_Data_Engineering

# 2. Create and activate a Python virtual environment
python -m venv .venv
.\.venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Check system environment (Java JDK 11/17, Python, Spark)
python check_env.py

# 5. Run the complete pipeline in one command
python run_pipeline.py

# 6. Execute all automated tests
pytest tests/ -v
```

---

## 10. Troubleshooting Guide (Windows Specifics)

1. **Hadoop Winutils (`RawLocalFileSystem.setPermission`)**:
   - PySpark on Windows requires `winutils.exe` and `hadoop.dll` when writing Parquet directly to local NTFS disks.
   - The project includes [`src/utils/spark_session.py`](file:///c:/Users/LENOVO/Desktop/Ecommerce_Data_Engineering/src/utils/spark_session.py) which automatically injects `./hadoop/bin` into `PATH` and sets `HADOOP_HOME`.
2. **PostgreSQL Credentials & Automated Fallback**:
   - Copy `.env.example` to `.env` and configure your credentials:
     ```ini
     POSTGRES_HOST=localhost
     POSTGRES_PORT=5432
     POSTGRES_DB=ecommerce
     POSTGRES_USER=postgres
     POSTGRES_PASSWORD=your_password
     ```
   - If PostgreSQL is offline, [`load_postgres.py`](file:///c:/Users/LENOVO/Desktop/Ecommerce_Data_Engineering/src/loading/load_postgres.py) automatically provides an ACID SQLite database (`ecommerce.db`), guaranteeing end-to-end relational DDL and query execution without downtime.
3. **Kafka & Airflow Local Execution**:
   - Docker Compose is recommended for hosting Apache Airflow and Kafka in KRaft mode (no ZooKeeper required).
   - In environments where Docker is unavailable, the platform provides fallback simulation modes (`--simulate` in `producer.py` and direct execution in `consumer.py`), and test mocks in `tests/test_dag_failure_recovery.py`.

---

## 11. Known Limitations & Production Roadmap

1. **Single-Node Spark Master (`local[*]`)**:
   - *Limitation*: The PoC runs PySpark in local mode on a single workstation.
   - *Production Evolution*: Migrate to a managed distributed cluster (AWS EMR, Databricks, or Google Cloud Dataproc) with cloud object storage (S3 / GCS / ADLS Gen2) replacing local directories.
2. **Relational Serving Scaling**:
   - *Limitation*: A single PostgreSQL instance (or SQLite fallback) is used for the Gold layer.
   - *Production Evolution*: For enterprise data warehousing with billions of rows, route Gold Parquet tables directly to Snowflake, BigQuery, ClickHouse, or AWS Redshift.
3. **Streaming Watermark Trigger Semantics**:
   - *Limitation*: In Spark Structured Streaming file/Parquet sinks, output mode is restricted to `append`, which requires advancing event watermarks before closed windows are flushed to disk.
   - *Production Evolution*: Use a Delta Lake or Apache Iceberg sink supporting continuous upserts and merge-on-read in `complete` or `update` output modes.
4. **Airflow Local Executor vs Celery/Kubernetes**:
   - *Limitation*: The provided Docker Compose stack runs `LocalExecutor`.
   - *Production Evolution*: Use `KubernetesExecutor` on an EKS/GKE cluster with dynamic pod scaling and secret management via HashiCorp Vault or AWS Secrets Manager.
