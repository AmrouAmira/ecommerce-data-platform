# E-Commerce Data Engineering Platform

A modular, production-ready Proof of Concept (PoC) for an end-to-end data platform built on an individual local Windows workstation over 4 weeks.

## 1. Project Objectives & Scope

The goal of this platform is to reliably ingest, transform, validate, and serve e-commerce transactional data using modern data engineering patterns.

### Architecture Priorities
- **P0 (Critical Baseline)**: Batch pipeline (CSV $\to$ Bronze $\to$ Silver $\to$ Gold Parquet) $\to$ PostgreSQL serving layer + Automated unit/data tests + Complete documentation.
- **P1 (Orchestration & Observability)**: Apache Airflow DAG scheduling, structured logging, row counting, and data quality metrics.
- **P2 (Near-Real-Time & Packaging)**: Apache Kafka event producer + Spark Structured Streaming ingestion demo + Docker containerization.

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
             │ Ingestion with explicit schemas + metadata (ingestion_ts, source_file)
             ▼
      ┌──────────────┐
      │    Bronze    │  data/bronze/<entity>/*.parquet
      └──────┬───────┘  Append-only, immutable raw history in Parquet
             │ Cleaning, deduplication, schema validation, anomaly quarantine
             ▼
      ┌──────────────┐
      │    Silver    │  data/silver/<entity>/*.parquet
      └──────┬───────┘  Cleaned, validated, normalized tabular data
             │ Aggregations, business metrics, star-schema modeling
             ▼
      ┌──────────────┐
      │     Gold     │  data/gold/<metric>/*.parquet  -->  PostgreSQL
      └──────────────┘  Curated analytical datamarts for reporting and BI
```

### Layer Details
1. **Raw Layer (`data/raw/`)**:
   - Source CSV files (`customers`, `products`, `orders`, `order_items`).
   - May contain malformed rows, duplicates, or negative values.
2. **Bronze Layer (`data/bronze/`)**:
   - Format: Apache Parquet.
   - Preserves source fidelity without silent drops.
   - Enriches each record with audit metadata: `ingestion_ts` (UTC timestamp) and `source_file` (origin filename).
3. **Silver Layer (`data/silver/`)**:
   - Deduplicated, typed, and validated.
   - Rejections and anomalies are flagged or routed to quarantine, never discarded silently.
4. **Gold Layer (`data/gold/` & PostgreSQL)**:
   - Aggregated business marts (daily sales, customer lifetime value, top categories).
   - Exported to PostgreSQL tables for downstream analytics and BI queries.

---

## 3. Acceptance Criteria (Phase 1)

1. **Determinism & Reproducibility**:
   - Synthetic data generation uses a fixed seed (`42`) and configurable volumes.
2. **Explicit PySpark Schemas**:
   - No automatic schema inference (`inferSchema=False`). All types (`StructType`) are strictly defined.
3. **Auditability & Observability**:
   - Every processing step reports exact metrics: rows read, rows written, rows quarantined/rejected.
   - No silent data modifications or deletions.
4. **Environment Portability**:
   - Clean execution on Windows workstations via Python 3.11+, OpenJDK 17+, and PySpark.
   - Containerized dependencies (PostgreSQL, Kafka, Airflow) via Docker Desktop / WSL2.
5. **Automated Testing**:
   - Unit tests covering ingestion, schema adherence, and row count reconciliations executed via `pytest`.

---

## 4. Repository Structure

```text
Ecommerce_Data_Engineering/
├── config/
│   └── config.yaml             # Central project configuration
├── data/
│   ├── raw/                    # Raw CSV landing zone
│   ├── bronze/                 # Bronze Parquet (with audit metadata)
│   ├── silver/                 # Silver cleaned Parquet
│   └── gold/                   # Gold aggregated Parquet
├── src/
│   ├── ingestion/              # Data generation, schemas, and Bronze ingestion
│   │   ├── generate_data.py
│   │   ├── schemas.py
│   │   └── ingest_bronze.py
│   ├── transformations/        # Silver and Gold transformations
│   ├── quality/                # Great Expectations / schema validation rules
│   └── streaming/              # Kafka producer & Spark Structured Streaming
├── sql/                        # DDL and analytical SQL queries
├── dags/                       # Apache Airflow DAG definitions
├── tests/                      # pytest test suite
├── docs/                       # Architecture diagrams & documentation
├── .env.example                # Sample environment variables (no committed secrets)
├── .gitignore                  # Git ignore rules
├── requirements.txt            # Python dependencies
└── README.md                   # Project documentation
```

---

## 5. Quickstart Guide (Local Windows Environment)

### Prerequisites
- Python 3.10+ (tested on Python 3.11)
- Java OpenJDK 11 or 17 (set `JAVA_HOME`)
- PySpark 3.5+
- Docker Desktop (recommended for PostgreSQL, Airflow, Kafka)

### Setup Instructions
1. **Clone the repository and navigate into it**:
   ```bash
   git clone <repo_url>
   cd Ecommerce_Data_Engineering
   ```

2. **Create and activate a virtual environment**:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

3. **Install dependencies**:
   ```powershell
   pip install -r requirements.txt
   ```

4. **Verify environment health**:
   ```powershell
   python check_env.py
   ```

5. **Generate synthetic dataset**:
   ```powershell
   python src/ingestion/generate_data.py
   ```

6. **Run Bronze ingestion**:
   ```powershell
   python src/ingestion/ingest_bronze.py
   ```

7. **Run test suite**:
   ```powershell
   pytest tests/
   ```

