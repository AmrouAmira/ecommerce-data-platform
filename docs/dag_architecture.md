# Apache Airflow DAG Architecture : `ecommerce_batch_pipeline`

## 1. Overview
The `ecommerce_batch_pipeline` orchestrates the complete Medallion batch pipeline. It enforces strict linear task dependencies, resilient retry policies, and transparent quality auditing.

- **DAG ID** : `ecommerce_batch_pipeline`
- **Schedule** : `@daily` (midnight UTC)
- **Catchup** : `False` (avoids unexpected historical backfilling)
- **Max Active Runs** : `1` (prevents concurrency conflicts on Parquet writes)
- **Retries** : `2` retries with `1` minute delay (`retry_delay: timedelta(minutes=1)`)

---

## 2. DAG Task Graph & Flow

```mermaid
flowchart LR
    T1["1. check_input_files\n(Landing zone audit)"] --> T2["2. ingest_bronze\n(CSV to Bronze Parquet)"]
    T2 --> T3["3. transform_silver\n(Clean + Quality Quarantine)"]
    T3 --> T4["4. build_gold\n(Analytical Datamarts)"]
    T4 --> T5["5. load_postgres\n(Idempotent Relational Load)"]
    T5 --> T6["6. quality_report\n(Audit Reconciliation Summary)"]

    style T1 fill:#4a90e2,stroke:#1d5bbf,color:#fff
    style T2 fill:#cd7f32,stroke:#8c5620,color:#fff
    style T3 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style T4 fill:#f39c12,stroke:#d68910,color:#fff
    style T5 fill:#2ecc71,stroke:#27ae60,color:#fff
    style T6 fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## 3. Tasks Specifications

| Task ID | Operator | Source Module / Callable | Description |
|---|---|---|---|
| `check_input_files` | `PythonOperator` | `dags.ecommerce_pipeline_dag:check_input_files` | Checks that all 4 raw CSV files exist and are not empty ($> 0$ bytes) in `data/raw/`. Fails fast if any file is missing. |
| `ingest_bronze` | `PythonOperator` | `src.ingestion.ingest_bronze:run_bronze_ingestion` | Ingests CSVs into Bronze Parquet using strict `StructType` schemas and appends audit metadata (`ingestion_ts`, `source_file`). |
| `transform_silver` | `PythonOperator` | `src.transformations.silver:run_silver_pipeline` | Applies trimming, ISO timestamp conversion, documented missing value imputation, deduplication (latest `ingestion_ts`), and routes invalid rows to `data/silver/rejects/`. |
| `build_gold` | `PythonOperator` | `src.transformations.gold:run_gold_pipeline` | Builds business datamarts (`gold_daily_sales`, `gold_product_performance`, `gold_order_status`) with reconciled revenue logic. |
| `load_postgres` | `PythonOperator` | `src.loading.load_postgres:run_postgres_loading` | Idempotent loading (`TRUNCATE + INSERT`) into PostgreSQL (or SQLite fallback) and validates row counts and revenue match Parquet. |
| `quality_report` | `PythonOperator` | `dags.ecommerce_pipeline_dag:generate_quality_report` | Audits quarantine directories, summarizes rejected record counts, and emits the final quality report. |

---

## 4. Parameterization & Airflow Variables

Tasks read configuration through Airflow Variables (with fallbacks to `config/config.yaml` and environment variables):

- `RAW_DATA_DIR` : Path to raw CSV files (default: `data/raw`)
- `CONFIG_PATH` : Path to project configuration (default: `config/config.yaml`)
- `GOLD_DATA_DIR` : Path to Gold Parquet files (default: `data/gold`)
- `SCHEMA_PATH` : Path to SQL DDL schema (default: `sql/schema.sql`)
- `SQLITE_FALLBACK` : Path to local SQLite database if PostgreSQL is not used (default: `ecommerce.db`)
