# Airflow DAG Failure & Recovery Procedure

This document provides a standard operating procedure (SOP) for investigating, diagnosing, and resolving task failures in the `ecommerce_batch_pipeline` DAG.

---

## 1. Overview of Failure Handling Architecture

The pipeline uses strict linear task dependencies:
$$\text{check\_input\_files} \longrightarrow \text{ingest\_bronze} \longrightarrow \text{transform\_silver} \longrightarrow \text{build\_gold} \longrightarrow \text{load\_postgres} \longrightarrow \text{quality\_report}$$

- **Fail-Fast Philosophy**: If upstream data is missing, corrupted, or unreachable, execution halts immediately at the earliest possible stage without modifying or corrupting downstream layers.
- **Automatic Retries**: Each task has `retries=2` and `retry_delay=timedelta(minutes=1)`. Transient errors (e.g., temporary database connection drops) automatically retry up to twice before entering the `failed` state.
- **Idempotence**: Every task is idempotent. Rerunning a task produces the exact same state without duplicating rows or skewing aggregates.

---

## 2. Failure Scenarios & Diagnosis

### Scenario A: Missing or Empty Raw CSV File
- **Failing Task**: `check_input_files`
- **Symptom**: Task fails with `FileNotFoundError: Missing required raw CSV file(s) in data/raw: ['customers.csv']` or `ValueError: Source file ... is empty (0 bytes)`.
- **Diagnostic in Airflow UI**:
  1. Open Airflow Webserver: [http://localhost:8080](http://localhost:8080).
  2. Navigate to `ecommerce_batch_pipeline` $\to$ **Grid** view.
  3. Click the red box corresponding to `check_input_files`.
  4. Select the **Log** tab to read the exception stack trace.

```text
[SCREENSHOT PLACEHOLDER]
docs/screenshots/01_airflow_failed_task_log.png
Description: Airflow UI showing red failed task 'check_input_files' with error log.
```

---

## 3. Step-by-Step Recovery Procedure

### Step 1: Fix the Root Cause
Restore the missing file or re-generate synthetic source data:
```powershell
.\.venv\Scripts\python.exe src/ingestion/generate_data.py --orders 500 --customers 100 --products 30
```

### Step 2: Clear Task Instance in Airflow Webserver
Rather than re-triggering an entire DAG run from scratch:
1. In the **Grid** or **Graph** view, click the failed task (`check_input_files`).
2. In the right panel, click the **Clear** button.
3. In the confirmation dialog, ensure **Downstream** is checked so subsequent tasks run once this task succeeds.
4. Click **Clear**.

```text
[SCREENSHOT PLACEHOLDER]
docs/screenshots/02_airflow_clear_task_instance.png
Description: Modal dialog in Airflow UI with 'Downstream' checked, clearing task instance to retry.
```

### Step 3: Verify Resumed Execution
1. Airflow Scheduler sets `check_input_files` to `queued` $\to$ `running` $\to$ `success`.
2. Downstream tasks (`ingest_bronze`, `transform_silver`, `build_gold`, `load_postgres`, `quality_report`) execute sequentially.
3. Confirm all task boxes turn green (`success`).

```text
[SCREENSHOT PLACEHOLDER]
docs/screenshots/03_airflow_recovered_dag_run.png
Description: Airflow UI Grid view showing all 6 tasks in green 'success' state after recovery.
```

---

## 4. Scenario B: Database Unreachable or Password Error
- **Failing Task**: `load_postgres`
- **Symptom**: Connection error to PostgreSQL.
- **Remediation**:
  1. Verify PostgreSQL container status: `docker compose ps postgres`.
  2. If credentials changed, update `.env` or set Airflow Connection `postgres_default`.
  3. Clear task instance `load_postgres` (without needing to clear upstream Spark tasks `bronze`, `silver`, `gold`).
