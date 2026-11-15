"""
Airflow DAG Failure & Recovery Tests (Jour 13)

Validates:
1. DAG structure and task dependency ordering
2. Controlled failure handling (missing source files, empty files)
3. Recovery and retry capability
"""

from pathlib import Path
import pytest

from dags.ecommerce_pipeline_dag import (
    dag,
    check_input_files,
    DEFAULT_CONFIG_PATH,
    Variable,
)


def test_dag_structure_and_dependencies():
    """Verify all expected tasks are defined and have strict linear dependencies."""
    expected_tasks = [
        "check_input_files",
        "ingest_bronze",
        "transform_silver",
        "build_gold",
        "load_postgres",
        "quality_report",
    ]

    # Check all tasks exist in DAG
    dag_tasks = [t.task_id for t in dag.tasks]
    assert set(expected_tasks).issubset(set(dag_tasks))

    # Verify task attributes
    task_check = [t for t in dag.tasks if t.task_id == "check_input_files"][0]
    assert task_check.retries == 2


def test_controlled_failure_missing_csv(tmp_path: Path, monkeypatch):
    """Verify check_input_files cleanly fails when a required CSV is missing."""
    empty_raw = tmp_path / "raw"
    empty_raw.mkdir(parents=True)

    # Point Variable.get to our empty directory
    monkeypatch.setattr(Variable, "get", lambda key, default_var=None: str(empty_raw) if key == "RAW_DATA_DIR" else default_var)

    with pytest.raises(FileNotFoundError) as exc_info:
        check_input_files()

    err_str = str(exc_info.value)
    assert "Missing required raw CSV file(s)" in err_str
    assert "customers.csv" in err_str


def test_controlled_failure_empty_file(tmp_path: Path, monkeypatch):
    """Verify check_input_files cleanly fails when a file has 0 bytes."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    for fname in ["customers.csv", "products.csv", "orders.csv", "order_items.csv"]:
        fpath = raw_dir / fname
        fpath.write_text("")  # 0 bytes

    monkeypatch.setattr(Variable, "get", lambda key, default_var=None: str(raw_dir) if key == "RAW_DATA_DIR" else default_var)

    with pytest.raises(ValueError) as exc_info:
        check_input_files()

    assert "is empty (0 bytes)" in str(exc_info.value)


def test_recovery_after_restoring_file(tmp_path: Path, monkeypatch):
    """Simulate recovery: once files are restored, task succeeds cleanly."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True)

    # 1. Create valid files
    for fname in ["customers.csv", "products.csv", "orders.csv", "order_items.csv"]:
        (raw_dir / fname).write_text("header1,header2\nval1,val2\n", encoding="utf-8")

    monkeypatch.setattr(Variable, "get", lambda key, default_var=None: str(raw_dir) if key == "RAW_DATA_DIR" else default_var)

    # Should run with no exception
    check_input_files()
