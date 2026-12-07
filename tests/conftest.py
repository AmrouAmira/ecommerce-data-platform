"""
Global Pytest Configuration & Session-Scoped Spark Fixture

Initializes a single, shared SparkSession across the entire test session to avoid
JVM gateway restart overhead and Windows port reuse contention.
"""

import pytest
from pyspark.sql import SparkSession
from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Session-scoped SparkSession fixture shared by all test modules."""
    session = get_spark_session(app_name="EcommerceTestSuite")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
