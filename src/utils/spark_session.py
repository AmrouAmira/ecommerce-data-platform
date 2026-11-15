"""
SparkSession Factory with Windows Compatibility

Configures SparkSession with optimal local parameters:
- Automatically detects local Hadoop/winutils binaries if on Windows.
- Binds driver to localhost (127.0.0.1) for sandbox and firewall stability.
- Aligns Python worker executable with active virtual environment (sys.executable).
"""

import os
import platform
import sys
from pathlib import Path
from pyspark.sql import SparkSession


def configure_windows_hadoop() -> None:
    """Configure HADOOP_HOME and PATH if local hadoop directory is present on Windows."""
    if platform.system() == "Windows":
        project_root = Path(__file__).resolve().parents[2]
        local_hadoop = project_root / "hadoop"
        if local_hadoop.exists() and not os.environ.get("HADOOP_HOME"):
            os.environ["HADOOP_HOME"] = str(local_hadoop)
            hadoop_bin = str(local_hadoop / "bin")
            if hadoop_bin not in os.environ.get("PATH", ""):
                os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")

        # Ensure Python workers use the current Python interpreter
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def get_spark_session(app_name: str = "EcommerceDataPlatform", master: str = "local[*]") -> SparkSession:
    """Build or retrieve a configured SparkSession."""
    configure_windows_hadoop()

    spark = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark

