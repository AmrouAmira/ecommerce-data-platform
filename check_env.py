"""
Environment Diagnostic Tool for E-Commerce Data Engineering Platform

Checks the readiness of the local development environment:
1. Python runtime & version
2. Java JDK installation & JAVA_HOME
3. PySpark installation and SparkSession capability
4. Windows Hadoop / winutils status
5. PostgreSQL client and connectivity (port 5432)
6. Docker and WSL status
7. Platform recommendations (Windows vs WSL2/Docker)
"""

import os
import platform
import shutil
import socket
import subprocess
import sys


def print_header(title: str) -> None:
    print(f"\n{'=' * 60}\n  {title}\n{'=' * 60}")


def check_python() -> bool:
    print_header("1. Python Environment")
    version = sys.version.split()[0]
    executable = sys.executable
    print(f"[*] Python Executable : {executable}")
    print(f"[*] Python Version    : {version}")

    is_valid = sys.version_info >= (3, 10)
    if is_valid:
        print("[OK] Python version is >= 3.10 (Compatible).")
    else:
        print("[FAIL] Python 3.10 or higher is required.")
    return is_valid


def check_java() -> bool:
    print_header("2. Java JDK Environment")
    java_home = os.environ.get("JAVA_HOME")
    print(f"[*] JAVA_HOME : {java_home if java_home else 'Not set in current shell'}")

    java_bin = shutil.which("java")
    if not java_bin:
        print("[FAIL] Java executable ('java') not found in PATH.")
        print("       Action required: Install OpenJDK 11 or 17 and configure JAVA_HOME & PATH.")
        return False

    print(f"[*] Java Path : {java_bin}")
    try:
        res = subprocess.run([java_bin, "-version"], capture_output=True, text=True, check=False)
        output = res.stderr or res.stdout
        first_line = output.splitlines()[0] if output.splitlines() else "Unknown"
        print(f"[*] Java Version Line : {first_line}")
        print("[OK] Java runtime is accessible.")
        return True
    except Exception as exc:
        print(f"[FAIL] Error invoking java: {exc}")
        return False


def check_pyspark() -> bool:
    print_header("3. PySpark & SparkSession")
    try:
        import pyspark
        print(f"[OK] PySpark library installed (Version: {pyspark.__version__})")
    except ImportError:
        print("[FAIL] PySpark is not installed in the active Python environment.")
        return False

    print("[*] Testing local PySpark initialization...")
    try:
        from pyspark.sql import SparkSession
        # Test basic local session
        spark = SparkSession.builder \
            .master("local[1]") \
            .appName("EnvCheck") \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        version = spark.version
        spark.stop()
        print(f"[OK] SparkSession successfully started and stopped (Spark {version}).")
        return True
    except Exception as exc:
        print(f"[WARN] SparkSession local initialization encountered an issue: {exc}")
        print("       Note: On native Windows, local network/socket sandboxing or missing")
        print("       Hadoop native libraries (winutils.exe / hadoop.dll) may affect local execution.")
        return False


def check_hadoop_windows() -> bool:
    print_header("4. Windows Hadoop / winutils Diagnostic")
    if platform.system() != "Windows":
        print("[INFO] Non-Windows OS detected: Hadoop winutils is not required on Linux/macOS.")
        return True

    hadoop_home = os.environ.get("HADOOP_HOME")
    project_hadoop = os.path.join(os.path.dirname(__file__), "hadoop")
    if not hadoop_home and os.path.exists(project_hadoop):
        hadoop_home = project_hadoop
        print(f"[*] HADOOP_HOME : Local repository path detected ({hadoop_home})")
    else:
        print(f"[*] HADOOP_HOME : {hadoop_home if hadoop_home else 'Not set'}")

    winutils_found = False
    if hadoop_home:
        winutils_path = os.path.join(hadoop_home, "bin", "winutils.exe")
        if os.path.exists(winutils_path):
            print(f"[OK] Found winutils.exe at {winutils_path}")
            winutils_found = True
        else:
            print(f"[WARN] winutils.exe not found at expected path: {winutils_path}")
    else:
        print("[WARN] HADOOP_HOME is not set.")

    if not winutils_found:
        print("       Diagnostic:")
        print("       - PySpark running natively on Windows requires 'winutils.exe' and 'hadoop.dll'")
        print("         when writing files directly to local NTFS disks (RawLocalFileSystem.setPermission).")
        print("       - Recommended solution: Use Docker Desktop or WSL2 to run Spark/Airflow without Windows friction.")
    return winutils_found


def check_postgres() -> bool:
    print_header("5. PostgreSQL Database Connectivity")
    psql_bin = shutil.which("psql")
    print(f"[*] 'psql' CLI tool : {'Found (' + psql_bin + ')' if psql_bin else 'Not found in PATH (optional)'}")

    # Test TCP port 5432
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = int(os.environ.get("POSTGRES_PORT", 5432))
    print(f"[*] Testing TCP connection to PostgreSQL ({host}:{port})...")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(2.0)
    try:
        result = sock.connect_ex((host, port))
        if result == 0:
            print(f"[OK] Successfully connected to PostgreSQL port {port} on {host}.")
            return True
        else:
            print(f"[INFO] PostgreSQL port {port} on {host} is currently closed.")
            print("       (Normal if PostgreSQL Docker container is not yet started).")
            return False
    except Exception as exc:
        print(f"[INFO] Could not probe PostgreSQL: {exc}")
        return False
    finally:
        sock.close()


def check_docker_and_wsl() -> None:
    print_header("6. Containerization & Subsystem (Docker / WSL)")
    docker_bin = shutil.which("docker")
    if docker_bin:
        print(f"[*] Docker CLI : Found at {docker_bin}")
        try:
            res = subprocess.run([docker_bin, "--version"], capture_output=True, text=True, check=False)
            print(f"    Version   : {res.stdout.strip()}")
        except Exception:
            pass
    else:
        print("[WARN] Docker CLI not found in PATH.")

    wsl_bin = shutil.which("wsl")
    if wsl_bin:
        print(f"[*] WSL CLI    : Found at {wsl_bin}")
    else:
        print("[INFO] WSL CLI not found.")


def print_recommendations() -> None:
    print_header("7. Architectural & OS Recommendations")
    print("""
[RECOMMENDATION FOR WINDOWS WORKSTATIONS]
1. Airflow Orchestration (P1):
   - Apache Airflow does NOT support native Windows execution (relies on POSIX signals
     and fork()). Docker Desktop (or WSL2) is REQUIRED for running the Airflow scheduler/webserver.

2. Kafka & Streaming (P2):
   - Apache Kafka runs much more reliably in a containerized Linux environment than natively on Windows.

3. PySpark & Parquet:
   - Option A (Docker / WSL2) [RECOMMENDED]:
     Run Spark jobs inside containers or WSL2 Ubuntu to eliminate Hadoop winutils.exe / hadoop.dll
     file permission issues completely.
   - Option B (Native Windows):
     Configure HADOOP_HOME pointing to a directory with winutils.exe and hadoop.dll, or use
     containerized orchestration for production-grade pipelines.
""")


def main():
    print("\n" + "#" * 60)
    print("  E-Commerce Data Platform - Environment Health Check")
    print("#" * 60)

    py_ok = check_python()
    java_ok = check_java()
    spark_ok = check_pyspark()
    hadoop_ok = check_hadoop_windows()
    pg_ok = check_postgres()
    check_docker_and_wsl()
    print_recommendations()

    print("\n" + "=" * 60)
    print("  SUMMARY")
    print("=" * 60)
    print(f"  Python 3.10+      : {'[OK]' if py_ok else '[FAIL]'}")
    print(f"  Java Runtime      : {'[OK]' if java_ok else '[FAIL]'}")
    print(f"  PySpark Installed : {'[OK]' if spark_ok else '[WARN]'}")
    print(f"  Hadoop Winutils   : {'[OK]' if hadoop_ok else '[WARN (Windows specific)]'}")
    print(f"  PostgreSQL Server : {'[ONLINE]' if pg_ok else '[OFFLINE (Start container when needed)]'}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    main()

