"""
Automated Hardware Benchmark & Pipeline Performance Script (Jour 19)

Executes the end-to-end pipeline, profiles hardware specifications of the host machine,
and produces a rigorous benchmark report detailing exact rows read, written, rejected,
and real durations measured via time.perf_counter().
"""

import os
from pathlib import Path
import platform
import subprocess
import sys
import time
from typing import Dict, List

# Ensure project root is in sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pyspark
from src.ingestion.generate_data import generate_all_data
from src.ingestion.ingest_bronze import run_bronze_ingestion
from src.loading.load_postgres import run_postgres_loading
from src.transformations.gold import run_gold_pipeline
from src.transformations.silver import run_silver_pipeline
from src.utils.spark_session import get_spark_session


def get_hardware_specs() -> Dict[str, str]:
    """Inspect and format host machine hardware and runtime environment specs."""
    cpu_count = os.cpu_count() or 1
    cpu_name = platform.processor() or "Unknown CPU"

    # Memory inspection on Windows
    total_ram_gb = "N/A"
    try:
        import ctypes
        class MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("sullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]
        stat = MEMORYSTATUSEX()
        stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat))
        total_ram_gb = f"{stat.ullTotalPhys / (1024 ** 3):.1f} GB"
    except Exception:
        pass

    # Java JDK version
    java_version = "Unknown"
    try:
        res = subprocess.run(["java", "-version"], capture_output=True, text=True, check=False)
        out = res.stderr or res.stdout
        for line in out.splitlines():
            if "version" in line:
                java_version = line.strip()
                break
    except Exception:
        pass

    return {
        "os": f"{platform.system()} {platform.release()} ({platform.version()})",
        "cpu": f"{cpu_name} ({cpu_count} logical cores)",
        "ram": total_ram_gb,
        "python": sys.version.split()[0],
        "java": java_version,
        "pyspark": pyspark.__version__,
    }


def run_benchmark() -> None:
    """Run full benchmark, capture real execution times, and output report."""
    print("=" * 88)
    print("      E-COMMERCE DATA PLATFORM - HARDWARE PROFILING & PIPELINE BENCHMARK")
    print("=" * 88)

    specs = get_hardware_specs()
    print(f"Host OS       : {specs['os']}")
    print(f"Processor     : {specs['cpu']}")
    print(f"Physical RAM  : {specs['ram']}")
    print(f"Python Runtime: {specs['python']}")
    print(f"Java Runtime  : {specs['java']}")
    print(f"PySpark Engine: {specs['pyspark']}")
    print("-" * 88)

    # 1. Regenerate fresh raw dataset
    print("[1/5] Generating fresh synthetic CSV dataset (500 orders, 100 cust, 30 prod, 5% anomalies)...")
    generate_all_data(output_dir="data/raw", num_orders=500, num_customers=100, num_products=30, anomaly_rate=0.05, seed=42)

    # 2. Run Spark Batch Pipeline
    spark = get_spark_session(app_name="BenchmarkPipeline")
    spark.sparkContext.setLogLevel("ERROR")

    stages: List[Dict] = []
    total_start = time.perf_counter()

    try:
        # Stage 1: Bronze
        print("[2/5] Running Stage 1: CSV -> Bronze Ingestion...")
        t0 = time.perf_counter()
        b_res = run_bronze_ingestion(spark=spark)
        b_dur = time.perf_counter() - t0
        b_read = sum(m["read"] for m in b_res.values())
        b_written = sum(m["written"] for m in b_res.values())
        b_rejected = sum(m["rejected"] for m in b_res.values())
        stages.append({
            "stage": "1. Bronze Ingestion",
            "scope": "All 4 CSV Entities",
            "read": b_read,
            "written": b_written,
            "rejected": b_rejected,
            "duration": b_dur,
        })

        # Stage 2: Silver
        print("[3/5] Running Stage 2: Bronze -> Silver Quality & Quarantine...")
        t0 = time.perf_counter()
        s_res = run_silver_pipeline(spark=spark)
        s_dur = time.perf_counter() - t0
        s_read = sum(m["read"] for m in s_res.values())
        s_written = sum(m["written"] for m in s_res.values())
        s_rejected = sum(m["rejected"] for m in s_res.values())
        stages.append({
            "stage": "2. Silver Transformation",
            "scope": "Cleaned + Rejects",
            "read": s_read,
            "written": s_written,
            "rejected": s_rejected,
            "duration": s_dur,
        })

        # Stage 3: Gold
        print("[4/5] Running Stage 3: Silver -> Gold Datamarts...")
        t0 = time.perf_counter()
        g_res = run_gold_pipeline(spark=spark)
        g_dur = time.perf_counter() - t0
        g_written = sum(m["rows"] for m in g_res.values())
        stages.append({
            "stage": "3. Gold Analytical Datamarts",
            "scope": "Daily / Product / Status",
            "read": s_written,
            "written": g_written,
            "rejected": 0,
            "duration": g_dur,
        })

    finally:
        spark.stop()

    # Stage 4: Relational Load
    print("[5/5] Running Stage 4: Gold Parquet -> Relational Database Loading...")
    t0 = time.perf_counter()
    pg_res = run_postgres_loading(sqlite_fallback="ecommerce.db")
    l_dur = time.perf_counter() - t0
    l_written = sum(m["rows"] for m in pg_res.values())
    stages.append({
        "stage": "4. Relational Serving Load",
        "scope": "PostgreSQL / SQLite",
        "read": g_written,
        "written": l_written,
        "rejected": 0,
        "duration": l_dur,
    })

    total_duration = time.perf_counter() - total_start

    # Build Markdown Report
    report_lines = [
        "# Official Platform Benchmark & Hardware Performance Report",
        "",
        "## 1. Test Environment & Hardware Specifications",
        "",
        f"- **Operating System** : {specs['os']}",
        f"- **Processor (CPU)** : {specs['cpu']}",
        f"- **Physical RAM** : {specs['ram']}",
        f"- **Python Version** : {specs['python']}",
        f"- **Java Runtime** : {specs['java']}",
        f"- **PySpark Version** : {specs['pyspark']}",
        "",
        "## 2. Real Execution Measurements",
        "",
        "| Pipeline Stage | Scope / Entity | Rows Read | Rows Written | Rows Rejected | Measured Duration | Throughput (Rows/sec) |",
        "|---|---|---|---|---|---|---|",
    ]

    print("\n" + "=" * 96)
    print("                            OFFICIAL BENCHMARK RESULTS")
    print("=" * 96)
    print(f"{'Pipeline Stage':<28} | {'Read':>6} | {'Written':>7} | {'Rejected':>8} | {'Duration':>8} | {'Throughput':>12}")
    print("-" * 96)

    for st in stages:
        throughput = f"{st['read'] / st['duration']:.1f} r/s" if st['duration'] > 0 else "N/A"
        print(f"{st['stage']:<28} | {st['read']:>6d} | {st['written']:>7d} | {st['rejected']:>8d} | {st['duration']:>7.2f}s | {throughput:>12}")
        report_lines.append(
            f"| **{st['stage']}** | {st['scope']} | {st['read']} | {st['written']} | {st['rejected']} | **{st['duration']:.2f} s** | {throughput} |"
        )

    print("=" * 96)
    print(f" TOTAL END-TO-END PIPELINE RUNTIME : {total_duration:.2f} seconds")
    print("=" * 96)

    report_lines.extend([
        "",
        f"> **Total End-to-End Pipeline Execution Time**: **{total_duration:.2f} seconds**",
        ">",
        "> *Note: All durations are measured in real time on the actual host machine. No performance numbers are simulated.*",
    ])

    report_path = PROJECT_ROOT / "docs" / "benchmark_report.md"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(report_lines))

    print(f"\n[OK] Benchmark report successfully generated at: {report_path}")


if __name__ == "__main__":
    run_benchmark()
