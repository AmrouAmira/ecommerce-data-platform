# Official Platform Benchmark & Hardware Performance Report

## 1. Test Environment & Hardware Specifications

- **Operating System** : Windows 10 (10.0.26200)
- **Processor (CPU)** : Intel64 Family 6 Model 183 Stepping 1, GenuineIntel (20 logical cores)
- **Physical RAM** : 15.7 GB
- **Python Version** : 3.11.9
- **Java Runtime** : openjdk version "17.0.20.1" 2026-08-18
- **PySpark Version** : 4.2.0

## 2. Real Execution Measurements

| Pipeline Stage | Scope / Entity | Rows Read | Rows Written | Rows Rejected | Measured Duration | Throughput (Rows/sec) |
|---|---|---|---|---|---|---|
| **1. Bronze Ingestion** | All 4 CSV Entities | 1930 | 1930 | 0 | **6.82 s** | 282.8 r/s |
| **2. Silver Transformation** | Cleaned + Rejects | 1930 | 1631 | 299 | **11.18 s** | 172.6 r/s |
| **3. Gold Analytical Datamarts** | Daily / Product / Status | 1631 | 172 | 0 | **4.23 s** | 385.8 r/s |
| **4. Relational Serving Load** | PostgreSQL / SQLite | 172 | 172 | 0 | **0.12 s** | 1417.0 r/s |

> **Total End-to-End Pipeline Execution Time**: **22.61 seconds**
>
> *Note: All durations are measured in real time on the actual host machine. No performance numbers are simulated.*