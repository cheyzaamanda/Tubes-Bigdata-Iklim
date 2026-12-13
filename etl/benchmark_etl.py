"""
Tugas Besar Big Data — Bagian IV (Bagian 9): Eksperimen & Benchmark Pipeline ETL
Menjalankan protokol eksperimen yang identik dengan elt/benchmark_elt.py:
1. Uji skalabilitas pada 25%, 50%, 75% data.
2. Pengukuran berulang 3x pada 100% data -> hitung rata-rata & simpangan baku (std dev).
3. Mencatat waktu per tahap (extract, transform, validate, load, end-to-end),
   penggunaan memori puncak (psutil + tracemalloc), ukuran tabel schema `etl` di PostgreSQL,
   dan status 6 aturan validasi -> disimpan ke `logs/etl_benchmark_summary.csv`.
"""

from __future__ import annotations

import os
import platform
import statistics
import sys
import time
import tracemalloc
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psutil
import psycopg

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ETL_DIR = PROJECT_ROOT / "etl"
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(ETL_DIR))

from etl.extract import extract_etl_source1, extract_etl_source2  # noqa: E402
from etl.transform import run_transform  # noqa: E402
from etl.validate import validate_data  # noqa: E402
from etl.load import DB, load_to_postgres  # noqa: E402

LOGS_DIR = PROJECT_ROOT / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)


def get_etl_schema_size_mb() -> float:
    """Mengukur total ukuran penyimpanan (MB) seluruh tabel di schema `etl` PostgreSQL."""
    sql = """
    SELECT COALESCE(
        ROUND(SUM(pg_total_relation_size(quote_ident(schemaname) || '.' || quote_ident(tablename))) / (1024.0 * 1024.0), 3),
        0
    )
    FROM pg_tables
    WHERE schemaname = 'etl';
    """
    with psycopg.connect(**DB) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return float(cur.fetchone()[0] or 0.0)


def run_single_etl_experiment(sample_ratio: float = 1.0, inject_dup_pct: float = 0.005) -> dict:
    """Menjalankan 1 putaran penuh ETL (Extract -> Transform -> Validate -> Load) dengan pencatatan metrik."""
    proc = psutil.Process(os.getpid())
    tracemalloc.start()
    t_total_start = time.perf_counter()

    # 1. EXTRACT
    t0 = time.perf_counter()
    df_climate = extract_etl_source1()
    df_station = extract_etl_source2()
    if 0 < sample_ratio < 1.0:
        df_climate = df_climate.iloc[: int(len(df_climate) * sample_ratio)].copy()
    if inject_dup_pct > 0:
        n_dups = int(len(df_climate) * inject_dup_pct)
        df_climate = pd.concat([df_climate, df_climate.sample(n=n_dups, random_state=42)], ignore_index=True)
    dur_extract = time.perf_counter() - t0
    raw_climate_rows = len(df_climate)
    peak_rss_mb = proc.memory_info().rss / (1024 * 1024)

    # 2. TRANSFORM
    t0 = time.perf_counter()
    df_enriched, df_station_out, _ = run_transform(climate=df_climate, station=df_station)
    dur_transform = time.perf_counter() - t0
    peak_rss_mb = max(peak_rss_mb, proc.memory_info().rss / (1024 * 1024))

    # 3. VALIDATE
    t0 = time.perf_counter()
    val_df = validate_data(df_enriched, df_station_out)
    dur_validate = time.perf_counter() - t0
    all_pass = bool((val_df["status"] == "PASS").all())

    # 4. LOAD
    t0 = time.perf_counter()
    load_res = load_to_postgres(df_enriched, df_station_out)
    dur_load = time.perf_counter() - t0
    peak_rss_mb = max(peak_rss_mb, proc.memory_info().rss / (1024 * 1024))

    dur_end_to_end = time.perf_counter() - t_total_start
    _, peak_traced_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    storage_etl_mb = get_etl_schema_size_mb()

    result = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sample_ratio": sample_ratio,
        "raw_climate_rows": raw_climate_rows,
        "etl_fact_rows": int(load_res["fact_rows"]),
        "extract_s": round(dur_extract, 3),
        "transform_s": round(dur_transform, 3),
        "validate_s": round(dur_validate, 3),
        "load_s": round(dur_load, 3),
        "end_to_end_s": round(dur_end_to_end, 3),
        "peak_python_mem_mb": round(peak_rss_mb, 2),
        "peak_tracemalloc_mb": round(peak_traced_bytes / (1024 * 1024), 2),
        "storage_etl_mb": round(storage_etl_mb, 3),
        "validation_all_pass": all_pass,
    }
    print(
        f"  [ETL {int(sample_ratio*100):3d}%] Fact={result['etl_fact_rows']:,} | "
        f"Extract={result['extract_s']:.2f}s | Transform={result['transform_s']:.2f}s | "
        f"Load={result['load_s']:.2f}s | Total={result['end_to_end_s']:.2f}s | "
        f"Mem={result['peak_python_mem_mb']:.1f}MB | DB={result['storage_etl_mb']:.2f}MB | Pass={all_pass}"
    )
    return result


def run_benchmark(repeats_full: int = 3) -> None:
    print("=== SPESIFIKASI LINGKUNGAN EKSPERIMEN ETL ===")
    print(f"OS         : {platform.platform()}")
    print(f"Python     : {platform.python_version()}")
    print(f"CPU Cores  : {psutil.cpu_count(logical=True)} logical / {psutil.cpu_count(logical=False)} physical")
    print(f"Total RAM  : {psutil.virtual_memory().total / (1024**3):.2f} GB\n")

    records = []

    # 1. Uji Skalabilitas: 25%, 50%, 75%
    for ratio in (0.25, 0.50, 0.75):
        print(f"--- Uji Skalabilitas ETL ({int(ratio * 100)}% data) ---")
        res = run_single_etl_experiment(sample_ratio=ratio)
        res["experiment_group"] = f"scalability_{int(ratio * 100)}pct"
        records.append(res)

    # 2. Pengukuran Berulang 3x pada 100% Data
    full_times = []
    for run_no in range(1, repeats_full + 1):
        print(f"--- Pengukuran Berulang ETL 100% Data (Run {run_no}/{repeats_full}) ---")
        res = run_single_etl_experiment(sample_ratio=1.0)
        res["experiment_group"] = f"full_100pct_run{run_no}"
        records.append(res)
        full_times.append(res["end_to_end_s"])

    df = pd.DataFrame(records)
    out_csv = LOGS_DIR / "etl_benchmark_summary.csv"
    df.to_csv(out_csv, index=False)

    mean_t = statistics.mean(full_times)
    std_t = statistics.stdev(full_times) if len(full_times) > 1 else 0.0
    print("\n======================================================================")
    print(f"RINGKASAN 3x RUN ETL (100% DATA): mean = {mean_t:.2f} detik, std = {std_t:.2f} detik")
    print(f"Hasil lengkap tersimpan di: {out_csv}")
    print("======================================================================")


if __name__ == "__main__":
    run_benchmark(repeats_full=3)
