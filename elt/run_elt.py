"""
Tugas Besar Big Data — Bagian II: Orkestrator End-to-End Pipeline ELT
Menjalankan secara berurutan:
  1. Extract & Load Raw (elt/extract_load.py) -> schema `raw` + `meta.load_log`
  2. Transform SQL 01_staging_clean.sql       -> schema `staging`
  3. Transform SQL 02_join.sql                -> schema `staging` (JOIN 3 sumber)
  4. Transform SQL 03_features.sql            -> 8 fitur baru (Materialized View)
  5. Transform SQL 04_mart_aggregates.sql     -> Star Schema + 3 Mart di `mart`
  6. Validasi SQL 05_validation.sql           -> 6 aturan PASS/FAIL di `meta.validation_results`

Mencatat waktu per tahap, penggunaan memori puncak (psutil), dan ukuran storage PostgreSQL (MB)
ke `logs/elt_pipeline_log.csv` untuk bahan analisis komparatif Bagian 9.
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from elt.extract_load import get_pg_connection, run_extract_load  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ELT_Runner")

SQL_DIR = PROJECT_ROOT / "sql" / "elt"
LOGS_DIR = PROJECT_ROOT / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)

SQL_PIPELINE_STEPS = [
    ("01_staging_clean", SQL_DIR / "01_staging_clean.sql"),
    ("02_join", SQL_DIR / "02_join.sql"),
    ("03_features", SQL_DIR / "03_features.sql"),
    ("04_mart_aggregates", SQL_DIR / "04_mart_aggregates.sql"),
    ("05_validation", SQL_DIR / "05_validation.sql"),
]


def get_schema_sizes_mb() -> dict[str, float]:
    """Mengukur total ukuran penyimpanan (MB) untuk schema raw, staging, dan mart di PostgreSQL."""
    sql = """
    SELECT
        schemaname,
        ROUND(SUM(pg_total_relation_size(quote_ident(schemaname) || '.' || quote_ident(tablename))) / (1024.0 * 1024.0), 3) AS size_mb
    FROM pg_tables
    WHERE schemaname IN ('raw', 'staging', 'mart')
    GROUP BY schemaname;
    """
    sizes = {"raw": 0.0, "staging": 0.0, "mart": 0.0}
    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            for schema_name, size_mb in cur.fetchall():
                sizes[schema_name] = float(size_mb or 0.0)
    return sizes


def get_validation_summary() -> list[tuple]:
    """Membaca tabel meta.validation_results (6 aturan validasi)."""
    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT rule_no, rule_name, expected, actual_value, violations, status "
                "FROM meta.validation_results ORDER BY rule_no;"
            )
            return cur.fetchall()


def get_fact_row_count() -> int:
    """Mengembalikan jumlah baris akhir pada mart.fct_climate_daily."""
    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM mart.fct_climate_daily;")
            return int(cur.fetchone()[0])


def run_full_elt(sample_ratio: float = 1.0, inject_dup_pct: float = 0.005) -> dict[str, Any]:
    """Menjalankan seluruh pipeline ELT end-to-end dan mengembalikan metrik kinerja lengkap."""
    proc = psutil.Process(os.getpid())
    t_total_start = time.perf_counter()

    # Tahap 1: Extract & Load Raw
    t_el_start = time.perf_counter()
    el_res = run_extract_load(sample_ratio=sample_ratio, inject_dup_pct=inject_dup_pct)
    dur_extract_load = time.perf_counter() - t_el_start
    peak_mem_mb = proc.memory_info().rss / (1024 * 1024)

    # Tahap 2-4: Eksekusi Skrip SQL Berurutan di dalam PostgreSQL
    sql_durations: dict[str, float] = {}
    t_transform_start = time.perf_counter()
    with get_pg_connection(autocommit=False) as conn:
        for step_name, sql_path in SQL_PIPELINE_STEPS:
            if not sql_path.exists():
                raise FileNotFoundError(f"Skrip SQL tidak ditemukan: {sql_path}")
            t0 = time.perf_counter()
            logger.info("[SQL ELT] Menjalankan %s ...", sql_path.name)
            sql_text = sql_path.read_text(encoding="utf-8")
            try:
                with conn.cursor() as cur:
                    cur.execute(sql_text)
                conn.commit()
            except Exception as exc:
                conn.rollback()
                logger.error("[SQL ELT] Gagal pada %s: %s", sql_path.name, exc)
                raise
            dur = time.perf_counter() - t0
            sql_durations[step_name] = round(dur, 3)
            peak_mem_mb = max(peak_mem_mb, proc.memory_info().rss / (1024 * 1024))
            logger.info("[SQL ELT] Selesai %s dalam %.2f detik.", sql_path.name, dur)

    dur_transform_total = time.perf_counter() - t_transform_start
    dur_end_to_end = time.perf_counter() - t_total_start

    # Metrik Storage & Validasi
    sizes = get_schema_sizes_mb()
    fact_rows = get_fact_row_count()
    validations = get_validation_summary()
    all_pass = all(row[5] == "PASS" for row in validations)

    # Cetak Ringkasan Validasi (6 Aturan)
    logger.info("======================================================================")
    logger.info("HASIL 6 ATURAN VALIDASI KUALITAS DATA ELT (mart.fct_climate_daily)")
    logger.info("======================================================================")
    for rno, rname, exp, act, viol, st in validations:
        logger.info("  [%s] #%d %s | aktual: %s", st, rno, rname, act)

    summary = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "run_id": el_res["run_id"],
        "sample_ratio": sample_ratio,
        "raw_climate_rows": el_res["climate_rows"],
        "mart_fact_rows": fact_rows,
        "extract_load_s": round(dur_extract_load, 3),
        "sql_01_clean_s": sql_durations["01_staging_clean"],
        "sql_02_join_s": sql_durations["02_join"],
        "sql_03_features_s": sql_durations["03_features"],
        "sql_04_mart_s": sql_durations["04_mart_aggregates"],
        "sql_05_validation_s": sql_durations["05_validation"],
        "transform_total_s": round(dur_transform_total, 3),
        "end_to_end_s": round(dur_end_to_end, 3),
        "peak_python_mem_mb": round(peak_mem_mb, 2),
        "storage_raw_mb": sizes["raw"],
        "storage_staging_mb": sizes["staging"],
        "storage_mart_mb": sizes["mart"],
        "storage_total_mb": round(sizes["raw"] + sizes["staging"] + sizes["mart"], 3),
        "validation_all_pass": all_pass,
    }

    # Simpan ke logs/elt_pipeline_log.csv
    log_file = LOGS_DIR / "elt_pipeline_log.csv"
    write_header = not log_file.exists()
    with open(log_file, "a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary.keys()))
        if write_header:
            writer.writeheader()
        writer.writerow(summary)

    logger.info("======================================================================")
    logger.info(
        "ELT SELESAI | Fact=%s baris | End-to-End=%.2fs | Storage=%.2f MB | Validasi=%s",
        f"{fact_rows:,}", dur_end_to_end, summary["storage_total_mb"], "ALL PASS" if all_pass else "ADA GAGAL",
    )
    logger.info("======================================================================")
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Orkestrator End-to-End Pipeline ELT")
    parser.add_argument("--sample-ratio", type=float, default=1.0, help="Proporsi sampel data (0.25, 0.5, 0.75, 1.0)")
    parser.add_argument("--inject-dup-pct", type=float, default=0.005, help="Persentase duplikat injeksi (default 0.005)")
    args = parser.parse_args()
    run_full_elt(sample_ratio=args.sample_ratio, inject_dup_pct=args.inject_dup_pct)
