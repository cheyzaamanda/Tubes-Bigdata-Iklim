"""
Tugas Besar Big Data — Bagian IV (Bagian 9): Eksperimen & Benchmark Pipeline ELT
Menjalankan:
1. Pengukuran berulang 3x pada 100% data -> hitung rata-rata & simpangan baku (std dev).
2. Uji skalabilitas pada 25%, 50%, 75%, dan 100% data.
3. Mencatat spesifikasi mesin (CPU, RAM, OS, versi Python) dan menyimpan ringkasan ke:
   `logs/elt_benchmark_summary.csv`.
"""

from __future__ import annotations

import platform
import statistics
import sys
from pathlib import Path

import pandas as pd
import psutil

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from elt.run_elt import run_full_elt  # noqa: E402

LOGS_DIR = PROJECT_ROOT / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)


def run_benchmark(repeats_full: int = 3) -> None:
    print("=== SPESIFIKASI LINGKUNGAN EKSPERIMEN ===")
    print(f"OS         : {platform.platform()}")
    print(f"Python     : {platform.python_version()}")
    print(f"CPU Cores  : {psutil.cpu_count(logical=True)} logical / {psutil.cpu_count(logical=False)} physical")
    print(f"Total RAM  : {psutil.virtual_memory().total / (1024**3):.2f} GB\n")

    records = []

    # 1. Uji Skalabilitas: 25%, 50%, 75%
    for ratio in (0.25, 0.50, 0.75):
        print(f"\n--- Uji Skalabilitas ELT ({int(ratio * 100)}% data) ---")
        res = run_full_elt(sample_ratio=ratio)
        res["experiment_group"] = f"scalability_{int(ratio * 100)}pct"
        records.append(res)

    # 2. Pengukuran Berulang 3x pada 100% Data (sekaligus titik 100% skalabilitas)
    full_times = []
    for run_no in range(1, repeats_full + 1):
        print(f"\n--- Pengukuran Berulang ELT 100% Data (Run {run_no}/{repeats_full}) ---")
        res = run_full_elt(sample_ratio=1.0)
        res["experiment_group"] = f"full_100pct_run{run_no}"
        records.append(res)
        full_times.append(res["end_to_end_s"])

    df = pd.DataFrame(records)
    out_csv = LOGS_DIR / "elt_benchmark_summary.csv"
    df.to_csv(out_csv, index=False)

    mean_t = statistics.mean(full_times)
    std_t = statistics.stdev(full_times) if len(full_times) > 1 else 0.0
    print("\n======================================================================")
    print(f"RINGKASAN 3x RUN ELT (100% DATA): mean = {mean_t:.2f} detik, std = {std_t:.2f} detik")
    print(f"Hasil lengkap tersimpan di: {out_csv}")
    print("======================================================================")


if __name__ == "__main__":
    run_benchmark(repeats_full=3)
