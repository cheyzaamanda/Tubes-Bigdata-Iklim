"""
Tugas Besar Big Data — Bagian IV (Bagian 9): Analisis Komparatif ETL vs ELT
Membaca:
  - logs/etl_benchmark_summary.csv
  - logs/elt_benchmark_summary.csv
  - Query langsung ke PostgreSQL (schema `etl` vs schema `mart`) untuk cek kesamaan hasil & KPI

Menghasilkan:
  1. docs/perbandingan_etl_vs_elt.md       (Tabel metrik siap salin ke Laporan PDF Bab 9)
  2. logs/perbandingan_etl_vs_elt.csv      (Data ringkasan perbandingan)
  3. docs/fig_skalabilitas_etl_vs_elt.png  (Grafik garis skalabilitas 25/50/75/100%)
  4. docs/fig_waktu_pertahap_etl_vs_elt.png (Bar chart waktu rata-rata & std dev 3x run)
  5. docs/fig_storage_memori_etl_vs_elt.png (Perbandingan storage DB & memori puncak)
"""

from __future__ import annotations

import os
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

LOGS_DIR = PROJECT_ROOT / "logs"
DOCS_DIR = PROJECT_ROOT / "docs"
DOCS_DIR.mkdir(parents=True, exist_ok=True)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "db_tubes_iklim"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
}


def query_kpi_comparison() -> dict:
    """Membandingkan jumlah baris & KPI utama langsung dari schema `etl` vs `mart` (ELT)."""
    sql = """
    SELECT
        'ETL' AS pipeline,
        COUNT(*) AS fact_rows,
        ROUND(AVG(tavg)::NUMERIC, 4) AS avg_tavg,
        ROUND(AVG(rh_avg)::NUMERIC, 4) AS avg_rh_avg,
        ROUND(SUM(rr)::NUMERIC, 2) AS sum_rr
    FROM etl.fct_climate_daily
    UNION ALL
    SELECT
        'ELT' AS pipeline,
        COUNT(*) AS fact_rows,
        ROUND(AVG(tavg_imputed)::NUMERIC, 4) AS avg_tavg,
        ROUND(AVG(rh_avg_imputed)::NUMERIC, 4) AS avg_rh_avg,
        ROUND(SUM(rr)::NUMERIC, 2) AS sum_rr
    FROM mart.fct_climate_daily;
    """
    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
    return {
        r[0]: {
            "fact_rows": int(r[1]),
            "avg_tavg": float(r[2]),
            "avg_rh_avg": float(r[3]),
            "sum_rr": float(r[4]),
        }
        for r in rows
    }


def main() -> None:
    etl_csv = LOGS_DIR / "etl_benchmark_summary.csv"
    elt_csv = LOGS_DIR / "elt_benchmark_summary.csv"
    if not etl_csv.exists() or not elt_csv.exists():
        raise FileNotFoundError(
            "Pastikan kedua file benchmark tersedia:\n"
            f"  - {etl_csv} (jalankan: python etl/benchmark_etl.py)\n"
            f"  - {elt_csv} (jalankan: python elt/benchmark_elt.py)"
        )

    df_etl = pd.read_csv(etl_csv)
    df_elt = pd.read_csv(elt_csv)

    # Filter 3x run pada 100% data
    etl_full = df_etl[df_etl["sample_ratio"] == 1.0]
    elt_full = df_elt[df_elt["sample_ratio"] == 1.0]

    # Metrik 100% data (mean +/- std)
    etl_e2e_mean, etl_e2e_std = etl_full["end_to_end_s"].mean(), etl_full["end_to_end_s"].std()
    elt_e2e_mean, elt_e2e_std = elt_full["end_to_end_s"].mean(), elt_full["end_to_end_s"].std()

    etl_ext_mean = etl_full["extract_s"].mean()
    etl_trf_mean = etl_full["transform_s"].mean() + etl_full["validate_s"].mean()
    etl_lod_mean = etl_full["load_s"].mean()

    elt_el_mean = elt_full["extract_load_s"].mean()
    elt_trf_mean = elt_full["transform_total_s"].mean()

    etl_mem_mean = etl_full["peak_python_mem_mb"].mean()
    elt_mem_mean = elt_full["peak_python_mem_mb"].mean()

    etl_db_mb = etl_full["storage_etl_mb"].iloc[-1]
    elt_db_mb = elt_full["storage_total_mb"].iloc[-1]

    # Cek kesamaan KPI langsung di PostgreSQL
    kpi = query_kpi_comparison()
    diff_rows = kpi["ETL"]["fact_rows"] - kpi["ELT"]["fact_rows"]
    diff_tavg_pct = abs(kpi["ETL"]["avg_tavg"] - kpi["ELT"]["avg_tavg"]) / kpi["ELT"]["avg_tavg"] * 100
    diff_rh_pct = abs(kpi["ETL"]["avg_rh_avg"] - kpi["ELT"]["avg_rh_avg"]) / kpi["ELT"]["avg_rh_avg"] * 100
    diff_rr_pct = abs(kpi["ETL"]["sum_rr"] - kpi["ELT"]["sum_rr"]) / kpi["ELT"]["sum_rr"] * 100

    # 1. Buat Tabel Ringkasan Perbandingan (CSV & Markdown)
    summary_rows = [
        {"Metrik": "Waktu End-to-End 100% Data (mean ± std)", "ETL": f"{etl_e2e_mean:.2f} ± {etl_e2e_std:.2f} dtk", "ELT": f"{elt_e2e_mean:.2f} ± {elt_e2e_std:.2f} dtk"},
        {"Metrik": "Waktu Extract / Extract+Load (mean)", "ETL": f"{etl_ext_mean:.2f} dtk (Extract)", "ELT": f"{elt_el_mean:.2f} dtk (Extract+Load COPY)"},
        {"Metrik": "Waktu Transform + Validasi (mean)", "ETL": f"{etl_trf_mean:.2f} dtk (Python/pandas)", "ELT": f"{elt_trf_mean:.2f} dtk (SQL PostgreSQL)"},
        {"Metrik": "Waktu Load Akhir (mean)", "ETL": f"{etl_lod_mean:.2f} dtk (executemany)", "ELT": "Sudah termasuk di Extract+Load"},
        {"Metrik": "Penggunaan Memori Puncak Python (mean)", "ETL": f"{etl_mem_mean:.2f} MB", "ELT": f"{elt_mem_mean:.2f} MB"},
        {"Metrik": "Ukuran Penyimpanan PostgreSQL", "ETL": f"{etl_db_mb:.2f} MB (schema etl)", "ELT": f"{elt_db_mb:.2f} MB (raw+staging+mart)"},
        {"Metrik": "Validasi Kualitas Data (6 Aturan)", "ETL": "6/6 PASS" if etl_full["validation_all_pass"].all() else "ADA FAIL", "ELT": "6/6 PASS" if elt_full["validation_all_pass"].all() else "ADA FAIL"},
        {"Metrik": "Jumlah Baris Tabel Fakta", "ETL": f"{kpi['ETL']['fact_rows']:,}", "ELT": f"{kpi['ELT']['fact_rows']:,} (selisih {diff_rows:,})"},
        {"Metrik": "KPI Rata-rata Suhu (tavg)", "ETL": f"{kpi['ETL']['avg_tavg']:.4f} °C", "ELT": f"{kpi['ELT']['avg_tavg']:.4f} °C (selisih {diff_tavg_pct:.2f}%)"},
        {"Metrik": "KPI Rata-rata Kelembapan (rh_avg)", "ETL": f"{kpi['ETL']['avg_rh_avg']:.4f} %", "ELT": f"{kpi['ELT']['avg_rh_avg']:.4f} % (selisih {diff_rh_pct:.2f}%)"},
        {"Metrik": "KPI Total Curah Hujan (SUM rr)", "ETL": f"{kpi['ETL']['sum_rr']:,.2f} mm", "ELT": f"{kpi['ELT']['sum_rr']:,.2f} mm (selisih {diff_rr_pct:.2f}%)"},
    ]
    df_sum = pd.DataFrame(summary_rows)
    df_sum.to_csv(LOGS_DIR / "perbandingan_etl_vs_elt.csv", index=False)

    # Tulis Markdown siap salin ke Bab 9 Laporan PDF
    md_lines = [
        "# Tabel Ringkasan Analisis Komparatif ETL vs ELT (Bagian 9)",
        "",
        "| Metrik | Pipeline ETL (Python/pandas) | Pipeline ELT (SQL PostgreSQL) |",
        "| --- | --- | --- |",
    ]
    for r in summary_rows:
        md_lines.append(f"| {r['Metrik']} | {r['ETL']} | {r['ELT']} |")
    md_lines += [
        "",
        "## Catatan Selisih KPI",
        f"- **Jumlah baris fakta:** ETL = `{kpi['ETL']['fact_rows']:,}`, ELT = `{kpi['ELT']['fact_rows']:,}` (selisih `{diff_rows:,}` baris).",
        f"- **Rata-rata Suhu & Kelembapan:** Selisih sangat kecil (`{diff_tavg_pct:.2f}%` dan `{diff_rh_pct:.2f}%`).",
        f"- **Total Curah Hujan (`SUM rr`):** Selisih `{diff_rr_pct:.2f}%` disebabkan perbedaan strategi penanganan *missing value* `rr` — pada ETL nilai `rr` yang kosong (~21,28%) di-impute dengan median global, sedangkan pada ELT nilai `rr` yang kosong dibiarkan `NULL` agar tidak membiaskan total curah hujan.",
    ]
    (DOCS_DIR / "perbandingan_etl_vs_elt.md").write_text("\n".join(md_lines), encoding="utf-8")

    # 2. GRAFIK 1: Skalabilitas (25%, 50%, 75%, 100%)
    ratios = [0.25, 0.50, 0.75, 1.00]
    labels = ["25%", "50%", "75%", "100%"]
    etl_scal = [df_etl[df_etl["sample_ratio"] == r]["end_to_end_s"].mean() for r in ratios]
    elt_scal = [df_elt[df_elt["sample_ratio"] == r]["end_to_end_s"].mean() for r in ratios]

    plt.figure(figsize=(8, 4.8), dpi=300)
    plt.plot(labels, etl_scal, marker="o", linewidth=2.5, color="#1D4ED8", label="Pipeline ETL (Python + executemany)")
    plt.plot(labels, elt_scal, marker="s", linewidth=2.5, color="#0D9488", label="Pipeline ELT (COPY + SQL PostgreSQL)")
    for x, y in zip(labels, etl_scal):
        plt.annotate(f"{y:.1f}s", (x, y), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=9, color="#1D4ED8", fontweight="bold")
    for x, y in zip(labels, elt_scal):
        plt.annotate(f"{y:.1f}s", (x, y), textcoords="offset points", xytext=(0, -14), ha="center", fontsize=9, color="#0D9488", fontweight="bold")
    plt.title("Uji Skalabilitas: Waktu Eksekusi End-to-End ETL vs ELT (25%–100% Data)", fontsize=12, fontweight="bold", pad=12)
    plt.xlabel("Proporsi Ukuran Dataset (100% = 589.265 baris iklim)", fontsize=10)
    plt.ylabel("Waktu Eksekusi End-to-End (detik)", fontsize=10)
    plt.grid(True, linestyle="--", alpha=0.4)
    plt.legend(frameon=True)
    plt.tight_layout()
    plt.savefig(DOCS_DIR / "fig_skalabilitas_etl_vs_elt.png", dpi=300)
    plt.close()

    # 3. GRAFIK 2: Waktu End-to-End Rata-rata ± Std Dev (3x Run 100%)
    plt.figure(figsize=(7, 4.5), dpi=300)
    bars = plt.bar(
        ["Pipeline ETL\n(3x Run 100%)", "Pipeline ELT\n(3x Run 100%)"],
        [etl_e2e_mean, elt_e2e_mean],
        yerr=[etl_e2e_std, elt_e2e_std],
        capsize=8,
        color=["#1D4ED8", "#0D9488"],
        width=0.45,
        edgecolor="#0F172A",
    )
    for bar, mean_v, std_v in zip(bars, [etl_e2e_mean, elt_e2e_mean], [etl_e2e_std, elt_e2e_std]):
        plt.text(
            bar.get_x() + bar.get_width() / 2,
            mean_v + std_v + max(etl_e2e_mean, elt_e2e_mean) * 0.03,
            f"{mean_v:.2f} ± {std_v:.2f} dtk",
            ha="center", va="bottom", fontsize=10, fontweight="bold",
        )
    plt.title("Perbandingan Waktu Eksekusi End-to-End ETL vs ELT (Rata-rata ± Std Dev)", fontsize=11.5, fontweight="bold", pad=12)
    plt.ylabel("Waktu Eksekusi (detik)", fontsize=10)
    plt.ylim(0, max(etl_e2e_mean + etl_e2e_std, elt_e2e_mean + elt_e2e_std) * 1.2)
    plt.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()
    plt.savefig(DOCS_DIR / "fig_waktu_pertahap_etl_vs_elt.png", dpi=300)
    plt.close()

    # 4. GRAFIK 3: Storage PostgreSQL vs Memori Puncak Python
    fig, axes = plt.subplots(1, 2, figsize=(9.5, 4.3), dpi=300)
    axes[0].bar(["ETL\n(schema etl)", "ELT\n(raw+staging+mart)"], [etl_db_mb, elt_db_mb], color=["#1D4ED8", "#0D9488"], width=0.5)
    for i, v in enumerate([etl_db_mb, elt_db_mb]):
        axes[0].text(i, v + max(etl_db_mb, elt_db_mb) * 0.03, f"{v:.1f} MB", ha="center", fontweight="bold")
    axes[0].set_title("Ukuran Storage PostgreSQL (MB)", fontweight="bold")
    axes[0].set_ylabel("Megabyte (MB)")
    axes[0].set_ylim(0, max(etl_db_mb, elt_db_mb) * 1.2)
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1].bar(["ETL\n(Python/pandas)", "ELT\n(Python E+L)"], [etl_mem_mean, elt_mem_mean], color=["#1D4ED8", "#0D9488"], width=0.5)
    for i, v in enumerate([etl_mem_mean, elt_mem_mean]):
        axes[1].text(i, v + max(etl_mem_mean, elt_mem_mean) * 0.03, f"{v:.1f} MB", ha="center", fontweight="bold")
    axes[1].set_title("Memori Puncak Proses Python (MB)", fontweight="bold")
    axes[1].set_ylabel("Megabyte (MB)")
    axes[1].set_ylim(0, max(etl_mem_mean, elt_mem_mean) * 1.2)
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.suptitle("Perbandingan Kebutuhan Storage Database & Memori Python: ETL vs ELT", fontsize=12, fontweight="bold")
    plt.tight_layout()
    plt.savefig(DOCS_DIR / "fig_storage_memori_etl_vs_elt.png", dpi=300)
    plt.close()

    print("=== RINGKASAN PERBANDINGAN ETL VS ELT ===")
    print(df_sum.to_string(index=False))
    print("\nFile output siap pakai untuk Laporan PDF Bab 9:")
    print(" - docs/perbandingan_etl_vs_elt.md")
    print(" - logs/perbandingan_etl_vs_elt.csv")
    print(" - docs/fig_skalabilitas_etl_vs_elt.png")
    print(" - docs/fig_waktu_pertahap_etl_vs_elt.png")
    print(" - docs/fig_storage_memori_etl_vs_elt.png")


if __name__ == "__main__":
    main()
