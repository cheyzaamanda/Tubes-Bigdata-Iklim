"""
Tugas Besar Big Data — Bagian II: Pipeline ELT
Tahap 1: Extract & Load Raw Data ke PostgreSQL (Schema `raw` + `meta.load_log`)

Sumber data yang diekstrak (3 sumber nyata, 2 format berbeda: CSV + REST API JSON):
1. File CSV BMKG/Kaggle : climate_data.csv (589.265 baris) & station_detail.csv (192 stasiun)
2. REST API JSON (1)    : Open-Meteo Elevation API (ketinggian mdpl 192 stasiun berdasarkan lat/lon)
3. REST API JSON (2)    : EMSIFA Wilayah Indonesia API (daftar resmi 34 provinsi Indonesia + kode BPS)

Prinsip ELT:
- TIDAK ada cleaning/transformasi pada tahap ini.
- Seluruh kolom CSV dimuat bertipe TEXT; respons API dimuat bertipe JSONB.
- Setiap tabel raw dilengkapi kolom audit `_loaded_at` dan `_source_file`.
- Metadata proses load dicatat otomatis ke tabel `meta.load_log` dan `logs/elt_load_log.csv`.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
import shutil
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv

# Deteksi driver PostgreSQL (prioritas psycopg3, fallback ke psycopg2)
try:
    import psycopg
    PG_DRIVER = "psycopg3"
except ImportError:
    import psycopg2
    PG_DRIVER = "psycopg2"

# Muat konfigurasi dari .env (jika ada)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Konfigurasi logging konsol
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ELT_Extract_Load")

# Konfigurasi koneksi PostgreSQL
DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "db_tubes_iklim"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
}

RAW_DIR = PROJECT_ROOT / os.getenv("RAW_DATA_DIR", "data/raw")
LOGS_DIR = PROJECT_ROOT / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)

CLIMATE_COLS = [
    "date", "Tn", "Tx", "Tavg", "RH_avg", "RR", "ss",
    "ff_x", "ddd_x", "ff_avg", "ddd_car", "station_id",
]
STATION_COLS = [
    "station_id", "station_name", "region_name",
    "latitude", "longitude", "region_id", "province_id",
]

DDL_RAW_AND_META = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS raw.raw_climate_data (
    date            TEXT,
    tn              TEXT,
    tx              TEXT,
    tavg            TEXT,
    rh_avg          TEXT,
    rr              TEXT,
    ss              TEXT,
    ff_x            TEXT,
    ddd_x           TEXT,
    ff_avg          TEXT,
    ddd_car         TEXT,
    station_id      TEXT,
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.raw_station_detail (
    station_id      TEXT,
    station_name    TEXT,
    region_name     TEXT,
    latitude        TEXT,
    longitude       TEXT,
    region_id       TEXT,
    province_id     TEXT,
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.raw_api_elevation (
    station_id      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.raw_api_provinces (
    payload         JSONB NOT NULL,
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta.load_log (
    log_id          SERIAL PRIMARY KEY,
    run_id          TEXT NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    pipeline        TEXT NOT NULL,
    stage           TEXT NOT NULL,
    table_name      TEXT NOT NULL,
    source_name     TEXT NOT NULL,
    data_format     TEXT NOT NULL,
    row_count       BIGINT NOT NULL,
    col_count       INTEGER NOT NULL,
    size_mb         NUMERIC(10, 3) NOT NULL,
    columns_schema  JSONB NOT NULL,
    duration_s      NUMERIC(10, 3) NOT NULL,
    sample_ratio    NUMERIC(4, 2) NOT NULL DEFAULT 1.00,
    status          TEXT NOT NULL,
    message         TEXT
);
"""


# =============================================================================
# 1. UTILITAS KONEKSI POSTGRESQL & LOGGING
# =============================================================================

def get_pg_connection(dbname: str | None = None, autocommit: bool = False):
    """Membuka koneksi ke PostgreSQL menggunakan psycopg3 atau psycopg2."""
    target_db = dbname or DB_CONFIG["dbname"]
    if PG_DRIVER == "psycopg3":
        return psycopg.connect(
            host=DB_CONFIG["host"],
            port=DB_CONFIG["port"],
            dbname=target_db,
            user=DB_CONFIG["user"],
            password=DB_CONFIG["password"],
            autocommit=autocommit,
        )
    conn = psycopg2.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        dbname=target_db,
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
    )
    conn.autocommit = autocommit
    return conn


def ensure_database_exists() -> None:
    """Membuat database target secara otomatis jika belum tersedia."""
    target_db = DB_CONFIG["dbname"]
    with get_pg_connection(dbname="postgres", autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target_db,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{target_db}"')
                logger.info("Database '%s' berhasil dibuat otomatis.", target_db)


def append_csv_log(record: dict[str, Any]) -> None:
    """Menulis satu baris log ke logs/elt_load_log.csv sesuai format Bagian 6.1."""
    log_path = LOGS_DIR / "elt_load_log.csv"
    fieldnames = [
        "timestamp", "run_id", "pipeline", "stage", "table_name",
        "source", "format", "rows", "cols", "size_mb",
        "duration_s", "sample_ratio", "status", "message",
    ]
    write_header = not log_path.exists()
    with open(log_path, "a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        writer.writerow(record)


def record_load_metadata(
    cur,
    run_id: str,
    table_name: str,
    source_name: str,
    data_format: str,
    row_count: int,
    col_count: int,
    size_mb: float,
    columns_schema: dict[str, str],
    duration_s: float,
    sample_ratio: float,
    status: str,
    message: str = "",
) -> None:
    """Mencatat metadata load ke tabel meta.load_log (PostgreSQL) dan file CSV log."""
    cur.execute(
        """
        INSERT INTO meta.load_log (
            run_id, pipeline, stage, table_name, source_name, data_format,
            row_count, col_count, size_mb, columns_schema, duration_s,
            sample_ratio, status, message
        )
        VALUES (%s, 'ELT', 'extract_load', %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s)
        """,
        (
            run_id, table_name, source_name, data_format,
            row_count, col_count, round(size_mb, 3), json.dumps(columns_schema),
            round(duration_s, 3), sample_ratio, status, message,
        ),
    )
    append_csv_log(
        {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "run_id": run_id,
            "pipeline": "ELT",
            "stage": "extract_load",
            "table_name": table_name,
            "source": source_name,
            "format": data_format,
            "rows": row_count,
            "cols": col_count,
            "size_mb": round(size_mb, 3),
            "duration_s": round(duration_s, 3),
            "sample_ratio": sample_ratio,
            "status": status,
            "message": message,
        }
    )


# =============================================================================
# 2. EXTRACT — AMBIL DATA MENTAH DARI 3 SUMBER (CSV + 2 REST API JSON)
# =============================================================================

def _http_get_with_retry(url: str, params: dict | None = None, max_retries: int = 3, timeout: int = 20) -> Any:
    """Memanggil REST API dengan retry & exponential backoff (sesuai Bagian 6.1)."""
    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as err:
            last_err = err
            wait_s = 2 ** (attempt - 1)
            logger.warning("Request gagal (percobaan %d/%d): %s. Retry dalam %ds...", attempt, max_retries, err, wait_s)
            time.sleep(wait_s)
    raise RuntimeError(f"Gagal memanggil API {url} setelah {max_retries} percobaan: {last_err}")


def extract_csv_sources(sample_ratio: float = 1.0, inject_dup_pct: float = 0.005) -> dict[str, Any]:
    """
    Sumber 1 (CSV): Membaca climate_data.csv & station_detail.csv apa adanya (dtype=str, tanpa cleaning).
    - Menyimpan salinan arsip mentah ke data/raw/bmkg_csv/<tanggal>/.
    - Opsional: injeksi duplikat terkontrol (default 0,5% dgn seed=42) karena data asli memiliki 0 duplikat,
      sehingga syarat Bagian 4 (duplicate data) & uji deduplikasi SQL di Bagian 7.2 dapat dibuktikan.
    """
    today_str = date.today().isoformat()
    archive_dir = RAW_DIR / "bmkg_csv" / today_str
    archive_dir.mkdir(parents=True, exist_ok=True)

    climate_src = PROJECT_ROOT / os.getenv("CLIMATE_CSV_SOURCE", "data/raw/climate_data.csv")
    station_src = PROJECT_ROOT / os.getenv("STATION_CSV_SOURCE", "data/raw/station_detail.csv")

    if not climate_src.exists() or not station_src.exists():
        raise FileNotFoundError(
            f"Pastikan climate_data.csv dan station_detail.csv tersedia di {RAW_DIR}"
        )

    # Arsipkan file mentah asli tanpa perubahan
    climate_archive = archive_dir / "climate_data.csv"
    station_archive = archive_dir / "station_detail.csv"
    if not climate_archive.exists():
        shutil.copy2(climate_src, climate_archive)
    if not station_archive.exists():
        shutil.copy2(station_src, station_archive)

    # Baca sebagai string mentah (tanpa cleaning/konversi tipe)
    df_station = pd.read_csv(station_archive, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    df_climate = pd.read_csv(climate_archive, dtype=str, keep_default_na=False, encoding="utf-8-sig")

    # Sampling bertingkat untuk uji skalabilitas Bagian 9 (25%, 50%, 75%, 100%)
    if 0 < sample_ratio < 1.0:
        n_sample = int(len(df_climate) * sample_ratio)
        df_climate = df_climate.iloc[:n_sample].copy()

    # Injeksi duplikat terkontrol & terdokumentasi (Bagian 4: data asli memiliki 0 duplikat)
    n_injected_dups = 0
    if inject_dup_pct > 0:
        n_injected_dups = int(len(df_climate) * inject_dup_pct)
        dup_rows = df_climate.sample(n=n_injected_dups, random_state=42)
        df_climate = pd.concat([df_climate, dup_rows], ignore_index=True)

    logger.info(
        "[EXTRACT CSV] climate=%s baris (termasuk %s duplikat injeksi %.2f%%), station=%s baris",
        f"{len(df_climate):,}", f"{n_injected_dups:,}", inject_dup_pct * 100, f"{len(df_station):,}",
    )
    return {
        "df_climate": df_climate,
        "df_station": df_station,
        "climate_path": climate_archive,
        "station_path": station_archive,
        "n_injected_dups": n_injected_dups,
    }


def extract_api_elevation(df_station: pd.DataFrame, batch_size: int = 96) -> tuple[list[dict], Path]:
    """
    Sumber 2 (REST API JSON): Open-Meteo Elevation API (https://api.open-meteo.com/v1/elevation).
    Mengambil elevasi (mdpl) 192 stasiun berdasarkan latitude & longitude dalam batch,
    lalu menyimpan respons JSON mentah apa adanya ke data/raw/open_meteo_api/<tanggal>/.
    """
    today_str = date.today().isoformat()
    out_dir = RAW_DIR / "open_meteo_api" / today_str
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "station_elevation_raw.json"

    records: list[dict[str, Any]] = []
    stations = df_station[["station_id", "latitude", "longitude"]].to_dict(orient="records")

    for i in range(0, len(stations), batch_size):
        chunk = stations[i : i + batch_size]
        lats = ",".join(str(row["latitude"]).strip() for row in chunk)
        lons = ",".join(str(row["longitude"]).strip() for row in chunk)
        resp_json = _http_get_with_retry(
            "https://api.open-meteo.com/v1/elevation",
            params={"latitude": lats, "longitude": lons},
        )
        elevations = resp_json.get("elevation", [])
        for row, elev in zip(chunk, elevations):
            records.append(
                {
                    "station_id": str(row["station_id"]).strip(),
                    "latitude": str(row["latitude"]).strip(),
                    "longitude": str(row["longitude"]).strip(),
                    "elevation_m": elev,
                    "api_source": "open-meteo-elevation-v1",
                }
            )

    out_path.write_text(json.dumps(records, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("[EXTRACT API 1] Open-Meteo Elevation: %d stasiun tersimpan ke %s", len(records), out_path.name)
    return records, out_path


def extract_api_provinces() -> tuple[list[dict], Path]:
    """
    Sumber 3 (REST API JSON): EMSIFA API Wilayah Indonesia (daftar resmi 34 provinsi + kode BPS).
    Menyimpan respons JSON mentah apa adanya ke data/raw/emsifa_api/<tanggal>/.
    """
    today_str = date.today().isoformat()
    out_dir = RAW_DIR / "emsifa_api" / today_str
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "provinces_raw.json"

    provinces = _http_get_with_retry(
        "https://www.emsifa.com/api-wilayah-indonesia/api/provinces.json"
    )
    out_path.write_text(json.dumps(provinces, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("[EXTRACT API 2] EMSIFA Provinces: %d provinsi tersimpan ke %s", len(provinces), out_path.name)
    return provinces, out_path


# =============================================================================
# 3. LOAD — MUAT DATA MENTAH KE SCHEMA `raw` (IDEMPOTENT + META.LOAD_LOG)
# =============================================================================

def _copy_df_to_raw(cur, df: pd.DataFrame, table_name: str, db_cols: list[str], source_file: str, loaded_at: str) -> None:
    """Memuat DataFrame mentah ke tabel PostgreSQL schema `raw` dengan PostgreSQL COPY."""
    df_load = df.copy()
    df_load["_loaded_at"] = loaded_at
    df_load["_source_file"] = source_file

    col_sql = ", ".join(db_cols + ["_loaded_at", "_source_file"])
    copy_sql = f"COPY {table_name} ({col_sql}) FROM STDIN WITH (FORMAT csv, HEADER true)"

    buf = io.StringIO()
    df_load.to_csv(buf, index=False, quoting=csv.QUOTE_MINIMAL)
    buf.seek(0)

    if PG_DRIVER == "psycopg3":
        with cur.copy(copy_sql) as copy:
            while True:
                chunk = buf.read(1024 * 1024)
                if not chunk:
                    break
                copy.write(chunk)
    else:
        cur.copy_expert(copy_sql, buf)


def run_extract_load(sample_ratio: float = 1.0, inject_dup_pct: float = 0.005) -> dict[str, Any]:
    """Menjalankan Extract + Load Raw secara menyeluruh, atomik, idempoten, dan tercatat di meta.load_log."""
    run_id = f"elt_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    loaded_at = datetime.now(timezone.utc).isoformat()
    ensure_database_exists()

    logger.info("======================================================================")
    logger.info("MULAI ELT EXTRACT & LOAD RAW (run_id=%s, sample=%.0f%%)", run_id, sample_ratio * 100)
    logger.info("======================================================================")

    # 1. EXTRACT semua sumber
    t_ext_csv = time.perf_counter()
    csv_data = extract_csv_sources(sample_ratio=sample_ratio, inject_dup_pct=inject_dup_pct)
    dur_ext_csv = time.perf_counter() - t_ext_csv

    t_api_elev = time.perf_counter()
    elev_records, elev_path = extract_api_elevation(csv_data["df_station"])
    dur_api_elev = time.perf_counter() - t_api_elev

    t_api_prov = time.perf_counter()
    prov_records, prov_path = extract_api_provinces()
    dur_api_prov = time.perf_counter() - t_api_prov

    # 2. LOAD semua raw data ke PostgreSQL dalam transaksi atomik & idempoten
    with get_pg_connection(autocommit=False) as conn:
        try:
            with conn.cursor() as cur:
                cur.execute(DDL_RAW_AND_META)
                cur.execute(
                    "TRUNCATE TABLE raw.raw_climate_data, raw.raw_station_detail, "
                    "raw.raw_api_elevation, raw.raw_api_provinces;"
                )

                # Load 1: raw.raw_station_detail
                t0 = time.perf_counter()
                station_db_cols = [c.lower() for c in STATION_COLS]
                _copy_df_to_raw(
                    cur, csv_data["df_station"][STATION_COLS], "raw.raw_station_detail",
                    station_db_cols, csv_data["station_path"].name, loaded_at,
                )
                dur_load_station = time.perf_counter() - t0
                record_load_metadata(
                    cur, run_id, "raw.raw_station_detail", "bmkg_station_csv", "CSV",
                    row_count=len(csv_data["df_station"]),
                    col_count=len(station_db_cols) + 2,
                    size_mb=csv_data["station_path"].stat().st_size / 1e6,
                    columns_schema={c: "text" for c in station_db_cols} | {"_loaded_at": "timestamptz", "_source_file": "text"},
                    duration_s=dur_load_station,
                    sample_ratio=sample_ratio,
                    status="SUCCESS",
                    message="Loaded raw station CSV via COPY",
                )

                # Load 2: raw.raw_climate_data
                t0 = time.perf_counter()
                climate_db_cols = [c.lower() for c in CLIMATE_COLS]
                _copy_df_to_raw(
                    cur, csv_data["df_climate"][CLIMATE_COLS], "raw.raw_climate_data",
                    climate_db_cols, csv_data["climate_path"].name, loaded_at,
                )
                dur_load_climate = time.perf_counter() - t0
                record_load_metadata(
                    cur, run_id, "raw.raw_climate_data", "bmkg_climate_csv", "CSV",
                    row_count=len(csv_data["df_climate"]),
                    col_count=len(climate_db_cols) + 2,
                    size_mb=csv_data["climate_path"].stat().st_size / 1e6,
                    columns_schema={c: "text" for c in climate_db_cols} | {"_loaded_at": "timestamptz", "_source_file": "text"},
                    duration_s=dur_load_climate,
                    sample_ratio=sample_ratio,
                    status="SUCCESS",
                    message=f"Loaded raw climate CSV via COPY (injected_dups={csv_data['n_injected_dups']}, extract_s={dur_ext_csv:.2f})",
                )

                # Load 3: raw.raw_api_elevation (JSONB)
                t0 = time.perf_counter()
                for rec in elev_records:
                    cur.execute(
                        """
                        INSERT INTO raw.raw_api_elevation (station_id, payload, _loaded_at, _source_file)
                        VALUES (%s, %s::jsonb, %s, %s)
                        """,
                        (rec["station_id"], json.dumps(rec), loaded_at, elev_path.name),
                    )
                dur_load_elev = time.perf_counter() - t0
                record_load_metadata(
                    cur, run_id, "raw.raw_api_elevation", "open_meteo_elevation_api", "JSON",
                    row_count=len(elev_records),
                    col_count=4,
                    size_mb=elev_path.stat().st_size / 1e6,
                    columns_schema={"station_id": "text", "payload": "jsonb", "_loaded_at": "timestamptz", "_source_file": "text"},
                    duration_s=dur_api_elev + dur_load_elev,
                    sample_ratio=sample_ratio,
                    status="SUCCESS",
                    message="Fetched from Open-Meteo Elevation API & stored as JSONB",
                )

                # Load 4: raw.raw_api_provinces (JSONB)
                t0 = time.perf_counter()
                for rec in prov_records:
                    cur.execute(
                        """
                        INSERT INTO raw.raw_api_provinces (payload, _loaded_at, _source_file)
                        VALUES (%s::jsonb, %s, %s)
                        """,
                        (json.dumps(rec), loaded_at, prov_path.name),
                    )
                dur_load_prov = time.perf_counter() - t0
                record_load_metadata(
                    cur, run_id, "raw.raw_api_provinces", "emsifa_provinces_api", "JSON",
                    row_count=len(prov_records),
                    col_count=3,
                    size_mb=prov_path.stat().st_size / 1e6,
                    columns_schema={"payload": "jsonb", "_loaded_at": "timestamptz", "_source_file": "text"},
                    duration_s=dur_api_prov + dur_load_prov,
                    sample_ratio=sample_ratio,
                    status="SUCCESS",
                    message="Fetched from EMSIFA Wilayah Indonesia API & stored as JSONB",
                )

            conn.commit()
        except Exception as exc:
            conn.rollback()
            logger.error("[LOAD] Gagal, seluruh transaksi di-rollback: %s", exc)
            raise

    logger.info(
        "[SELESAI] Semua 4 tabel raw berhasil dimuat & dicatat di meta.load_log "
        "(climate=%s, station=%s, elevation=%s, provinces=%s)",
        f"{len(csv_data['df_climate']):,}", f"{len(csv_data['df_station']):,}",
        len(elev_records), len(prov_records),
    )
    return {
        "run_id": run_id,
        "climate_rows": len(csv_data["df_climate"]),
        "station_rows": len(csv_data["df_station"]),
        "elevation_rows": len(elev_records),
        "province_rows": len(prov_records),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ELT Tahap 1: Extract & Load Raw Data ke PostgreSQL")
    parser.add_argument("--sample-ratio", type=float, default=1.0, help="Proporsi sampel data (0.25, 0.5, 0.75, 1.0)")
    parser.add_argument("--inject-dup-pct", type=float, default=0.005, help="Persentase injeksi duplikat terkontrol (default 0.005 = 0.5%%)")
    args = parser.parse_args()
    run_extract_load(sample_ratio=args.sample_ratio, inject_dup_pct=args.inject_dup_pct)
