# Tugas Besar Big Data (Ganjil 2026/2027) — Pipeline ETL & ELT Data Iklim Indonesia

Proyek ini mengimplementasikan dua pendekatan pipeline Big Data (**ETL** dan **ELT**) pada data multisumber & multiformat (**CSV BMKG/Kaggle + REST API JSON Open-Meteo Elevation + REST API JSON EMSIFA Wilayah Indonesia**), memuatnya ke **PostgreSQL 16** dengan **Star Schema**, menyajikannya pada **Dashboard Interaktif**, serta membandingkan kinerja keduanya melalui eksperimen berulang.

## Anggota Kelompok 2
- **Cheyza Amanda Syafira** (`101032300081`) — Pipeline ELT, Data Warehouse (`mart`), & Benchmark ELT
- **Salsabila HR** (`101032300066`) — Pipeline ETL & Validasi ETL

---

## Struktur Repository

```text
tubes-bigdata/
├── README.md
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements.txt
├── data/
│   ├── raw/                  # Letakkan climate_data.csv & station_detail.csv di sini (tidak di-commit)
│   └── processed/            # Output olahan ETL
├── etl/                      # [Bagian I - Partner ETL] extract.py, transform.py, validate.py, load.py
├── elt/                      # [Bagian II - ELT]
│   ├── extract_load.py       # Extract CSV + 2 REST API JSON -> Load ke schema `raw` + `meta.load_log`
│   ├── run_elt.py            # Orkestrator End-to-End ELT (Extract -> Load -> SQL 01..05 -> Validasi)
│   └── benchmark_elt.py      # Eksperimen Bagian 9 (skalabilitas 25/50/75/100% + 3x run)
├── sql/
│   ├── elt/
│   │   ├── 01_staging_clean.sql     # Deduplikasi ROW_NUMBER, IQR PERCENTILE_CONT, COALESCE, Min-Max
│   │   ├── 02_join.sql              # JOIN 3 sumber (CSV + Open-Meteo Elevation + EMSIFA Provinces)
│   │   ├── 03_features.sql          # 8 fitur baru berbasis SQL Window Functions (Materialized View)
│   │   ├── 04_mart_aggregates.sql   # Star Schema (dim_date, dim_province, dim_station, fct_climate_daily) + 3 Mart
│   │   └── 05_validation.sql        # 6 aturan validasi kualitas data (PASS/FAIL -> meta.validation_results)
│   └── (ddl_etl.sql & analytics_queries.sql — ditambahkan oleh bagian ETL)
├── logs/                     # Log eksekusi & hasil benchmark CSV
├── notebooks/                # Eksplorasi & visualisasi
├── dashboard/                # File proyek dashboard (.pbix / .twbx / ekspor Superset)
└── docs/                     # Diagram arsitektur, ERD, data dictionary
```

---

## Sumber Data (3 Sumber Nyata, 2 Format Berbeda)
1. **BMKG / Kaggle Climate Dataset (CSV):**
   - `climate_data.csv` (589.265 baris pengamatan iklim harian, 173 stasiun, 2010–2020)
   - `station_detail.csv` (192 metadata stasiun cuaca)
   - *Catatan:* Data asli memiliki 0 duplikat; pada tahap Extract dilakukan injeksi duplikat terkontrol **0,5%** (`random_state=42`) untuk memenuhi spesifikasi data mentah dan menguji deduplikasi SQL `ROW_NUMBER()`.
2. **Open-Meteo Elevation API (REST API JSON):** `https://api.open-meteo.com/v1/elevation` — mengambil ketinggian (`elevation_m`, mdpl) 192 stasiun berdasarkan `latitude, longitude`.
3. **EMSIFA Wilayah Indonesia API (REST API JSON):** `https://www.emsifa.com/api-wilayah-indonesia/api/provinces.json` — mengambil daftar resmi 34 provinsi Indonesia beserta kode BPS untuk melengkapi `province_name`.

---

## Cara Menjalankan Pipeline ELT dari Kondisi Bersih

### Prasyarat
- Python 3.10+
- Docker Desktop (untuk PostgreSQL 16)
- Koneksi internet (untuk memanggil 2 REST API publik)

### Langkah Eksekusi
1. **Clone repository & siapkan dataset:**
   Letakkan `climate_data.csv` dan `station_detail.csv` ke dalam folder `data/raw/`.
2. **Buat file `.env` dari template:**
   ```powershell
   Copy-Item .env.example .env
   ```
3. **Nyalakan PostgreSQL 16 (Docker):**
   ```powershell
   docker compose up -d
   ```
4. **Pasang dependensi Python:**
   ```powershell
   pip install -r requirements.txt
   ```
5. **Jalankan Pipeline ELT secara penuh (Extract → Load Raw → SQL Transform 01..05 → Validasi):**
   ```powershell
   python elt/run_elt.py
   ```
6. **Jalankan Eksperimen Benchmark ELT (Skalabilitas 25/50/75/100% + 3× Pengulangan):**
   ```powershell
   python elt/benchmark_elt.py
   ```

---

## Hasil Validasi & Koneksi Dashboard
- **Validasi Kualitas Data (`meta.validation_results`):** 6/6 aturan **PASS** (`589.265` baris fakta, 0 duplikat, 0 NULL kolom wajib, 0 pelanggaran rentang, 0 mismatch tipe, 0 orphan FK, selisih mean `tavg` raw vs mart = `0,0531 °C`).
- **Koneksi Dashboard Live (Power BI / Tableau / Superset):**
  - Host: `localhost`, Port: `5432`, Database: `db_tubes_iklim`, Schema: **`mart`**
  - Tabel utama: `mart.fct_climate_daily`, `mart.dim_date`, `mart.dim_station`, `mart.dim_province`, `mart.mart_climate_monthly`, `mart.mart_climate_yearly_province`, `mart.mart_data_quality`.

---

## Panduan Kolaborasi untuk Bagian ETL (Partner)
Silakan clone repo ini lalu tambahkan implementasi Bagian I pada:
- `etl/extract.py`, `etl/transform.py`, `etl/validate.py`, `etl/load.py`
- `sql/ddl_etl.sql` dan `sql/analytics_queries.sql`
- Gunakan konfigurasi koneksi dari `.env` dan sumber data yang sama di `data/raw/`.
