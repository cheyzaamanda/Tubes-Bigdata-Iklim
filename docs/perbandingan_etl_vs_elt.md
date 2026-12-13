# Tabel Ringkasan Analisis Komparatif ETL vs ELT (Bagian 9)

| Metrik | Pipeline ETL (Python/pandas) | Pipeline ELT (SQL PostgreSQL) |
| --- | --- | --- |
| Waktu End-to-End 100% Data (mean ± std) | 539.34 ± 67.01 dtk | 53.32 ± 14.90 dtk |
| Waktu Extract / Extract+Load (mean) | 0.70 dtk (Extract) | 7.78 dtk (Extract+Load COPY) |
| Waktu Transform + Validasi (mean) | 270.64 dtk (Python/pandas) | 45.55 dtk (SQL PostgreSQL) |
| Waktu Load Akhir (mean) | 268.00 dtk (executemany) | Sudah termasuk di Extract+Load |
| Penggunaan Memori Puncak Python (mean) | 510.26 MB | 95.75 MB |
| Ukuran Penyimpanan PostgreSQL | 153.84 MB (schema etl) | 466.25 MB (raw+staging+mart) |
| Validasi Kualitas Data (6 Aturan) | 6/6 PASS | 6/6 PASS |
| Jumlah Baris Tabel Fakta | 589,265 | 589,265 (selisih 0) |
| KPI Rata-rata Suhu (tavg) | 26.9199 °C | 26.8018 °C (selisih 0.44%) |
| KPI Rata-rata Kelembapan (rh_avg) | 82.6249 % | 82.5270 % (selisih 0.12%) |
| KPI Total Curah Hujan (SUM rr) | 4,152,237.50 mm | 4,026,846.50 mm (selisih 3.11%) |

## Catatan Selisih KPI
- **Jumlah baris fakta:** ETL = `589,265`, ELT = `589,265` (selisih `0` baris).
- **Rata-rata Suhu & Kelembapan:** Selisih sangat kecil (`0.44%` dan `0.12%`).
- **Total Curah Hujan (`SUM rr`):** Selisih `3.11%` disebabkan perbedaan strategi penanganan *missing value* `rr` — pada ETL nilai `rr` yang kosong (~21,28%) di-impute dengan median global, sedangkan pada ELT nilai `rr` yang kosong dibiarkan `NULL` agar tidak membiaskan total curah hujan.