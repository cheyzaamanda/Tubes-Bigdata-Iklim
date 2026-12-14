# Ringkasan Model AI / Machine Learning — Prediksi Hari Hujan (`is_rainy_day`)

- **Sumber Fitur:** PostgreSQL `mart.fct_climate_daily` JOIN `mart.dim_station` JOIN `mart.dim_date` (`rr IS NOT NULL`).
- **Skema Evaluasi:** Time-Based Split — Train 2010–2018 (`376,630` baris), Test 2019–2020 (`87,244` baris).

## Perbandingan Kinerja Model

| Model | Accuracy | Precision | Recall | F1-Score | ROC-AUC | Waktu Latih |
| --- | --- | --- | --- | --- | --- | --- |
| LogisticRegression (Baseline) | 0.7710 | 0.7866 | 0.8456 | 0.8150 | 0.8368 | 1.06s |
| HistGradientBoosting (Main) | 0.7958 | 0.8010 | 0.8753 | 0.8365 | 0.8646 | 7.12s |

## Top-5 Fitur Paling Berpengaruh

| Peringkat | Nama Fitur | Importance (ROC-AUC) |
| --- | --- | --- |
| 1 | `rh_avg_imputed` | 0.13685 ± 0.00170 |
| 2 | `ss` | 0.04562 ± 0.00205 |
| 3 | `tavg_imputed` | 0.02009 ± 0.00123 |
| 4 | `tavg_diff_prev_day` | 0.01959 ± 0.00047 |
| 5 | `longitude` | 0.01560 ± 0.00067 |