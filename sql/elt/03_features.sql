-- ============================================================================
-- TUGAS BESAR BIG DATA — BAGIAN II: PIPELINE ELT
-- Skrip 03: Feature Engineering Berbasis SQL (Minimal 5 Fitur Baru — di sini 8)
-- Menggunakan Window Functions (LAG, AVG OVER, SUM OVER), Rasio, & Segmentasi
-- ============================================================================

DROP MATERIALIZED VIEW IF EXISTS staging.mv_climate_features CASCADE;

CREATE MATERIALIZED VIEW staging.mv_climate_features AS
SELECT
    e.*,

    -- Fitur 1: Amplitudo / Rentang Suhu Harian (Selisih Tx - Tn)
    CASE
        WHEN e.tx IS NOT NULL AND e.tn IS NOT NULL
        THEN ROUND((e.tx - e.tn)::NUMERIC, 2)
        ELSE NULL
    END AS temp_range,

    -- Fitur 2: Perubahan Suhu Harian terhadap Hari Sebelumnya (Window Function LAG)
    ROUND(
        (e.tavg_imputed - LAG(e.tavg_imputed) OVER (
            PARTITION BY e.station_id
            ORDER BY e.date
        ))::NUMERIC,
        2
    ) AS tavg_diff_prev_day,

    -- Fitur 3: Moving Average Suhu 7 Hari per Stasiun (Window Function AVG OVER)
    ROUND(
        AVG(e.tavg_imputed) OVER (
            PARTITION BY e.station_id
            ORDER BY e.date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    ) AS tavg_7d_ma,

    -- Fitur 4: Akumulasi Curah Hujan 30 Hari per Stasiun (Window Function SUM OVER)
    ROUND(
        SUM(COALESCE(e.rr, 0)) OVER (
            PARTITION BY e.station_id
            ORDER BY e.date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    ) AS rr_30d_sum,

    -- Fitur 5: Klasifikasi Intensitas Hujan Resmi BMKG (Segmentasi)
    CASE
        WHEN e.rr IS NULL OR e.rr = 0 THEN 'tidak_hujan'
        WHEN e.rr < 20                THEN 'hujan_ringan'
        WHEN e.rr < 50                THEN 'hujan_sedang'
        WHEN e.rr < 100               THEN 'hujan_lebat'
        WHEN e.rr < 150               THEN 'hujan_sangat_lebat'
        ELSE 'hujan_ekstrem'
    END AS rain_category,

    -- Fitur 6: Indikator Hari Hujan (Boolean)
    (e.rr IS NOT NULL AND e.rr > 0) AS is_rainy_day,

    -- Fitur 7: Klasifikasi Musim Indonesia Berbasis Bulan (Waktu)
    CASE
        WHEN EXTRACT(MONTH FROM e.date) IN (10, 11, 12, 1, 2, 3) THEN 'musim_hujan'
        ELSE 'musim_kemarau'
    END AS season_name,

    -- Fitur 8: Indeks Kenyamanan Termal (Thom Discomfort Index — Rasio/Formula Iklim)
    ROUND(
        (
            e.tavg_imputed
            - 0.55 * (1.0 - 0.01 * e.rh_avg_imputed) * (e.tavg_imputed - 14.5)
        )::NUMERIC,
        2
    ) AS discomfort_index

FROM staging.stg_climate_enriched e;

CREATE UNIQUE INDEX idx_mv_climate_features_pk
    ON staging.mv_climate_features (station_id, date);
