-- ============================================================================
-- TUGAS BESAR BIG DATA — BAGIAN II: PIPELINE ELT
-- Skrip 01: Data Cleaning, Deduplikasi, Outlier (IQR), & Standarisasi (Silver)
-- Dijalankan murni di dalam PostgreSQL terhadap schema `raw` -> `staging`
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. staging.stg_station_detail (CSV Sumber 1b + Mapping Kode Provinsi BPS)
-- ----------------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_station_detail CASCADE;

CREATE TABLE staging.stg_station_detail AS
WITH dedup_station AS (
    SELECT
        TRIM(station_id)::INTEGER                                       AS station_id,
        TRIM(REGEXP_REPLACE(station_name, '\s+', ' ', 'g'))             AS station_name,
        TRIM(REGEXP_REPLACE(region_name,  '\s+', ' ', 'g'))             AS region_name,
        CASE WHEN TRIM(latitude)    ~ '^-?[0-9]+(\.[0-9]+)?$'
             THEN TRIM(latitude)::NUMERIC(10, 6) END                    AS latitude,
        CASE WHEN TRIM(longitude)   ~ '^-?[0-9]+(\.[0-9]+)?$'
             THEN TRIM(longitude)::NUMERIC(10, 6) END                   AS longitude,
        CASE WHEN TRIM(region_id)   ~ '^-?[0-9]+$'
             THEN TRIM(region_id)::INTEGER END                          AS region_id,
        CASE WHEN TRIM(province_id) ~ '^-?[0-9]+$'
             THEN TRIM(province_id)::INTEGER END                        AS province_id,
        (station_name ~ '\s{2,}' OR station_name <> TRIM(station_name)) AS flag_station_name_cleaned,
        _loaded_at,
        _source_file,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(station_id)
            ORDER BY _loaded_at DESC
        ) AS rn
    FROM raw.raw_station_detail
)
SELECT
    station_id,
    station_name,
    region_name,
    latitude,
    longitude,
    region_id,
    province_id,
    -- Pemetaan province_id BMKG (1..34) ke kode resmi BPS ('11'..'94') untuk JOIN ke API EMSIFA
    CASE province_id
        WHEN  1 THEN '11'  -- Aceh
        WHEN  2 THEN '12'  -- Sumatera Utara
        WHEN  3 THEN '13'  -- Sumatera Barat
        WHEN  4 THEN '14'  -- Riau
        WHEN  5 THEN '15'  -- Jambi
        WHEN  6 THEN '16'  -- Sumatera Selatan
        WHEN  7 THEN '17'  -- Bengkulu
        WHEN  8 THEN '18'  -- Lampung
        WHEN  9 THEN '19'  -- Kepulauan Bangka Belitung
        WHEN 10 THEN '21'  -- Kepulauan Riau
        WHEN 11 THEN '31'  -- DKI Jakarta
        WHEN 12 THEN '32'  -- Jawa Barat
        WHEN 13 THEN '33'  -- Jawa Tengah
        WHEN 14 THEN '34'  -- DI Yogyakarta
        WHEN 15 THEN '35'  -- Jawa Timur
        WHEN 16 THEN '36'  -- Banten
        WHEN 17 THEN '51'  -- Bali
        WHEN 18 THEN '52'  -- Nusa Tenggara Barat
        WHEN 19 THEN '53'  -- Nusa Tenggara Timur
        WHEN 20 THEN '61'  -- Kalimantan Barat
        WHEN 21 THEN '62'  -- Kalimantan Tengah
        WHEN 22 THEN '63'  -- Kalimantan Selatan
        WHEN 23 THEN '64'  -- Kalimantan Timur
        WHEN 24 THEN '71'  -- Sulawesi Utara
        WHEN 25 THEN '72'  -- Sulawesi Tengah
        WHEN 26 THEN '73'  -- Sulawesi Selatan
        WHEN 27 THEN '74'  -- Sulawesi Tenggara
        WHEN 28 THEN '75'  -- Gorontalo
        WHEN 29 THEN '76'  -- Sulawesi Barat
        WHEN 30 THEN '81'  -- Maluku
        WHEN 31 THEN '82'  -- Maluku Utara
        WHEN 32 THEN '94'  -- Papua
        WHEN 33 THEN '91'  -- Papua Barat
        WHEN 34 THEN '65'  -- Kalimantan Utara
        ELSE NULL
    END AS bps_province_code,
    flag_station_name_cleaned,
    _loaded_at,
    _source_file
FROM dedup_station
WHERE rn = 1;

ALTER TABLE staging.stg_station_detail
    ADD CONSTRAINT pk_stg_station_detail PRIMARY KEY (station_id);


-- ----------------------------------------------------------------------------
-- 2. staging.stg_api_elevation (Ekstraksi JSONB dari Open-Meteo Elevation API)
-- ----------------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_api_elevation CASCADE;

CREATE TABLE staging.stg_api_elevation AS
WITH parsed_elev AS (
    SELECT
        TRIM(station_id)::INTEGER                               AS station_id,
        CASE WHEN (payload->>'elevation_m') ~ '^-?[0-9]+(\.[0-9]+)?$'
             THEN (payload->>'elevation_m')::NUMERIC(8, 2) END  AS elevation_m,
        payload->>'api_source'                                  AS api_source,
        _loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(station_id)
            ORDER BY _loaded_at DESC
        ) AS rn
    FROM raw.raw_api_elevation
)
SELECT
    station_id,
    elevation_m,
    CASE
        WHEN elevation_m IS NULL THEN 'unknown'
        WHEN elevation_m < 100   THEN 'dataran_rendah'
        WHEN elevation_m < 500   THEN 'dataran_menengah'
        ELSE 'dataran_tinggi'
    END AS elevation_zone,
    api_source,
    _loaded_at
FROM parsed_elev
WHERE rn = 1;

ALTER TABLE staging.stg_api_elevation
    ADD CONSTRAINT pk_stg_api_elevation PRIMARY KEY (station_id);


-- ----------------------------------------------------------------------------
-- 3. staging.stg_api_provinces (Ekstraksi JSONB dari EMSIFA Wilayah API)
-- ----------------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_api_provinces CASCADE;

CREATE TABLE staging.stg_api_provinces AS
WITH parsed_prov AS (
    SELECT
        TRIM(payload->>'id')                AS bps_province_code,
        INITCAP(TRIM(payload->>'name'))     AS province_name,
        _loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(payload->>'id')
            ORDER BY _loaded_at DESC
        ) AS rn
    FROM raw.raw_api_provinces
)
SELECT
    bps_province_code,
    province_name,
    _loaded_at
FROM parsed_prov
WHERE rn = 1;

ALTER TABLE staging.stg_api_provinces
    ADD CONSTRAINT pk_stg_api_provinces PRIMARY KEY (bps_province_code);


-- ----------------------------------------------------------------------------
-- 4. staging.stg_climate_data (Cleaning, Deduplikasi ROW_NUMBER, IQR Capping,
--    COALESCE Imputation, & Min-Max Normalization di PostgreSQL)
-- ----------------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_climate_data CASCADE;

CREATE TABLE staging.stg_climate_data AS
WITH base_cast AS (
    SELECT
        TRIM(station_id)::INTEGER                                             AS station_id,
        TO_DATE(TRIM(date), 'DD-MM-YYYY')                                     AS date,
        CASE WHEN TRIM(tn)     ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(tn)::NUMERIC(8, 2)     END AS raw_tn,
        CASE WHEN TRIM(tx)     ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(tx)::NUMERIC(8, 2)     END AS raw_tx,
        CASE WHEN TRIM(tavg)   ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(tavg)::NUMERIC(8, 2)   END AS raw_tavg,
        CASE WHEN TRIM(rh_avg) ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(rh_avg)::NUMERIC(8, 2) END AS raw_rh_avg,
        CASE WHEN TRIM(rr)     ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(rr)::NUMERIC(10, 2)    END AS raw_rr,
        CASE WHEN TRIM(ss)     ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(ss)::NUMERIC(8, 2)     END AS raw_ss,
        CASE WHEN TRIM(ff_x)   ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(ff_x)::NUMERIC(8, 2)   END AS raw_ff_x,
        CASE WHEN TRIM(ddd_x)  ~ '^-?[0-9]+(\.[0-9]+)?$' THEN ROUND(TRIM(ddd_x)::NUMERIC)::INTEGER END AS raw_ddd_x,
        CASE WHEN TRIM(ff_avg) ~ '^-?[0-9]+(\.[0-9]+)?$' THEN TRIM(ff_avg)::NUMERIC(8, 2) END AS raw_ff_avg,
        COALESCE(NULLIF(TRIM(ddd_car), ''), 'UNKNOWN')                        AS ddd_car_clean,
        (ddd_car <> TRIM(ddd_car))                                            AS flag_ddd_car_trimmed,
        _loaded_at,
        _source_file,
        -- Deduplikasi di sisi warehouse berdasarkan Primary Key (station_id, date)
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(station_id)::INTEGER, TO_DATE(TRIM(date), 'DD-MM-YYYY')
            ORDER BY _loaded_at DESC
        ) AS rn
    FROM raw.raw_climate_data
),
deduped AS (
    SELECT * FROM base_cast WHERE rn = 1
),
domain_cleaned AS (
    SELECT
        station_id,
        date,
        -- Validasi domain fisik iklim Indonesia: nilai mustahil -> NULL + boolean flag
        CASE WHEN raw_tn   BETWEEN -10 AND 50 THEN raw_tn   ELSE NULL END AS tn_ranged,
        CASE WHEN raw_tx   BETWEEN -10 AND 50 THEN raw_tx   ELSE NULL END AS tx_ranged,
        CASE WHEN raw_tavg BETWEEN -10 AND 50 THEN raw_tavg ELSE NULL END AS tavg_ranged,
        CASE WHEN raw_rh_avg BETWEEN 0 AND 100 THEN raw_rh_avg ELSE NULL END AS rh_ranged,
        CASE WHEN raw_rr >= 0 THEN raw_rr ELSE NULL END                      AS rr_clean,
        CASE WHEN raw_ss BETWEEN 0 AND 12 THEN raw_ss ELSE NULL END          AS ss_clean,
        CASE WHEN raw_ff_x BETWEEN 0 AND 60 THEN raw_ff_x ELSE NULL END      AS ff_x_clean,
        CASE WHEN raw_ddd_x BETWEEN 0 AND 360 THEN raw_ddd_x::SMALLINT ELSE NULL END AS ddd_x_clean,
        CASE WHEN raw_ff_avg BETWEEN 0 AND 60 THEN raw_ff_avg ELSE NULL END  AS ff_avg_ranged,
        ddd_car_clean,
        flag_ddd_car_trimmed,
        (raw_tn   IS NOT NULL AND (raw_tn   < -10 OR raw_tn   > 50))         AS flag_invalid_tn,
        (raw_tx   IS NOT NULL AND (raw_tx   < -10 OR raw_tx   > 50))         AS flag_invalid_tx,
        (raw_tavg IS NOT NULL AND (raw_tavg < -10 OR raw_tavg > 50))         AS flag_invalid_tavg,
        (raw_rh_avg IS NOT NULL AND (raw_rh_avg < 0 OR raw_rh_avg > 100))    AS flag_invalid_rh,
        (raw_rr IS NOT NULL AND raw_rr < 0)                                  AS flag_invalid_rr,
        (raw_ss IS NOT NULL AND (raw_ss < 0 OR raw_ss > 12))                 AS flag_invalid_ss,
        (raw_ff_x IS NOT NULL AND (raw_ff_x < 0 OR raw_ff_x > 60))           AS flag_invalid_ff_x,
        (raw_ddd_x IS NOT NULL AND (raw_ddd_x < 0 OR raw_ddd_x > 360))       AS flag_invalid_ddd_x,
        (raw_ff_avg IS NOT NULL AND (raw_ff_avg < 0 OR raw_ff_avg > 60))     AS flag_invalid_ff_avg,
        _loaded_at,
        _source_file
    FROM deduped
),
-- Hitung batas IQR (Q1 - 1.5*IQR dan Q3 + 1.5*IQR) pakai PERCENTILE_CONT di SQL
iqr_bounds AS (
    SELECT
        PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY tavg_ranged)   AS tavg_q1,
        PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY tavg_ranged)   AS tavg_q3,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY tavg_ranged)   AS tavg_global_med,
        PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY rh_ranged)     AS rh_q1,
        PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY rh_ranged)     AS rh_q3,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY rh_ranged)     AS rh_global_med,
        PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY ff_avg_ranged) AS ff_q1,
        PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY ff_avg_ranged) AS ff_q3,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ff_avg_ranged) AS ff_global_med
    FROM domain_cleaned
),
-- Median per stasiun untuk imputasi COALESCE pada kolom *_imputed
station_medians AS (
    SELECT
        station_id,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY tavg_ranged)   AS stn_tavg_med,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY rh_ranged)     AS stn_rh_med,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ff_avg_ranged) AS stn_ff_med
    FROM domain_cleaned
    GROUP BY station_id
),
capped_and_imputed AS (
    SELECT
        d.station_id,
        d.date,
        CASE WHEN d.tn_ranged IS NOT NULL AND d.tx_ranged IS NOT NULL AND d.tn_ranged > d.tx_ranged
             THEN NULL ELSE d.tn_ranged END AS tn,
        CASE WHEN d.tn_ranged IS NOT NULL AND d.tx_ranged IS NOT NULL AND d.tn_ranged > d.tx_ranged
             THEN NULL ELSE d.tx_ranged END AS tx,

        -- Outlier Capping (Winsorizing) berbasis IQR + flag
        CASE
            WHEN d.tavg_ranged IS NULL THEN NULL
            WHEN d.tavg_ranged < (b.tavg_q1 - 1.5 * (b.tavg_q3 - b.tavg_q1))
                 THEN ROUND((b.tavg_q1 - 1.5 * (b.tavg_q3 - b.tavg_q1))::NUMERIC, 2)
            WHEN d.tavg_ranged > (b.tavg_q3 + 1.5 * (b.tavg_q3 - b.tavg_q1))
                 THEN ROUND((b.tavg_q3 + 1.5 * (b.tavg_q3 - b.tavg_q1))::NUMERIC, 2)
            ELSE d.tavg_ranged
        END AS tavg,
        (d.tavg_ranged IS NOT NULL AND (
            d.tavg_ranged < (b.tavg_q1 - 1.5 * (b.tavg_q3 - b.tavg_q1))
            OR d.tavg_ranged > (b.tavg_q3 + 1.5 * (b.tavg_q3 - b.tavg_q1))
        )) AS flag_outlier_tavg,

        CASE
            WHEN d.rh_ranged IS NULL THEN NULL
            WHEN d.rh_ranged < GREATEST(0, b.rh_q1 - 1.5 * (b.rh_q3 - b.rh_q1))
                 THEN ROUND(GREATEST(0, b.rh_q1 - 1.5 * (b.rh_q3 - b.rh_q1))::NUMERIC, 2)
            WHEN d.rh_ranged > LEAST(100, b.rh_q3 + 1.5 * (b.rh_q3 - b.rh_q1))
                 THEN ROUND(LEAST(100, b.rh_q3 + 1.5 * (b.rh_q3 - b.rh_q1))::NUMERIC, 2)
            ELSE d.rh_ranged
        END AS rh_avg,
        (d.rh_ranged IS NOT NULL AND (
            d.rh_ranged < GREATEST(0, b.rh_q1 - 1.5 * (b.rh_q3 - b.rh_q1))
            OR d.rh_ranged > LEAST(100, b.rh_q3 + 1.5 * (b.rh_q3 - b.rh_q1))
        )) AS flag_outlier_rh,

        d.rr_clean      AS rr,
        d.ss_clean      AS ss,
        d.ff_x_clean    AS ff_x,
        d.ddd_x_clean   AS ddd_x,
        CASE
            WHEN d.ff_avg_ranged IS NULL THEN NULL
            WHEN d.ff_avg_ranged > (b.ff_q3 + 1.5 * (b.ff_q3 - b.ff_q1))
                 THEN ROUND((b.ff_q3 + 1.5 * (b.ff_q3 - b.ff_q1))::NUMERIC, 2)
            ELSE d.ff_avg_ranged
        END AS ff_avg,
        (d.ff_avg_ranged IS NOT NULL AND d.ff_avg_ranged > (b.ff_q3 + 1.5 * (b.ff_q3 - b.ff_q1))) AS flag_outlier_ff_avg,

        -- Imputasi missing value via COALESCE (median stasiun -> median global) untuk kebutuhan analitik/ML
        ROUND(COALESCE(d.tavg_ranged, sm.stn_tavg_med, b.tavg_global_med)::NUMERIC, 2) AS tavg_imputed,
        ROUND(COALESCE(d.rh_ranged,   sm.stn_rh_med,   b.rh_global_med)::NUMERIC, 2)   AS rh_avg_imputed,
        ROUND(COALESCE(d.ff_avg_ranged, sm.stn_ff_med, b.ff_global_med)::NUMERIC, 2)   AS ff_avg_imputed,

        d.ddd_car_clean AS ddd_car,
        -- Ordinal/label encoding arah angin 8 mata angin + Calm/Unknown
        CASE d.ddd_car_clean
            WHEN 'C'  THEN 0
            WHEN 'N'  THEN 1
            WHEN 'NE' THEN 2
            WHEN 'E'  THEN 3
            WHEN 'SE' THEN 4
            WHEN 'S'  THEN 5
            WHEN 'SW' THEN 6
            WHEN 'W'  THEN 7
            WHEN 'NW' THEN 8
            ELSE -1
        END::SMALLINT AS ddd_car_code,

        (d.tn_ranged IS NOT NULL AND d.tx_ranged IS NOT NULL AND d.tn_ranged > d.tx_ranged) AS flag_tn_gt_tx,
        d.flag_invalid_tn,
        d.flag_invalid_tx,
        d.flag_invalid_tavg,
        d.flag_invalid_rh,
        d.flag_invalid_rr,
        d.flag_invalid_ss,
        d.flag_invalid_ff_x,
        d.flag_invalid_ddd_x,
        d.flag_invalid_ff_avg,
        d.flag_ddd_car_trimmed,
        (
            d.flag_invalid_tn OR d.flag_invalid_tx OR d.flag_invalid_tavg
            OR (d.tn_ranged IS NOT NULL AND d.tx_ranged IS NOT NULL AND d.tn_ranged > d.tx_ranged)
            OR d.flag_invalid_rh OR d.flag_invalid_rr OR d.flag_invalid_ss
            OR d.flag_invalid_ff_x OR d.flag_invalid_ddd_x OR d.flag_invalid_ff_avg
        ) AS has_any_anomaly,
        (d.tavg_ranged IS NULL OR d.rh_ranged IS NULL OR d.rr_clean IS NULL OR d.ss_clean IS NULL) AS has_missing_core,
        d._loaded_at,
        d._source_file
    FROM domain_cleaned d
    CROSS JOIN iqr_bounds b
    LEFT JOIN station_medians sm ON d.station_id = sm.station_id
)
SELECT
    *,
    -- Normalisasi Min-Max [0, 1] untuk 2 kolom numerik utama (kolom asli tetap dipertahankan)
    ROUND(
        (tavg_imputed - MIN(tavg_imputed) OVER ()) /
        NULLIF(MAX(tavg_imputed) OVER () - MIN(tavg_imputed) OVER (), 0),
        4
    ) AS tavg_norm,
    ROUND(
        (rh_avg_imputed - MIN(rh_avg_imputed) OVER ()) /
        NULLIF(MAX(rh_avg_imputed) OVER () - MIN(rh_avg_imputed) OVER (), 0),
        4
    ) AS rh_avg_norm
FROM capped_and_imputed;

ALTER TABLE staging.stg_climate_data
    ADD CONSTRAINT pk_stg_climate_data PRIMARY KEY (station_id, date);
