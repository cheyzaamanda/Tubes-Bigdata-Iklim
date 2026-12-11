-- ============================================================================
-- TUGAS BESAR BIG DATA — BAGIAN II: PIPELINE ELT
-- Skrip 04: Pembentukan Star Schema & Tabel Agregat di Schema `mart` (Gold)
-- Dimensi: mart.dim_date, mart.dim_province, mart.dim_station
-- Fakta  : mart.fct_climate_daily (PK + 3 FK + CHECK Constraints)
-- Marts  : mart_climate_monthly, mart_climate_yearly_province, mart_data_quality
-- ============================================================================

DROP TABLE IF EXISTS mart.mart_data_quality CASCADE;
DROP TABLE IF EXISTS mart.mart_climate_yearly_province CASCADE;
DROP TABLE IF EXISTS mart.mart_climate_monthly CASCADE;
DROP TABLE IF EXISTS mart.fct_climate_daily CASCADE;
DROP TABLE IF EXISTS mart.dim_station CASCADE;
DROP TABLE IF EXISTS mart.dim_province CASCADE;
DROP TABLE IF EXISTS mart.dim_date CASCADE;

-- ----------------------------------------------------------------------------
-- 1. DIMENSI 1: mart.dim_date
-- ----------------------------------------------------------------------------
CREATE TABLE mart.dim_date AS
SELECT DISTINCT
    TO_CHAR(date, 'YYYYMMDD')::INTEGER                     AS date_key,
    date,
    EXTRACT(YEAR    FROM date)::SMALLINT                   AS year,
    EXTRACT(QUARTER FROM date)::SMALLINT                   AS quarter,
    EXTRACT(MONTH   FROM date)::SMALLINT                   AS month,
    TRIM(TO_CHAR(date, 'Month'))                           AS month_name,
    EXTRACT(DAY     FROM date)::SMALLINT                   AS day,
    EXTRACT(ISODOW  FROM date)::SMALLINT                   AS day_of_week,
    (EXTRACT(ISODOW FROM date) IN (6, 7))                  AS is_weekend,
    CASE
        WHEN EXTRACT(MONTH FROM date) IN (10, 11, 12, 1, 2, 3) THEN 'musim_hujan'
        ELSE 'musim_kemarau'
    END                                                    AS season_name
FROM staging.mv_climate_features
ORDER BY date;

ALTER TABLE mart.dim_date
    ADD CONSTRAINT pk_dim_date PRIMARY KEY (date);

CREATE UNIQUE INDEX idx_dim_date_key ON mart.dim_date (date_key);

-- ----------------------------------------------------------------------------
-- 2. DIMENSI 2: mart.dim_province (Diperkaya dari EMSIFA API JSON)
-- ----------------------------------------------------------------------------
CREATE TABLE mart.dim_province AS
SELECT
    province_id,
    MAX(bps_province_code)                                 AS bps_province_code,
    MAX(province_name)                                     AS province_name,
    COUNT(*)                                               AS total_stations,
    COUNT(*) FILTER (WHERE has_climate_data)               AS active_stations,
    ROUND(AVG(elevation_m)::NUMERIC, 2)                    AS avg_elevation_m
FROM staging.stg_station_enriched
GROUP BY province_id
ORDER BY province_id;

ALTER TABLE mart.dim_province
    ADD CONSTRAINT pk_dim_province PRIMARY KEY (province_id);

-- ----------------------------------------------------------------------------
-- 3. DIMENSI 3: mart.dim_station (Diperkaya Open-Meteo Elevation + EMSIFA API)
-- ----------------------------------------------------------------------------
CREATE TABLE mart.dim_station AS
SELECT
    station_id,
    station_name,
    region_name,
    region_id,
    province_id,
    bps_province_code,
    province_name,
    latitude,
    longitude,
    elevation_m,
    elevation_zone,
    has_climate_data,
    flag_station_name_cleaned
FROM staging.stg_station_enriched;

ALTER TABLE mart.dim_station
    ADD CONSTRAINT pk_dim_station PRIMARY KEY (station_id),
    ADD CONSTRAINT fk_dim_station_province FOREIGN KEY (province_id) REFERENCES mart.dim_province(province_id);

-- ----------------------------------------------------------------------------
-- 4. TABEL FAKTA UTAMA: mart.fct_climate_daily (Star Schema)
-- ----------------------------------------------------------------------------
CREATE TABLE mart.fct_climate_daily AS
SELECT
    TO_CHAR(f.date, 'YYYYMMDD')::INTEGER AS date_key,
    f.station_id,
    f.date,
    f.province_id,
    f.tn,
    f.tx,
    f.tavg,
    f.tavg_imputed,
    f.tavg_norm,
    f.rh_avg,
    f.rh_avg_imputed,
    f.rh_avg_norm,
    f.rr,
    f.ss,
    f.ff_x,
    f.ddd_x,
    f.ff_avg,
    f.ff_avg_imputed,
    f.ddd_car,
    f.ddd_car_code,
    -- 8 Fitur Baru Hasil Feature Engineering SQL
    f.temp_range,
    f.tavg_diff_prev_day,
    f.tavg_7d_ma,
    f.rr_30d_sum,
    f.rain_category,
    f.is_rainy_day,
    f.season_name,
    f.discomfort_index,
    -- Flag Kualitas Data & Outlier
    f.flag_outlier_tavg,
    f.flag_outlier_rh,
    f.flag_outlier_ff_avg,
    f.flag_tn_gt_tx,
    f.has_any_anomaly,
    f.has_missing_core
FROM staging.mv_climate_features f;

ALTER TABLE mart.fct_climate_daily
    ADD CONSTRAINT pk_fct_climate_daily PRIMARY KEY (station_id, date),
    ADD CONSTRAINT fk_fct_station  FOREIGN KEY (station_id)  REFERENCES mart.dim_station(station_id),
    ADD CONSTRAINT fk_fct_date     FOREIGN KEY (date)        REFERENCES mart.dim_date(date),
    ADD CONSTRAINT fk_fct_province FOREIGN KEY (province_id) REFERENCES mart.dim_province(province_id),
    ADD CONSTRAINT chk_rh_range    CHECK (rh_avg IS NULL OR (rh_avg >= 0 AND rh_avg <= 100)),
    ADD CONSTRAINT chk_rr_nonneg   CHECK (rr IS NULL OR rr >= 0),
    ADD CONSTRAINT chk_ss_range    CHECK (ss IS NULL OR (ss >= 0 AND ss <= 12)),
    ADD CONSTRAINT chk_ddd_x_range CHECK (ddd_x IS NULL OR (ddd_x >= 0 AND ddd_x <= 360)),
    ADD CONSTRAINT chk_ff_x_range  CHECK (ff_x IS NULL OR (ff_x >= 0 AND ff_x <= 60)),
    ADD CONSTRAINT chk_tn_le_tx    CHECK (tn IS NULL OR tx IS NULL OR tn <= tx);

CREATE INDEX idx_fct_climate_date     ON mart.fct_climate_daily (date);
CREATE INDEX idx_fct_climate_province ON mart.fct_climate_daily (province_id);

-- ----------------------------------------------------------------------------
-- 5. MART AGREGAT 1: mart.mart_climate_monthly
-- ----------------------------------------------------------------------------
CREATE TABLE mart.mart_climate_monthly AS
SELECT
    f.station_id,
    s.station_name,
    s.province_id,
    s.province_name,
    s.elevation_zone,
    d.year,
    d.month,
    COUNT(*)                                           AS total_days_recorded,
    ROUND(AVG(f.tn), 2)                                AS avg_tn,
    ROUND(AVG(f.tx), 2)                                AS avg_tx,
    ROUND(AVG(f.tavg_imputed), 2)                      AS avg_tavg,
    ROUND(AVG(f.temp_range), 2)                        AS avg_temp_range,
    ROUND(SUM(f.rr), 2)                                AS total_rr,
    COUNT(*) FILTER (WHERE f.is_rainy_day)             AS rainy_days,
    ROUND(AVG(f.rh_avg_imputed), 2)                    AS avg_rh_avg,
    ROUND(AVG(f.ss), 2)                                AS avg_ss,
    ROUND(AVG(f.discomfort_index), 2)                  AS avg_discomfort_index
FROM mart.fct_climate_daily f
JOIN mart.dim_station s ON f.station_id = s.station_id
JOIN mart.dim_date    d ON f.date = d.date
GROUP BY f.station_id, s.station_name, s.province_id, s.province_name, s.elevation_zone, d.year, d.month;

ALTER TABLE mart.mart_climate_monthly
    ADD CONSTRAINT pk_mart_climate_monthly PRIMARY KEY (station_id, year, month);

-- ----------------------------------------------------------------------------
-- 6. MART AGREGAT 2: mart.mart_climate_yearly_province
-- ----------------------------------------------------------------------------
CREATE TABLE mart.mart_climate_yearly_province AS
SELECT
    p.province_id,
    p.province_name,
    d.year,
    COUNT(DISTINCT f.station_id)                       AS active_stations,
    COUNT(*)                                           AS total_observations,
    ROUND(AVG(f.tavg_imputed), 2)                      AS avg_tavg,
    ROUND(MIN(f.tn), 2)                                AS min_tn,
    ROUND(MAX(f.tx), 2)                                AS max_tx,
    ROUND(SUM(f.rr), 2)                                AS total_rr,
    COUNT(*) FILTER (WHERE f.is_rainy_day)             AS total_rainy_days,
    ROUND(AVG(f.rh_avg_imputed), 2)                    AS avg_rh_avg,
    ROUND(AVG(f.discomfort_index), 2)                  AS avg_discomfort_index
FROM mart.fct_climate_daily f
JOIN mart.dim_province p ON f.province_id = p.province_id
JOIN mart.dim_date     d ON f.date = d.date
GROUP BY p.province_id, p.province_name, d.year;

ALTER TABLE mart.mart_climate_yearly_province
    ADD CONSTRAINT pk_mart_climate_yearly_province PRIMARY KEY (province_id, year);

-- ----------------------------------------------------------------------------
-- 7. MART AGREGAT 3: mart.mart_data_quality
-- ----------------------------------------------------------------------------
CREATE TABLE mart.mart_data_quality AS
SELECT
    f.station_id,
    s.station_name,
    s.province_name,
    d.year,
    COUNT(*)                                                                AS total_records,
    CASE WHEN (d.year % 4 = 0 AND d.year % 100 <> 0) OR (d.year % 400 = 0)
         THEN 366 ELSE 365 END                                              AS expected_days_in_year,
    ROUND(
        100.0 * COUNT(*) /
        CASE WHEN (d.year % 4 = 0 AND d.year % 100 <> 0) OR (d.year % 400 = 0)
             THEN 366 ELSE 365 END, 2
    )                                                                       AS completeness_pct,
    ROUND(100.0 * COUNT(*) FILTER (WHERE f.rr     IS NULL) / COUNT(*), 2)   AS pct_missing_rr,
    ROUND(100.0 * COUNT(*) FILTER (WHERE f.rh_avg IS NULL) / COUNT(*), 2)   AS pct_missing_rh_avg,
    ROUND(100.0 * COUNT(*) FILTER (WHERE f.tavg   IS NULL) / COUNT(*), 2)   AS pct_missing_tavg,
    COUNT(*) FILTER (WHERE f.has_any_anomaly)                               AS anomaly_rows,
    COUNT(*) FILTER (WHERE f.flag_outlier_tavg OR f.flag_outlier_rh OR f.flag_outlier_ff_avg) AS outlier_capped_rows
FROM mart.fct_climate_daily f
JOIN mart.dim_station s ON f.station_id = s.station_id
JOIN mart.dim_date    d ON f.date = d.date
GROUP BY f.station_id, s.station_name, s.province_name, d.year;

ALTER TABLE mart.mart_data_quality
    ADD CONSTRAINT pk_mart_data_quality PRIMARY KEY (station_id, year);
