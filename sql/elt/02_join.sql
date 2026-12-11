-- ============================================================================
-- TUGAS BESAR BIG DATA — BAGIAN II: PIPELINE ELT
-- Skrip 02: Penggabungan Multi-Sumber (JOIN 3 Sumber di Sisi PostgreSQL)
-- Sumber 1a: staging.stg_climate_data (CSV iklim harian)
-- Sumber 1b: staging.stg_station_detail (CSV metadata stasiun)
-- Sumber 2 : staging.stg_api_elevation (REST API JSON Open-Meteo Elevation)
-- Sumber 3 : staging.stg_api_provinces (REST API JSON EMSIFA Wilayah Indonesia)
-- ============================================================================

DROP TABLE IF EXISTS staging.stg_station_enriched CASCADE;

CREATE TABLE staging.stg_station_enriched AS
SELECT
    s.station_id,
    s.station_name,
    s.region_name,
    s.latitude,
    s.longitude,
    s.region_id,
    s.province_id,
    s.bps_province_code,
    COALESCE(p.province_name, 'Unknown')        AS province_name,
    e.elevation_m,
    COALESCE(e.elevation_zone, 'unknown')       AS elevation_zone,
    EXISTS (
        SELECT 1 FROM staging.stg_climate_data c WHERE c.station_id = s.station_id
    )                                           AS has_climate_data,
    s.flag_station_name_cleaned
FROM staging.stg_station_detail s
LEFT JOIN staging.stg_api_elevation e
    ON s.station_id = e.station_id
LEFT JOIN staging.stg_api_provinces p
    ON s.bps_province_code = p.bps_province_code;

ALTER TABLE staging.stg_station_enriched
    ADD CONSTRAINT pk_stg_station_enriched PRIMARY KEY (station_id);


DROP TABLE IF EXISTS staging.stg_climate_enriched CASCADE;

CREATE TABLE staging.stg_climate_enriched AS
SELECT
    c.station_id,
    c.date,
    s.station_name,
    s.region_name,
    s.province_id,
    s.bps_province_code,
    s.province_name,
    s.latitude,
    s.longitude,
    s.elevation_m,
    s.elevation_zone,
    c.tn,
    c.tx,
    c.tavg,
    c.tavg_imputed,
    c.tavg_norm,
    c.rh_avg,
    c.rh_avg_imputed,
    c.rh_avg_norm,
    c.rr,
    c.ss,
    c.ff_x,
    c.ddd_x,
    c.ff_avg,
    c.ff_avg_imputed,
    c.ddd_car,
    c.ddd_car_code,
    c.flag_outlier_tavg,
    c.flag_outlier_rh,
    c.flag_outlier_ff_avg,
    c.flag_tn_gt_tx,
    c.flag_invalid_tn,
    c.flag_invalid_tx,
    c.flag_invalid_tavg,
    c.flag_invalid_rh,
    c.flag_invalid_rr,
    c.flag_invalid_ss,
    c.flag_invalid_ff_x,
    c.flag_invalid_ddd_x,
    c.flag_invalid_ff_avg,
    c.flag_ddd_car_trimmed,
    c.has_any_anomaly,
    c.has_missing_core
FROM staging.stg_climate_data c
INNER JOIN staging.stg_station_enriched s
    ON c.station_id = s.station_id;

ALTER TABLE staging.stg_climate_enriched
    ADD CONSTRAINT pk_stg_climate_enriched PRIMARY KEY (station_id, date);

CREATE INDEX idx_stg_climate_enriched_date
    ON staging.stg_climate_enriched (date);
