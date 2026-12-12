-- Star schema khusus output ETL. Terpisah dari schema mart milik pipeline ELT.
CREATE SCHEMA IF NOT EXISTS etl;
CREATE TABLE IF NOT EXISTS etl.dim_date (
 date_key INTEGER PRIMARY KEY, full_date DATE UNIQUE NOT NULL, year SMALLINT NOT NULL,
 quarter SMALLINT NOT NULL, month SMALLINT NOT NULL, day SMALLINT NOT NULL,
 day_of_week SMALLINT NOT NULL, day_name TEXT NOT NULL, is_weekend BOOLEAN NOT NULL
);
CREATE TABLE IF NOT EXISTS etl.dim_station (
 station_key BIGSERIAL PRIMARY KEY, station_id TEXT UNIQUE NOT NULL, station_name TEXT,
 region_name TEXT, province_id INTEGER, province_name TEXT, latitude NUMERIC(10,6),
 longitude NUMERIC(10,6), elevation_m NUMERIC(10,2), elevation_zone TEXT
);
CREATE TABLE IF NOT EXISTS etl.fct_climate_daily (
 climate_key BIGSERIAL PRIMARY KEY, date_key INTEGER NOT NULL REFERENCES etl.dim_date(date_key),
 station_key BIGINT NOT NULL REFERENCES etl.dim_station(station_key), station_id TEXT NOT NULL,
 tn NUMERIC(8,2), tx NUMERIC(8,2), tavg NUMERIC(8,2), tavg_imputed NUMERIC(8,2), tavg_norm NUMERIC(12,8),
 rh_avg NUMERIC(8,2), rh_avg_imputed NUMERIC(8,2), rh_avg_norm NUMERIC(12,8), rr NUMERIC(10,2),
 ss NUMERIC(8,2), ff_x NUMERIC(8,2), ddd_x NUMERIC(8,2), ff_avg NUMERIC(8,2),
 ddd_car TEXT, ddd_car_code SMALLINT, temp_range NUMERIC(8,2), rain_intensity TEXT,
 humidity_band TEXT, wind_speed_category TEXT, elevation_band TEXT, rainy_day SMALLINT,
 flag_outlier_tavg BOOLEAN, flag_outlier_rh_avg BOOLEAN, flag_outlier_ff_avg BOOLEAN,
 loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE(date_key,station_key)
);
