-- 1. Verifikasi jumlah baris setiap tabel ETL.
SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM etl.dim_date
UNION ALL SELECT 'dim_station', COUNT(*) FROM etl.dim_station
UNION ALL SELECT 'fct_climate_daily', COUNT(*) FROM etl.fct_climate_daily;

-- 2. Pemeriksaan orphan foreign key.
SELECT COUNT(*) AS orphan_station_keys FROM etl.fct_climate_daily f
LEFT JOIN etl.dim_station s ON f.station_key=s.station_key WHERE s.station_key IS NULL;

-- 3. KPI iklim bulanan.
SELECT d.year,d.month,ROUND(AVG(f.tavg),2) AS avg_temperature,
       ROUND(AVG(f.rh_avg),2) AS avg_humidity,ROUND(SUM(f.rr),2) AS total_rainfall
FROM etl.fct_climate_daily f JOIN etl.dim_date d USING(date_key)
GROUP BY d.year,d.month ORDER BY d.year,d.month;

-- 4. Top 10 provinsi berdasarkan curah hujan rata-rata.
SELECT s.province_name,ROUND(AVG(f.rr),2) AS avg_rainfall
FROM etl.fct_climate_daily f JOIN etl.dim_station s USING(station_key)
GROUP BY s.province_name ORDER BY avg_rainfall DESC LIMIT 10;

-- 5. Pertumbuhan month-over-month jumlah curah hujan.
WITH m AS (SELECT d.year,d.month,SUM(f.rr) AS rainfall FROM etl.fct_climate_daily f
JOIN etl.dim_date d USING(date_key) GROUP BY d.year,d.month)
SELECT year,month,rainfall,LAG(rainfall) OVER(ORDER BY year,month) AS previous_month,
       ROUND(100*(rainfall-LAG(rainfall) OVER(ORDER BY year,month))/NULLIF(LAG(rainfall) OVER(ORDER BY year,month),0),2) AS mom_pct
FROM m ORDER BY year,month;

-- 6. Ranking stasiun berdasarkan suhu rata-rata per provinsi.
WITH x AS (SELECT s.province_name,s.station_name,AVG(f.tavg) AS avg_temp FROM etl.fct_climate_daily f
JOIN etl.dim_station s USING(station_key) GROUP BY s.province_name,s.station_name)
SELECT *,RANK() OVER(PARTITION BY province_name ORDER BY avg_temp DESC) AS province_rank FROM x;

-- 7. Moving average curah hujan 7 hari per stasiun.
SELECT s.station_name,d.full_date,f.rr,
       AVG(f.rr) OVER(PARTITION BY f.station_key ORDER BY d.full_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rainfall_ma7
FROM etl.fct_climate_daily f JOIN etl.dim_station s USING(station_key)
JOIN etl.dim_date d USING(date_key);

-- 8. Analisis lintas dimensi provinsi x kategori intensitas hujan.
SELECT s.province_name,f.rain_intensity,COUNT(*) AS observation_count,
       ROUND(AVG(f.tavg),2) AS avg_temperature,ROUND(AVG(f.rr),2) AS avg_rainfall
FROM etl.fct_climate_daily f JOIN etl.dim_station s USING(station_key)
GROUP BY s.province_name,f.rain_intensity ORDER BY s.province_name,observation_count DESC;
