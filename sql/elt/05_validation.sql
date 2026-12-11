-- ============================================================================
-- TUGAS BESAR BIG DATA — BAGIAN II: PIPELINE ELT
-- Skrip 05: 6 Aturan Validasi Kualitas Data di Sisi Warehouse (PASS / FAIL)
-- Selaras dengan Bagian 6.2.d & 7.2 agar hasil ETL dan ELT dapat dibandingkan
-- ============================================================================

DROP TABLE IF EXISTS meta.validation_results CASCADE;

CREATE TABLE meta.validation_results (
    rule_no         INTEGER PRIMARY KEY,
    rule_name       TEXT NOT NULL,
    expected        TEXT NOT NULL,
    actual_value    TEXT NOT NULL,
    violations      BIGINT NOT NULL,
    status          TEXT NOT NULL,
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 1. Uniqueness Check: Primary Key (station_id, date) pada tabel fakta harus unik
INSERT INTO meta.validation_results (rule_no, rule_name, expected, actual_value, violations, status)
SELECT
    1,
    'Uniqueness check (PK station_id, date)',
    '0 duplikat',
    COUNT(*)::TEXT || ' duplikat',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM (
    SELECT station_id, date
    FROM mart.fct_climate_daily
    GROUP BY station_id, date
    HAVING COUNT(*) > 1
) dup;

-- 2. Null Check: Kolom wajib (station_id, date, date_key, tavg_imputed, rh_avg_imputed) tidak boleh NULL
INSERT INTO meta.validation_results (rule_no, rule_name, expected, actual_value, violations, status)
SELECT
    2,
    'Null check kolom wajib',
    '0 NULL pada kolom wajib',
    COUNT(*)::TEXT || ' baris NULL',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM mart.fct_climate_daily
WHERE station_id IS NULL
   OR date IS NULL
   OR date_key IS NULL
   OR tavg_imputed IS NULL
   OR rh_avg_imputed IS NULL;

-- 3. Range Check: Seluruh parameter berada dalam rentang domain fisik valid
INSERT INTO meta.validation_results (rule_no, rule_name, expected, actual_value, violations, status)
SELECT
    3,
    'Range check (RH 0-100, RR>=0, ss 0-12, ddd_x 0-360, ff_x 0-60, Tn<=Tx)',
    '0 baris melanggar rentang',
    COUNT(*)::TEXT || ' baris melanggar',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM mart.fct_climate_daily
WHERE (rh_avg IS NOT NULL AND (rh_avg < 0 OR rh_avg > 100))
   OR (rr     IS NOT NULL AND rr < 0)
   OR (ss     IS NOT NULL AND (ss < 0 OR ss > 12))
   OR (ddd_x  IS NOT NULL AND (ddd_x < 0 OR ddd_x > 360))
   OR (ff_x   IS NOT NULL AND (ff_x < 0 OR ff_x > 60))
   OR (tn IS NOT NULL AND tx IS NOT NULL AND tn > tx);

-- 4. Datatype Consistency: Verifikasi tipe kolom kunci pada mart.fct_climate_daily
INSERT INTO meta.validation_results (rule_no, rule_name, expected, actual_value, violations, status)
WITH expected_types(col_name, exp_type) AS (
    VALUES
        ('station_id', 'integer'),
        ('date', 'date'),
        ('tavg_imputed', 'numeric'),
        ('rh_avg_imputed', 'numeric'),
        ('is_rainy_day', 'boolean'),
        ('rain_category', 'text')
),
mismatches AS (
    SELECT e.col_name
    FROM expected_types e
    LEFT JOIN information_schema.columns c
      ON c.table_schema = 'mart'
     AND c.table_name = 'fct_climate_daily'
     AND c.column_name = e.col_name
    WHERE c.data_type IS DISTINCT FROM e.exp_type
)
SELECT
    4,
    'Datatype consistency (data dictionary)',
    '0 kolom tipe tidak sesuai',
    COUNT(*)::TEXT || ' kolom tidak sesuai',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM mismatches;

-- 5. Referential Integrity: Tidak ada orphan foreign key terhadap dim_station & dim_date
INSERT INTO meta.validation_results (rule_no, rule_name, expected, actual_value, violations, status)
WITH orphans AS (
    SELECT f.station_id
    FROM mart.fct_climate_daily f
    LEFT JOIN mart.dim_station s ON f.station_id = s.station_id
    LEFT JOIN mart.dim_date    d ON f.date = d.date
    WHERE s.station_id IS NULL OR d.date IS NULL
)
SELECT
    5,
    'Referential integrity (FK dim_station & dim_date)',
    '0 orphan key',
    COUNT(*)::TEXT || ' orphan key',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM orphans;

-- 6. Distribusi Data Sebelum-Sesudah: Selisih mean tavg valid (raw vs mart) < 1.0 C
INSERT INTO meta.validation_results (rule_no, rule_name, expected, actual_value, violations, status)
WITH raw_stat AS (
    SELECT AVG(TRIM(tavg)::NUMERIC) AS mean_raw
    FROM raw.raw_climate_data
    WHERE TRIM(tavg) ~ '^-?[0-9]+(\.[0-9]+)?$'
      AND TRIM(tavg)::NUMERIC BETWEEN -10 AND 50
),
mart_stat AS (
    SELECT AVG(tavg_imputed) AS mean_mart
    FROM mart.fct_climate_daily
),
diff_calc AS (
    SELECT
        ROUND(r.mean_raw, 4)  AS mean_raw,
        ROUND(m.mean_mart, 4) AS mean_mart,
        ROUND(ABS(r.mean_raw - m.mean_mart), 4) AS abs_diff
    FROM raw_stat r CROSS JOIN mart_stat m
)
SELECT
    6,
    'Distribusi data sebelum-sesudah (selisih mean tavg < 1.0 C)',
    'Selisih absolut < 1.0 C',
    'raw=' || mean_raw || ' C, mart=' || mean_mart || ' C (diff=' || abs_diff || ' C)',
    CASE WHEN abs_diff < 1.0 THEN 0 ELSE 1 END,
    CASE WHEN abs_diff < 1.0 THEN 'PASS' ELSE 'FAIL' END
FROM diff_calc;
