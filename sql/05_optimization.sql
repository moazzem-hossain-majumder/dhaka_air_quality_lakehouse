-- Physical design choices used for query performance.
-- scripts/benchmark.py measures each one and writes docs/benchmark.md.

-- 1. Range partitioning by year on observed_at_utc (see 01_warehouse_ddl.sql).
--    Queries filtered on a time range only read the matching yearly partitions.

-- 2. Secondary index for date based filters and joins to dim_date.
CREATE INDEX IF NOT EXISTS idx_fact_date_key ON dw.fact_air_quality_hourly (date_key);

-- 3. Partial index that serves the "unhealthy hours" queries.
CREATE INDEX IF NOT EXISTS idx_fact_unhealthy
    ON dw.fact_air_quality_hourly (station_key, observed_at_utc)
    WHERE aqi_pm25 >= 151;

-- 4. Materialized view dw.mv_daily_station_aqi for the dashboard (see 01_warehouse_ddl.sql).
CREATE INDEX IF NOT EXISTS idx_mv_daily_station_date ON dw.mv_daily_station_aqi (station_id, full_date);
