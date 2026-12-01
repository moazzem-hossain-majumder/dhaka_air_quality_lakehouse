-- Star schema for the warehouse (OLAP side). Safe to run repeatedly.

-- Date dimension, built for 2020 to 2030. Weekend in Bangladesh is Friday and Saturday.
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key     INTEGER PRIMARY KEY,
    full_date    DATE NOT NULL UNIQUE,
    year         SMALLINT NOT NULL,
    quarter      SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    month_name   TEXT NOT NULL,
    day          SMALLINT NOT NULL,
    iso_week     SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL,
    day_name     TEXT NOT NULL,
    is_weekend   BOOLEAN NOT NULL,
    season       TEXT NOT NULL
);

INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::int,
       d::date,
       extract(year FROM d)::smallint,
       extract(quarter FROM d)::smallint,
       extract(month FROM d)::smallint,
       trim(to_char(d, 'Month')),
       extract(day FROM d)::smallint,
       extract(week FROM d)::smallint,
       extract(isodow FROM d)::smallint,
       trim(to_char(d, 'Day')),
       extract(isodow FROM d) IN (5, 6),
       CASE
           WHEN extract(month FROM d) IN (12, 1, 2) THEN 'Winter'
           WHEN extract(month FROM d) IN (3, 4, 5)  THEN 'Pre monsoon'
           WHEN extract(month FROM d) IN (6, 7, 8, 9) THEN 'Monsoon'
           ELSE 'Post monsoon'
       END
FROM generate_series('2020-01-01'::date, '2030-12-31'::date, interval '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

-- Station dimension, SCD Type 2: every change to a tracked attribute creates a new version.
CREATE TABLE IF NOT EXISTS dw.dim_station (
    station_key  SERIAL PRIMARY KEY,
    station_id   BIGINT NOT NULL,
    name         TEXT NOT NULL,
    locality     TEXT,
    provider     TEXT,
    latitude     DOUBLE PRECISION NOT NULL,
    longitude    DOUBLE PRECISION NOT NULL,
    is_monitor   BOOLEAN,
    row_hash     TEXT NOT NULL,
    valid_from   TIMESTAMPTZ NOT NULL,
    valid_to     TIMESTAMPTZ NOT NULL,
    is_current   BOOLEAN NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_station_current ON dw.dim_station (station_id) WHERE is_current;

-- AQI category dimension, SCD Type 1: definitions are overwritten when the standard changes.
-- Breakpoints follow the US EPA PM2.5 AQI table updated in 2024.
CREATE TABLE IF NOT EXISTS dw.dim_aqi_category (
    category_key   SMALLINT PRIMARY KEY,
    category_name  TEXT NOT NULL,
    aqi_min        INTEGER NOT NULL,
    aqi_max        INTEGER NOT NULL,
    pm25_min       DOUBLE PRECISION NOT NULL,
    pm25_max       DOUBLE PRECISION NOT NULL,
    health_message TEXT NOT NULL,
    color_hex      TEXT NOT NULL
);

INSERT INTO dw.dim_aqi_category VALUES
 (1, 'Good',                           0,  50,   0.0,   9.0, 'Air quality is satisfactory.', '#2E7D32'),
 (2, 'Moderate',                      51, 100,   9.1,  35.4, 'Unusually sensitive people should reduce prolonged outdoor effort.', '#F9A825'),
 (3, 'Unhealthy for Sensitive Groups',101, 150,  35.5,  55.4, 'Sensitive groups should limit prolonged outdoor effort.', '#EF6C00'),
 (4, 'Unhealthy',                    151, 200,  55.5, 125.4, 'Everyone may begin to feel health effects.', '#C62828'),
 (5, 'Very Unhealthy',               201, 300, 125.5, 225.4, 'Health alert: everyone may experience serious effects.', '#7B1F1F'),
 (6, 'Hazardous',                    301, 500, 225.5, 325.4, 'Emergency conditions: everyone is likely to be affected.', '#3E1010')
ON CONFLICT (category_key) DO UPDATE SET
    category_name = EXCLUDED.category_name, aqi_min = EXCLUDED.aqi_min, aqi_max = EXCLUDED.aqi_max,
    pm25_min = EXCLUDED.pm25_min, pm25_max = EXCLUDED.pm25_max,
    health_message = EXCLUDED.health_message, color_hex = EXCLUDED.color_hex;

-- Fact table, one row per station per hour, range partitioned by year.
CREATE TABLE IF NOT EXISTS dw.fact_air_quality_hourly (
    station_key        INTEGER NOT NULL REFERENCES dw.dim_station (station_key),
    date_key           INTEGER NOT NULL REFERENCES dw.dim_date (date_key),
    observed_at_utc    TIMESTAMPTZ NOT NULL,
    hour_local         SMALLINT NOT NULL,
    pm25               DOUBLE PRECISION,
    pm10               DOUBLE PRECISION,
    no2                DOUBLE PRECISION,
    so2                DOUBLE PRECISION,
    o3                 DOUBLE PRECISION,
    co                 DOUBLE PRECISION,
    temperature_c      DOUBLE PRECISION,
    humidity_pct       DOUBLE PRECISION,
    wind_speed_ms      DOUBLE PRECISION,
    wind_direction_deg DOUBLE PRECISION,
    precipitation_mm   DOUBLE PRECISION,
    pressure_hpa       DOUBLE PRECISION,
    aqi_pm25           INTEGER,
    category_key       SMALLINT REFERENCES dw.dim_aqi_category (category_key),
    PRIMARY KEY (station_key, observed_at_utc)
) PARTITION BY RANGE (observed_at_utc);

DO $$
DECLARE y int;
BEGIN
    FOR y IN 2020..2030 LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS dw.fact_aq_%s PARTITION OF dw.fact_air_quality_hourly FOR VALUES FROM (%L) TO (%L)',
            y,
            make_timestamptz(y, 1, 1, 0, 0, 0, 'UTC'),
            make_timestamptz(y + 1, 1, 1, 0, 0, 0, 'UTC'));
    END LOOP;
END $$;

-- Country level context from the World Bank.
CREATE TABLE IF NOT EXISTS dw.fact_country_indicator (
    year           SMALLINT NOT NULL,
    indicator_code TEXT NOT NULL,
    indicator_name TEXT NOT NULL,
    value          DOUBLE PRECISION,
    PRIMARY KEY (year, indicator_code)
);

-- Pre aggregated daily view used by the dashboard.
CREATE MATERIALIZED VIEW IF NOT EXISTS dw.mv_daily_station_aqi AS
SELECT s.station_id,
       max(s.name)       AS station_name,
       max(s.locality)   AS locality,
       max(s.latitude)   AS latitude,
       max(s.longitude)  AS longitude,
       d.full_date, d.year, d.month, d.season, d.is_weekend,
       avg(f.pm25)          AS pm25_avg,
       max(f.pm25)          AS pm25_max,
       avg(f.humidity_pct)  AS humidity_avg,
       avg(f.wind_speed_ms) AS wind_avg,
       avg(f.temperature_c) AS temp_avg,
       count(f.pm25)        AS hours_observed,
       count(*) FILTER (WHERE f.aqi_pm25 >= 151) AS hours_unhealthy
FROM dw.fact_air_quality_hourly f
JOIN dw.dim_station s ON s.station_key = f.station_key
JOIN dw.dim_date d ON d.date_key = f.date_key
GROUP BY s.station_id, d.full_date, d.year, d.month, d.season, d.is_weekend;
