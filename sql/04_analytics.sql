-- Analytical queries on the star schema. Each block starts with a name marker
-- so scripts/benchmark.py and the dashboard can run them individually.

-- name: worst_days_per_station
WITH daily AS (
    SELECT s.name AS station, d.full_date, avg(f.pm25) AS pm25_avg
    FROM dw.fact_air_quality_hourly f
    JOIN dw.dim_station s ON s.station_key = f.station_key
    JOIN dw.dim_date d ON d.date_key = f.date_key
    WHERE f.pm25 IS NOT NULL
    GROUP BY s.name, d.full_date
    HAVING count(*) >= 18
), ranked AS (
    SELECT *, RANK() OVER (PARTITION BY station ORDER BY pm25_avg DESC) AS rnk
    FROM daily
)
SELECT station, full_date, round(pm25_avg::numeric, 1) AS pm25_avg
FROM ranked
WHERE rnk <= 5
ORDER BY station, rnk;

-- name: rolling_7_day_average
WITH daily AS (
    SELECT s.name AS station, d.full_date, avg(f.pm25) AS pm25_avg
    FROM dw.fact_air_quality_hourly f
    JOIN dw.dim_station s ON s.station_key = f.station_key
    JOIN dw.dim_date d ON d.date_key = f.date_key
    WHERE f.pm25 IS NOT NULL
    GROUP BY s.name, d.full_date
)
SELECT station, full_date, round(pm25_avg::numeric, 1) AS pm25_avg,
       round(avg(pm25_avg) OVER (
           PARTITION BY station ORDER BY full_date
           ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)::numeric, 1) AS pm25_7_day
FROM daily
ORDER BY station, full_date;

-- name: seasonal_profile
SELECT d.season,
       round(avg(f.pm25)::numeric, 1) AS pm25_avg,
       round(100.0 * count(*) FILTER (WHERE f.aqi_pm25 >= 151) / NULLIF(count(f.aqi_pm25), 0), 1) AS pct_hours_unhealthy
FROM dw.fact_air_quality_hourly f
JOIN dw.dim_date d ON d.date_key = f.date_key
WHERE f.pm25 IS NOT NULL
GROUP BY d.season
ORDER BY pm25_avg DESC;

-- name: weekend_effect
SELECT CASE WHEN d.is_weekend THEN 'Friday and Saturday' ELSE 'Other days' END AS day_type,
       round(avg(f.pm25)::numeric, 1) AS pm25_avg
FROM dw.fact_air_quality_hourly f
JOIN dw.dim_date d ON d.date_key = f.date_key
WHERE f.pm25 IS NOT NULL
GROUP BY d.is_weekend;

-- name: month_over_month_change
WITH monthly AS (
    SELECT d.year, d.month, avg(f.pm25) AS pm25_avg
    FROM dw.fact_air_quality_hourly f
    JOIN dw.dim_date d ON d.date_key = f.date_key
    WHERE f.pm25 IS NOT NULL
    GROUP BY d.year, d.month
)
SELECT year, month,
       round(pm25_avg::numeric, 1) AS pm25_avg,
       round((100 * (pm25_avg - LAG(pm25_avg) OVER w) / NULLIF(LAG(pm25_avg) OVER w, 0))::numeric, 1) AS change_pct
FROM monthly
WINDOW w AS (ORDER BY year, month)
ORDER BY year, month;

-- name: diurnal_pattern
SELECT f.hour_local, round(avg(f.pm25)::numeric, 1) AS pm25_avg
FROM dw.fact_air_quality_hourly f
WHERE f.pm25 IS NOT NULL
GROUP BY f.hour_local
ORDER BY f.hour_local;

-- name: weather_correlation_by_season
SELECT d.season,
       round(corr(f.pm25, f.humidity_pct)::numeric, 2)  AS corr_humidity,
       round(corr(f.pm25, f.wind_speed_ms)::numeric, 2) AS corr_wind,
       round(corr(f.pm25, f.temperature_c)::numeric, 2) AS corr_temperature,
       count(*) AS hours
FROM dw.fact_air_quality_hourly f
JOIN dw.dim_date d ON d.date_key = f.date_key
WHERE f.pm25 IS NOT NULL AND f.humidity_pct IS NOT NULL
GROUP BY d.season;

-- name: longest_unhealthy_streaks
-- Gaps and islands: consecutive hours with AQI of 151 or more.
-- Missing hours are not filled, so a streak can span a data gap. Treat results as an upper bound.
WITH flagged AS (
    SELECT station_key, observed_at_utc, (aqi_pm25 >= 151) AS bad
    FROM dw.fact_air_quality_hourly
    WHERE aqi_pm25 IS NOT NULL
), grp AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY station_key ORDER BY observed_at_utc)
         - ROW_NUMBER() OVER (PARTITION BY station_key, bad ORDER BY observed_at_utc) AS g
    FROM flagged
), streaks AS (
    SELECT station_key, min(observed_at_utc) AS started, max(observed_at_utc) AS ended, count(*) AS hours
    FROM grp
    WHERE bad
    GROUP BY station_key, g
)
SELECT s.name, st.started, st.ended, st.hours
FROM streaks st
JOIN dw.dim_station s ON s.station_key = st.station_key
ORDER BY st.hours DESC
LIMIT 10;

-- name: sensors_vs_worldbank
SELECT d.year,
       round(avg(f.pm25)::numeric, 1) AS sensor_mean_pm25,
       max(ci.value) AS worldbank_pm25_exposure
FROM dw.fact_air_quality_hourly f
JOIN dw.dim_date d ON d.date_key = f.date_key
LEFT JOIN dw.fact_country_indicator ci
       ON ci.year = d.year AND ci.indicator_code = 'EN.ATM.PM25.MC.M3'
WHERE f.pm25 IS NOT NULL
GROUP BY d.year
ORDER BY d.year;
