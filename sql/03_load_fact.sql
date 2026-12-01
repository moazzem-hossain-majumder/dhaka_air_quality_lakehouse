-- ELT step: transform staged rows and upsert into the fact table.
-- Each row is attached to the station version that was valid at the observation time.
INSERT INTO dw.fact_air_quality_hourly
    (station_key, date_key, observed_at_utc, hour_local, pm25, pm10, no2, so2, o3, co,
     temperature_c, humidity_pct, wind_speed_ms, wind_direction_deg, precipitation_mm,
     pressure_hpa, aqi_pm25, category_key)
SELECT ds.station_key,
       to_char(s.local_date, 'YYYYMMDD')::int,
       s.observed_at_utc, s.hour_local, s.pm25, s.pm10, s.no2, s.so2, s.o3, s.co,
       s.temperature_c, s.humidity_pct, s.wind_speed_ms, s.wind_direction_deg, s.precipitation_mm,
       s.pressure_hpa, s.aqi_pm25, c.category_key
FROM staging.fact_air_quality_hourly s
JOIN dw.dim_station ds
  ON ds.station_id = s.station_id
 AND s.observed_at_utc >= ds.valid_from
 AND s.observed_at_utc <  ds.valid_to
LEFT JOIN dw.dim_aqi_category c
  ON s.aqi_pm25 BETWEEN c.aqi_min AND c.aqi_max
ON CONFLICT (station_key, observed_at_utc) DO UPDATE SET
    date_key = EXCLUDED.date_key, hour_local = EXCLUDED.hour_local,
    pm25 = EXCLUDED.pm25, pm10 = EXCLUDED.pm10, no2 = EXCLUDED.no2, so2 = EXCLUDED.so2,
    o3 = EXCLUDED.o3, co = EXCLUDED.co, temperature_c = EXCLUDED.temperature_c,
    humidity_pct = EXCLUDED.humidity_pct, wind_speed_ms = EXCLUDED.wind_speed_ms,
    wind_direction_deg = EXCLUDED.wind_direction_deg, precipitation_mm = EXCLUDED.precipitation_mm,
    pressure_hpa = EXCLUDED.pressure_hpa, aqi_pm25 = EXCLUDED.aqi_pm25,
    category_key = EXCLUDED.category_key;
