-- SCD Type 2 load for dw.dim_station from the OLTP registry.

-- Step 1: close the current version of any station whose tracked attributes changed.
UPDATE dw.dim_station d
SET valid_to = now(), is_current = FALSE
FROM oltp.stations s
WHERE d.station_id = s.station_id
  AND d.is_current
  AND d.row_hash <> md5(concat_ws('|', s.name, s.locality, s.provider, s.latitude, s.longitude, s.is_monitor));

-- Step 2: insert a version for new stations and for stations that were just closed.
-- The first ever version starts at 1970 so it covers all history already in the lake.
INSERT INTO dw.dim_station
    (station_id, name, locality, provider, latitude, longitude, is_monitor, row_hash, valid_from, valid_to, is_current)
SELECT s.station_id, s.name, s.locality, s.provider, s.latitude, s.longitude, s.is_monitor,
       md5(concat_ws('|', s.name, s.locality, s.provider, s.latitude, s.longitude, s.is_monitor)),
       CASE WHEN EXISTS (SELECT 1 FROM dw.dim_station x WHERE x.station_id = s.station_id)
            THEN now() ELSE TIMESTAMPTZ '1970-01-01 00:00:00+00' END,
       TIMESTAMPTZ '9999-12-31 00:00:00+00',
       TRUE
FROM oltp.stations s
WHERE NOT EXISTS (
    SELECT 1 FROM dw.dim_station d WHERE d.station_id = s.station_id AND d.is_current
);
