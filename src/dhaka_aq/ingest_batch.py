"""Batch ingestion: sources to the bronze layer, incremental per sensor using watermarks."""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pandas as pd
from psycopg2.extras import Json, execute_values

from . import config, sources
from .lake import append_delta
from .logging_setup import get_logger
from .warehouse import db

log = get_logger("ingest")


def _stamp(df: pd.DataFrame, source: str, batch_id: str) -> pd.DataFrame:
    df = df.copy()
    df["source"] = source
    df["batch_id"] = batch_id
    df["ingested_at"] = datetime.now(timezone.utc).isoformat()
    return df


def sync_stations(stations: list[dict]) -> None:
    """Upsert the station registry into the OLTP table. Changes here feed the SCD2 dimension."""
    rows = [
        (s["station_id"], s["name"], s["locality"], s["provider"], s["owner"], s["latitude"],
         s["longitude"], s["is_monitor"], Json(s["sensors"]), s["first_reading_utc"], s["last_reading_utc"])
        for s in stations if s["latitude"] is not None
    ]
    with db.connect() as conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO oltp.stations (station_id, name, locality, provider, owner, latitude, longitude,
                                       is_monitor, sensors, first_reading_utc, last_reading_utc)
            VALUES %s
            ON CONFLICT (station_id) DO UPDATE SET
                name = EXCLUDED.name, locality = EXCLUDED.locality, provider = EXCLUDED.provider,
                owner = EXCLUDED.owner, latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude,
                is_monitor = EXCLUDED.is_monitor, sensors = EXCLUDED.sensors,
                first_reading_utc = EXCLUDED.first_reading_utc,
                last_reading_utc = EXCLUDED.last_reading_utc, updated_at = now()
        """, rows)


def run() -> int:
    batch_id = uuid.uuid4().hex[:12]
    total = 0
    with db.logged_run("ingest_batch") as run_info:
        stations = sources.discover_stations()
        sync_stations(stations)
        now = datetime.now(timezone.utc)
        history_start = datetime.fromisoformat(config.HISTORY_START).replace(tzinfo=timezone.utc)

        for st in stations:
            # air quality, one sensor at a time so progress survives a failure
            for parameter, sensor_id in st["sensors"].items():
                key = f"sensor:{sensor_id}"
                wm = db.get_watermark("openaq", key)
                start = (wm - timedelta(hours=3)) if wm else history_start  # overlap for late data
                rows = sources.fetch_sensor_hours(st["station_id"], sensor_id, parameter, start, now)
                if rows:
                    df = _stamp(pd.DataFrame(rows), "openaq_batch", batch_id)
                    total += append_delta(df, "bronze", "air_quality")
                    newest = pd.to_datetime(df["period_end_utc"].dropna(), utc=True).max()
                    if pd.notna(newest):
                        db.set_watermark("openaq", key, newest.to_pydatetime())
                log.info("station=%s parameter=%s rows=%d", st["station_id"], parameter, len(rows))

            # weather for the station location
            wkey = f"station:{st['station_id']}"
            wm = db.get_watermark("open_meteo", wkey)
            w_start = (wm.date() + timedelta(days=1)) if wm else history_start.date()
            w_end = (now - timedelta(days=config.WEATHER_LAG_DAYS)).date()
            if w_start <= w_end:
                rows = sources.fetch_weather(st["station_id"], st["latitude"], st["longitude"],
                                             w_start.isoformat(), w_end.isoformat())
                if rows:
                    total += append_delta(_stamp(pd.DataFrame(rows), "open_meteo", batch_id), "bronze", "weather")
                    db.set_watermark("open_meteo", wkey, datetime.combine(w_end, datetime.min.time(), timezone.utc))

        wb = sources.fetch_worldbank()
        total += append_delta(_stamp(pd.DataFrame(wb), "world_bank", batch_id), "bronze", "worldbank")
        run_info.rows = total
    log.info("batch %s finished, %d rows landed in bronze", batch_id, total)
    return total


if __name__ == "__main__":
    run()
