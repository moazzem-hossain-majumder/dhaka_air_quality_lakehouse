"""Load the gold layer into the Postgres star schema (ELT: land in staging, transform in SQL)."""
from __future__ import annotations

import pandas as pd

from ..config import LOAD_LOOKBACK_DAYS
from ..lake import read_delta
from ..logging_setup import get_logger
from . import db

log = get_logger("warehouse_load")

FACT_COLUMNS = [
    "station_id", "observed_at_utc", "local_date", "hour_local", "pm25", "pm10", "no2", "so2", "o3", "co",
    "temperature_c", "humidity_pct", "wind_speed_ms", "wind_direction_deg", "precipitation_mm",
    "pressure_hpa", "aqi_pm25",
]


def run() -> int:
    with db.logged_run("load_warehouse") as run_info:
        db.run_sql_file("02_scd2_dim_station.sql")

        fact = read_delta("gold", "fact_air_quality_hourly")[FACT_COLUMNS].copy()
        fact["observed_at_utc"] = pd.to_datetime(fact["observed_at_utc"], utc=True)
        latest = db.fetch_df("SELECT max(observed_at_utc) AS m FROM dw.fact_air_quality_hourly")["m"].iloc[0]
        if pd.notna(latest):  # incremental: reload a trailing window to pick up late data
            fact = fact[fact["observed_at_utc"] >= latest - pd.Timedelta(days=LOAD_LOOKBACK_DAYS)]
        for col in ("station_id", "hour_local", "aqi_pm25"):
            fact[col] = fact[col].astype("Int64")

        with db.connect() as conn, conn.cursor() as cur:
            cur.execute("TRUNCATE staging.fact_air_quality_hourly")
        staged = db.copy_df(fact, "staging.fact_air_quality_hourly")
        db.run_sql_file("03_load_fact.sql")

        indicators = read_delta("gold", "country_indicators")[["year", "indicator_code", "indicator_name", "value"]]
        with db.connect() as conn, conn.cursor() as cur:
            cur.execute("TRUNCATE dw.fact_country_indicator")
        db.copy_df(indicators, "dw.fact_country_indicator")

        with db.connect() as conn, conn.cursor() as cur:
            cur.execute("REFRESH MATERIALIZED VIEW dw.mv_daily_station_aqi")
        run_info.rows = staged
    log.info("staged and merged %d fact rows", staged)
    return staged


if __name__ == "__main__":
    run()
