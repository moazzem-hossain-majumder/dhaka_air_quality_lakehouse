"""Pure transformation logic, kept free of IO so it can be unit tested with a local Spark session."""
from __future__ import annotations

import math

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# US EPA PM2.5 AQI breakpoints (2024 revision): (conc_low, conc_high, aqi_low, aqi_high, category)
PM25_BREAKPOINTS = [
    (0.0, 9.0, 0, 50, "Good"),
    (9.1, 35.4, 51, 100, "Moderate"),
    (35.5, 55.4, 101, 150, "Unhealthy for Sensitive Groups"),
    (55.5, 125.4, 151, 200, "Unhealthy"),
    (125.5, 225.4, 201, 300, "Very Unhealthy"),
    (225.5, 325.4, 301, 500, "Hazardous"),
]
POLLUTANTS = ["pm25", "pm10", "no2", "so2", "o3", "co"]
MAX_PLAUSIBLE = {"pm25": 1000.0, "pm10": 2000.0}
_EPS = 1e-9


def pm25_to_aqi(value: float | None) -> int | None:
    """Reference implementation in plain Python. The Spark expression below must match it."""
    if value is None or value < 0:
        return None
    c = math.floor(value * 10 + _EPS) / 10
    for lo, hi, a_lo, a_hi, _ in PM25_BREAKPOINTS:
        if c <= hi:
            return int(math.floor((a_hi - a_lo) / (hi - lo) * (c - lo) + a_lo + 0.5))
    return 500


def aqi_column(pm25: Column) -> Column:
    c = F.floor(pm25 * 10 + _EPS) / 10
    expr = F.when(pm25.isNull() | (pm25 < 0), F.lit(None).cast("int"))
    for lo, hi, a_lo, a_hi, _ in PM25_BREAKPOINTS:
        expr = expr.when(c <= hi, F.floor((a_hi - a_lo) / (hi - lo) * (c - lo) + a_lo + 0.5).cast("int"))
    return expr.otherwise(F.lit(500))


def category_column(aqi: Column) -> Column:
    expr = F.when(aqi.isNull(), F.lit(None).cast("string"))
    for _, _, _, a_hi, name in PM25_BREAKPOINTS[:-1]:
        expr = expr.when(aqi <= a_hi, F.lit(name))
    return expr.otherwise(F.lit(PM25_BREAKPOINTS[-1][4]))


def clean_air(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Type, validate and deduplicate raw readings. Returns (good rows, quarantined rows)."""
    df = (
        bronze
        .withColumn("hour_utc", F.date_trunc("hour", F.to_timestamp("period_start_utc")))
        .withColumn("value", F.col("value").cast("double"))
    )
    limit = F.lit(None).cast("double")
    for param, cap in MAX_PLAUSIBLE.items():
        limit = F.when(F.col("parameter") == param, F.lit(cap)).otherwise(limit)
    reason = (
        F.when(F.col("hour_utc").isNull(), "unparseable_timestamp")
        .when(F.col("value").isNull(), "null_value")
        .when(F.col("value") < 0, "negative_value")
        .when(limit.isNotNull() & (F.col("value") > limit), "above_plausible_maximum")
    )
    df = df.withColumn("reject_reason", reason)
    rejects = df.filter(F.col("reject_reason").isNotNull())
    good = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    w = Window.partitionBy("station_id", "parameter", "hour_utc").orderBy(F.col("ingested_at").desc())
    good = good.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    return good, rejects


def pivot_air(good: DataFrame) -> DataFrame:
    return (
        good.groupBy("station_id", "hour_utc")
        .pivot("parameter", POLLUTANTS)
        .agg(F.first("value"))
    )


def clean_weather(bronze: DataFrame) -> DataFrame:
    df = bronze.withColumn("hour_utc", F.date_trunc("hour", F.to_timestamp("observed_at_utc")))
    w = Window.partitionBy("station_id", "hour_utc").orderBy(F.col("ingested_at").desc())
    return (
        df.filter(F.col("hour_utc").isNotNull())
        .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
        .select("station_id", "hour_utc", "temperature_c", "humidity_pct", "wind_speed_ms",
                "wind_direction_deg", "precipitation_mm", "pressure_hpa")
    )


def build_observations(air_wide: DataFrame, weather: DataFrame) -> DataFrame:
    """Silver table: one row per station per hour with air quality, weather and the PM2.5 AQI."""
    df = air_wide.join(weather, ["station_id", "hour_utc"], "left")
    local = F.from_utc_timestamp("hour_utc", "Asia/Dhaka")
    return (
        df.withColumn("local_date", F.to_date(local))
        .withColumn("hour_local", F.hour(local))
        .withColumn("aqi_pm25", aqi_column(F.col("pm25")))
        .withColumn("aqi_category", category_column(F.col("aqi_pm25")))
    )


def clean_worldbank(bronze: DataFrame) -> DataFrame:
    w = Window.partitionBy("indicator_code", "year").orderBy(F.col("ingested_at").desc())
    return (
        bronze.withColumn("year", F.col("year").cast("int"))
        .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
        .select("year", "indicator_code", "indicator_name", F.col("value").cast("double").alias("value"))
    )
