"""Silver to gold: business ready tables that feed the warehouse and dashboard."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import lake_path
from ..logging_setup import get_logger
from ..spark_session import get_spark

log = get_logger("silver_to_gold")

FACT_COLUMNS = [
    "station_id", "observed_at_utc", "local_date", "hour_local", "pm25", "pm10", "no2", "so2", "o3", "co",
    "temperature_c", "humidity_pct", "wind_speed_ms", "wind_direction_deg", "precipitation_mm",
    "pressure_hpa", "aqi_pm25",
]


def run(spark: SparkSession) -> None:
    obs = spark.read.format("delta").load(lake_path("silver", "observations"))

    fact = obs.withColumnRenamed("hour_utc", "observed_at_utc").select(*FACT_COLUMNS)
    fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("local_date").save(lake_path("gold", "fact_air_quality_hourly"))

    daily = (
        obs.groupBy("station_id", "local_date").agg(
            F.round(F.avg("pm25"), 2).alias("pm25_avg"),
            F.round(F.max("pm25"), 2).alias("pm25_max"),
            F.count("pm25").alias("hours_observed"),
            F.sum(F.when(F.col("aqi_pm25") >= 151, 1).otherwise(0)).alias("hours_unhealthy"),
        )
    )
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(lake_path("gold", "agg_daily_station"))

    spark.read.format("delta").load(lake_path("silver", "country_indicators")) \
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(lake_path("gold", "country_indicators"))
    log.info("gold fact rows=%d daily rows=%d", fact.count(), daily.count())


if __name__ == "__main__":
    run(get_spark("silver_to_gold"))
