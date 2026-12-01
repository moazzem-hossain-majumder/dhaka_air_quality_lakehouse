"""Bronze to silver: clean, validate, deduplicate, pivot, join weather, compute AQI."""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from .. import transforms as T
from ..config import lake_path
from ..logging_setup import get_logger
from ..spark_session import get_spark

log = get_logger("bronze_to_silver")


def _exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def run(spark: SparkSession) -> None:
    air = spark.read.format("delta").load(lake_path("bronze", "air_quality"))
    stream_path = lake_path("bronze", "air_quality_stream")
    if _exists(spark, stream_path):  # real time readings from Kafka, same schema as batch
        air = air.unionByName(spark.read.format("delta").load(stream_path), allowMissingColumns=True)

    good, rejects = T.clean_air(air)
    weather = T.clean_weather(spark.read.format("delta").load(lake_path("bronze", "weather")))
    silver = T.build_observations(T.pivot_air(good), weather)

    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(lake_path("silver", "observations"))
    rejects.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(lake_path("silver", "quarantine"))

    wb = T.clean_worldbank(spark.read.format("delta").load(lake_path("bronze", "worldbank")))
    wb.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(lake_path("silver", "country_indicators"))
    log.info("silver rows=%d quarantined=%d", silver.count(), rejects.count())


if __name__ == "__main__":
    run(get_spark("bronze_to_silver"))
