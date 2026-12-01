"""Spark Structured Streaming: Kafka topic to the bronze Delta table, with checkpointing."""
from __future__ import annotations

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from .. import config
from ..config import lake_path
from ..spark_session import get_spark

SCHEMA = StructType([
    StructField("station_id", LongType()),
    StructField("sensor_id", LongType()),
    StructField("parameter", StringType()),
    StructField("units", StringType()),
    StructField("value", DoubleType()),
    StructField("period_start_utc", StringType()),
    StructField("period_end_utc", StringType()),
    StructField("coverage_pct", DoubleType()),
    StructField("batch_id", StringType()),
])


def main() -> None:
    spark = get_spark("aq_stream_consumer", kafka=True)
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")).select("m.*")
        .filter(F.col("value").isNotNull() & F.col("period_start_utc").isNotNull())
        .withColumn("source", F.lit("openaq_stream"))
        .withColumn("ingested_at", F.current_timestamp().cast("string"))
    )
    query = (
        parsed.writeStream.format("delta").outputMode("append")
        .option("checkpointLocation", lake_path("_checkpoints", "air_quality_stream"))
        .trigger(processingTime="1 minute")
        .start(lake_path("bronze", "air_quality_stream"))
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
