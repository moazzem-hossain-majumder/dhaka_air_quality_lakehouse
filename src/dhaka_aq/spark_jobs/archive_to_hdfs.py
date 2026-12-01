"""Optional: archive the gold fact table to HDFS as Parquet (Hadoop compose profile)."""
from __future__ import annotations

import os

from ..config import lake_path
from ..logging_setup import get_logger
from ..spark_session import get_spark

log = get_logger("archive_to_hdfs")


def run(spark) -> None:
    target = os.getenv("HDFS_URI", "hdfs://namenode:9000/archive/fact_air_quality_hourly")
    spark.read.format("delta").load(lake_path("gold", "fact_air_quality_hourly")) \
        .write.mode("overwrite").partitionBy("local_date").parquet(target)
    log.info("archived gold fact to %s", target)


if __name__ == "__main__":
    run(get_spark("archive_to_hdfs"))
