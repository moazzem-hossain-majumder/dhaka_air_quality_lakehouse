"""Weekly Delta maintenance: compact small files and remove old versions."""
from __future__ import annotations

from delta.tables import DeltaTable

from ..config import lake_path
from ..logging_setup import get_logger
from ..spark_session import get_spark

log = get_logger("maintenance")
TABLES = [("bronze", "air_quality"), ("bronze", "weather"), ("silver", "observations"),
          ("gold", "fact_air_quality_hourly")]


def run(spark) -> None:
    for layer, table in TABLES:
        path = lake_path(layer, table)
        if DeltaTable.isDeltaTable(spark, path):
            dt = DeltaTable.forPath(spark, path)
            dt.optimize().executeCompaction()
            dt.vacuum(168)  # keep seven days of history for time travel
            log.info("maintained %s.%s", layer, table)


if __name__ == "__main__":
    run(get_spark("maintenance"))
