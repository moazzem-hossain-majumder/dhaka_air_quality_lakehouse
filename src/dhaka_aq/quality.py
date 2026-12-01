"""Data quality checks for the silver layer and the warehouse.

Critical failures stop the pipeline. Warnings are recorded and alerted but do not stop it.
Every result is stored in ops.dq_results so quality can be tracked over time.
"""
from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from . import alerts, config
from .config import lake_path
from .logging_setup import get_logger
from .warehouse import db

log = get_logger("quality")


class DataQualityError(RuntimeError):
    pass


@dataclass
class Check:
    layer: str
    name: str
    severity: str  # critical or warning
    passed: bool
    observed: float | None
    threshold: str


def _persist(checks: list[Check]) -> None:
    with db.connect() as conn, conn.cursor() as cur:
        for c in checks:
            cur.execute(
                """INSERT INTO ops.dq_results (layer, check_name, severity, passed, observed_value, threshold)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                (c.layer, c.name, c.severity, c.passed, c.observed, c.threshold),
            )


def _report(checks: list[Check]) -> None:
    _persist(checks)
    failed = [c for c in checks if not c.passed]
    for c in failed:
        log.warning("check failed layer=%s name=%s observed=%s threshold=%s", c.layer, c.name, c.observed, c.threshold)
    if failed:
        alerts.send("; ".join(f"{c.layer}.{c.name}={c.observed}" for c in failed),
                    "error" if any(c.severity == "critical" for c in failed) else "warning")
    if any(c.severity == "critical" for c in failed):
        raise DataQualityError("critical data quality checks failed")
    log.info("%d checks run, %d failed (none critical)", len(checks), len(failed))


def silver_checks() -> list[Check]:
    from pyspark.sql import functions as F

    from .spark_session import get_spark

    spark = get_spark("dq_silver")
    obs = spark.read.format("delta").load(lake_path("silver", "observations"))
    quarantine = spark.read.format("delta").load(lake_path("silver", "quarantine"))
    total = obs.count()
    rejected = quarantine.count()
    null_keys = obs.filter(F.col("station_id").isNull() | F.col("hour_utc").isNull()).count()
    dupes = total - obs.select("station_id", "hour_utc").distinct().count()
    bad_pm25 = obs.filter((F.col("pm25") < 0) | (F.col("pm25") > 1000)).count()
    newest = obs.agg(F.max("hour_utc")).first()[0]
    age_h = (datetime.now(timezone.utc) - newest.replace(tzinfo=timezone.utc)) / timedelta(hours=1) if newest else 1e9
    reject_rate = rejected / max(total + rejected, 1)
    return [
        Check("silver", "row_count_positive", "critical", total > 0, total, "> 0"),
        Check("silver", "null_keys", "critical", null_keys == 0, null_keys, "= 0"),
        Check("silver", "duplicate_keys", "critical", dupes == 0, dupes, "= 0"),
        Check("silver", "pm25_in_range", "critical", bad_pm25 == 0, bad_pm25, "= 0"),
        Check("silver", "quarantine_rate", "warning", reject_rate < 0.05, round(reject_rate, 4), "< 0.05"),
        Check("silver", "freshness_hours", "warning", age_h <= config.FRESHNESS_HOURS, round(age_h, 1),
              f"<= {config.FRESHNESS_HOURS}"),
    ]


def warehouse_checks() -> list[Check]:
    q = lambda sql: db.fetch_df(sql).iloc[0, 0]  # noqa: E731
    total = int(q("SELECT count(*) FROM dw.fact_air_quality_hourly"))
    bad = int(q("SELECT count(*) FROM dw.fact_air_quality_hourly WHERE pm25 < 0 OR pm25 > 1000"))
    uncategorised = int(q("SELECT count(*) FROM dw.fact_air_quality_hourly WHERE aqi_pm25 IS NOT NULL AND category_key IS NULL"))
    multi_current = int(q("SELECT count(*) FROM (SELECT station_id FROM dw.dim_station WHERE is_current GROUP BY 1 HAVING count(*) > 1) x"))
    newest = q("SELECT max(observed_at_utc) FROM dw.fact_air_quality_hourly")
    age_h = (datetime.now(timezone.utc) - newest) / timedelta(hours=1) if newest is not None else 1e9
    return [
        Check("warehouse", "fact_row_count_positive", "critical", total > 0, total, "> 0"),
        Check("warehouse", "pm25_in_range", "critical", bad == 0, bad, "= 0"),
        Check("warehouse", "every_aqi_has_category", "critical", uncategorised == 0, uncategorised, "= 0"),
        Check("warehouse", "one_current_row_per_station", "critical", multi_current == 0, multi_current, "= 0"),
        Check("warehouse", "freshness_hours", "warning", age_h <= config.FRESHNESS_HOURS, round(age_h, 1),
              f"<= {config.FRESHNESS_HOURS}"),
    ]


if __name__ == "__main__":
    layer = sys.argv[1] if len(sys.argv) > 1 else "silver"
    with db.logged_run(f"dq_{layer}"):
        _report(silver_checks() if layer == "silver" else warehouse_checks())
