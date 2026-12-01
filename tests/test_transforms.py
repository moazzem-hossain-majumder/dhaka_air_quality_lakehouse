from datetime import datetime

from dhaka_aq import transforms as T
from dhaka_aq.transforms import pm25_to_aqi


def _air(spark, rows):
    cols = ["station_id", "parameter", "value", "period_start_utc", "ingested_at"]
    return spark.createDataFrame(rows, cols)


def test_clean_air_quarantines_dedupes_and_pivots(spark):
    bronze = _air(spark, [
        (1, "pm25", 50.0, "2026-01-01T00:00:00Z", "2026-01-02T00:00:00"),
        (1, "pm25", 55.0, "2026-01-01T00:00:00Z", "2026-01-03T00:00:00"),  # later duplicate wins
        (1, "pm10", 90.0, "2026-01-01T00:00:00Z", "2026-01-02T00:00:00"),
        (1, "pm25", -4.0, "2026-01-01T01:00:00Z", "2026-01-02T00:00:00"),  # negative, quarantined
        (1, "pm25", 5000.0, "2026-01-01T02:00:00Z", "2026-01-02T00:00:00"),  # implausible, quarantined
    ])
    good, rejects = T.clean_air(bronze)
    assert good.count() == 2
    assert {r.reject_reason for r in rejects.collect()} == {"negative_value", "above_plausible_maximum"}
    wide = T.pivot_air(good).collect()
    assert len(wide) == 1 and wide[0]["pm25"] == 55.0 and wide[0]["pm10"] == 90.0 and wide[0]["no2"] is None


def test_spark_aqi_matches_python_reference(spark):
    values = [0.0, 8.9, 9.0, 9.1, 12.0, 35.4, 35.5, 55.4, 55.5, 125.4, 125.5, 225.4, 225.5, 300.0, 700.0]
    df = spark.createDataFrame([(float(v),) for v in values], ["pm25"])
    got = {r.pm25: r.aqi for r in df.withColumn("aqi", T.aqi_column(df.pm25)).collect()}
    for v in values:
        assert got[v] == pm25_to_aqi(v), v


def test_observations_local_time_and_category(spark):
    air = spark.createDataFrame([(1, datetime(2026, 1, 1, 20, 0), 60.0)], ["station_id", "hour_utc", "pm25"])
    weather = spark.createDataFrame([(1, datetime(2026, 1, 1, 20, 0), 20.0)], ["station_id", "hour_utc", "temperature_c"])
    row = T.build_observations(air, weather).collect()[0]
    assert row["hour_local"] == 2 and str(row["local_date"]) == "2026-01-02"  # UTC+6
    assert row["aqi_pm25"] == 154 and row["aqi_category"] == "Unhealthy"
