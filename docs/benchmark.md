# Benchmark

Generated 01 December 2026 07:18. Fact table rows: 26,509. Best of three runs, milliseconds.

## Analytical queries

* worst_days_per_station: 14.2 ms
* rolling_7_day_average: 22.6 ms
* seasonal_profile: 10.8 ms
* weekend_effect: 8.3 ms
* month_over_month_change: 8.5 ms
* diurnal_pattern: 5.5 ms
* weather_correlation_by_season: 8.7 ms
* longest_unhealthy_streaks: 26.6 ms
* sensors_vs_worldbank: 10.0 ms

## Materialized view

* Daily mean from the fact table: 9.0 ms
* Daily mean from dw.mv_daily_station_aqi: 0.3 ms

## Partition pruning

* One month filter: 1.4 ms, yearly partitions touched in the plan: 1

## Partial index on unhealthy hours

* With index: 2.9 ms
* Without index: 4.6 ms
