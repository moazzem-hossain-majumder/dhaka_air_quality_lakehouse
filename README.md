# Dhaka Air Quality Lakehouse

A data engineering project that builds a full pipeline on real air quality data for Dhaka. Hourly PM2.5 readings from ground stations are combined with historical weather and national indicators, processed through a bronze, silver and gold lakehouse, modelled into a star schema, and served through a dashboard.

I built it to cover the whole data engineering path in one place: programming, SQL, modelling, ELT, warehousing, cloud, Spark, streaming, orchestration, CI/CD and data quality. Dhaka regularly ranks among the most polluted cities in the world, so the numbers are worth looking at, and the data is real.

![Architecture](docs/architecture.png)

## Data sources

All three sources are real and public. Nothing in the pipeline is generated.

* **OpenAQ v3**: hourly readings from air quality monitoring stations in and around Dhaka (PM2.5, PM10, NO2, O3). A free API key is needed from https://explore.openaq.org.
* **Open Meteo archive**: hourly temperature, humidity, wind, rain and pressure at each station location, from the ERA5 reanalysis. No key needed.
* **World Bank API**: yearly Bangladesh indicators, including the national PM2.5 exposure estimate, population, urbanisation and GDP per capita.

Stations are discovered through the OpenAQ API instead of being hard coded, so the station list follows whatever OpenAQ currently publishes for the Dhaka area.

## How the roadmap topics are covered

1. **Programming basics**: Python package in `src/dhaka_aq`, Git workflow with CI, everything runs on Linux containers, a Makefile wraps the common commands.
2. **SQL**: `sql/04_analytics.sql` has nine analytical queries using CTEs, window functions (RANK, LAG, rolling frames), conditional aggregation, correlation, and a gaps and islands query for unhealthy streaks. `sql/05_optimization.sql` and `scripts/benchmark.py` cover optimization.
3. **Data fundamentals**: the station registry lives in Postgres as an OLTP table (`oltp.stations`), while analytics run on a separate OLAP star schema (`dw`). Models are explained below.
4. **ETL and ELT**: Python extracts and lands raw data (E and L), then the transformations run inside the engines. Spark transforms between lake layers, and SQL transforms from staging into the warehouse (`sql/03_load_fact.sql`).
5. **Data warehousing**: star schema with a fact table, date, station and AQI category dimensions. Station is SCD Type 2 (`sql/02_scd2_dim_station.sql`), AQI category is SCD Type 1. The fact table is partitioned by year.
6. **Cloud platform**: optional GCP step (`cloud/gcp_sync.py`) publishes the gold tables to Cloud Storage and BigQuery. It is switched on with one environment variable.
7. **Big data**: PySpark does the heavy transformations. An optional Hadoop profile starts HDFS and `archive_to_hdfs.py` writes a Parquet archive to it.
8. **Data processing**: batch processing for history, and streaming for new readings through Kafka and Spark Structured Streaming.
9. **Modern data stack**: Kafka, Airflow and Spark with Delta. A Databricks notebook in `databricks/` runs the same Spark jobs unchanged because they only depend on a SparkSession and a lake path.
10. **Data lake and lakehouse**: Delta Lake tables in three layers. Bronze keeps raw data, silver is cleaned and deduplicated, gold holds business ready tables.
11. **Data pipelines**: Airflow DAG `dhaka_aq_batch` builds, schedules, monitors and retries the whole flow. Retries use exponential backoff and every task writes to a run log table.
12. **CI/CD and DevOps**: GitHub Actions runs lint, unit tests, a real Postgres run of the SQL scripts, and Docker builds on every push. Tagged releases publish images to GitHub Container Registry.
13. **Data quality and monitoring**: checks on both silver and the warehouse, bad rows go to a quarantine table, results are stored over time, failures send Telegram alerts, and logs are structured.

## Repository layout

```
airflow/dags/            Airflow DAGs (daily batch, weekly maintenance)
src/dhaka_aq/            sources, ingestion, Spark jobs, streaming, quality, warehouse loader
sql/                     schema, SCD2, fact load, analytics, optimization
dashboard/               Streamlit app and its Dockerfile
cloud/                   optional GCP sync
databricks/              notebook that runs the Spark jobs on Databricks
scripts/                 benchmark and diagram generators
tests/                   unit tests for parsers, transforms, AQI logic and SQL syntax
.github/workflows/       CI and release pipelines
compose file             the whole stack
```

## Run it

You need Docker with Compose and a free OpenAQ API key.

1. Copy the environment file with `make setup`, then put your key in `.env` as `OPENAQ_API_KEY`.
2. Start the stack with `make up`. This starts Postgres, Kafka, Airflow and the dashboard.
3. Open Airflow at http://localhost:8080. The admin password is printed in the Airflow container logs (`make logs`) when it starts.
4. Unpause and trigger the DAG `dhaka_aq_batch`. The first run backfills history from the month set in `HISTORY_START`. OpenAQ rate limits requests, so a long backfill can take a while. Progress is saved per sensor, so an interrupted run resumes where it stopped.
5. Open the dashboard at http://localhost:8501.
6. For live readings, start the streaming services with `make streaming_up`. The producer polls OpenAQ and publishes to Kafka, and Spark Structured Streaming writes into the bronze layer.
7. Run `make benchmark` once data is loaded to generate `docs/benchmark.md` with query timings on your own data.

For development, `make install` then `make test` and `make lint`.

## Data model

![Star schema](docs/star_schema.png)

* `fact_air_quality_hourly`: one row per station per hour, partitioned by year. Each row points to the station version that was valid at that time.
* `dim_station`: Type 2 history, so if a station is renamed or moved, old readings keep the old description and new readings use the new one.
* `dim_date`: includes Bangladesh seasons (winter, pre monsoon, monsoon, post monsoon) and treats Friday and Saturday as the weekend.
* `dim_aqi_category`: AQI bands based on the 2024 US EPA PM2.5 breakpoints.
* `fact_country_indicator`: World Bank context used to compare station readings with the national estimate.

## Decisions and tradeoffs

* **Delta Lake for the lakehouse.** ACID writes, schema enforcement and time travel on plain files. Ingestion writes Delta with a lightweight Python library, and Spark reads the same tables, so ingestion does not need a Spark cluster.
* **ELT into Postgres.** Postgres keeps the project runnable on a laptop and fully reproducible. The same gold tables can also go to BigQuery, so the design is not tied to one engine.
* **Watermarks with overlap.** Each sensor has a stored watermark and every run re reads the last three hours, because stations report late. Silver removes the resulting duplicates.
* **Quarantine instead of silently dropping.** Negative or implausible readings go to `silver/quarantine` with a reason, so cleaning decisions stay auditable.
* **Incremental warehouse load with a lookback window.** After the first load only the trailing days are re merged, which keeps daily runs fast and still corrects late data.
* **Silver is rebuilt in full each run.** At this data size it is simple and safe. For much larger volumes this would become a Delta MERGE on changed partitions.
* **Own quality checks instead of a framework.** The checks are small and stored in the database, which keeps the stack light. A framework such as Great Expectations could replace them without changing the DAG shape.

## Data quality and monitoring

* Silver checks: row count, null keys, duplicate keys, PM2.5 range (critical), quarantine rate and freshness (warning).
* Warehouse checks: row count, PM2.5 range, every AQI value has a category, one current row per station (critical), freshness (warning).
* Critical failures stop the DAG. Every result is stored in `ops.dq_results`, every task run in `ops.pipeline_run_log`, and the dashboard shows the latest runs.
* Set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` to receive alerts. Without them, alerts go to the logs.

## Results

All metrics below come from a real pipeline run covering 60 days of history starting 01 October 2026 across 49 discovered OpenAQ stations around Dhaka.

### Row counts and run times

* **Bronze layer**: `air_quality` 26,533 rows, `weather` 65,856 rows, `worldbank` 232 rows, `air_quality_stream` 64 rows from Kafka streaming
* **Silver layer**: `observations` 26,509 rows, `country_indicators` 232 rows, `quarantine` 0 rows
* **Gold and Postgres warehouse**: `fact_air_quality_hourly` 26,509 rows, `agg_daily_station` 1,217 rows, `dim_station` 49 rows, `dim_date` 4,018 rows
* **Initial backfill run times**: `ingest_batch` 329.2 s (92,597 rows), `dq_silver` 12.3 s, `load_warehouse` 1.1 s, `dq_warehouse` 0.1 s
* **Incremental run times**: `ingest_batch` 89.6 s (337 rows), `dq_silver` 14.3 s, `load_warehouse` 0.7 s, `dq_warehouse` 0.1 s
* **Query benchmarks** ([docs/benchmark.md](docs/benchmark.md)): daily mean from `dw.mv_daily_station_aqi` took 0.3 ms compared to 9.0 ms from the raw fact table; one month partition pruning took 1.4 ms touching 1 partition; unhealthy hours partial index took 2.9 ms compared to 4.6 ms without the index

### Findings from analytics queries

* **Peak hour**: midnight (`00:00` local time) recorded the highest average PM2.5 at 129.5 µg/m³, while `15:00` local time was the lowest at 66.9 µg/m³.
* **Weekend effect**: workdays averaged 110.7 µg/m³ PM2.5 compared to 92.3 µg/m³ on Friday and Saturday.
* **Seasonal profile**: post monsoon averaged 105.7 µg/m³ PM2.5 with 78.8% unhealthy hours, and early winter averaged 85.2 µg/m³ with 79.4% unhealthy hours.

### Screenshots

![Dashboard](docs/screenshots/dashboard.png)

![Airflow DAG](docs/screenshots/airflow_graph.png)

![Pipeline health](docs/screenshots/pipeline_health.png)

## Known limitations

* Ground station coverage in Dhaka is small and has gaps, so stations often have missing hours. The pipeline keeps gaps as gaps and does not interpolate.
* The ERA5 weather archive trails real time by about six days, so the newest hours have no weather columns until the next run fills them.
* The streaming path adds near real time readings to bronze, but the warehouse is still refreshed by the daily batch.
* Airflow runs in standalone mode with SQLite for easy setup. A production setup would use the Celery or Kubernetes executor with a Postgres metadata database.

## Author

Moazzem, Computer Science and Engineering student, Dhaka.
