"""Optional cloud step: publish the gold tables to Google Cloud Storage and BigQuery.

Needs: pip install from requirements_cloud.txt, a bucket, a BigQuery dataset, and a service account
with Storage Object Admin and BigQuery Data Editor roles. Set GCP_ENABLED=true to run it from Airflow.
"""
from __future__ import annotations

import os
import tempfile

from dhaka_aq.lake import read_delta
from dhaka_aq.logging_setup import get_logger

log = get_logger("gcp_sync")
TABLES = ["fact_air_quality_hourly", "agg_daily_station", "country_indicators"]


def main() -> None:
    from google.cloud import bigquery, storage

    bucket_name = os.environ["GCS_BUCKET"]
    project = os.environ["GCP_PROJECT"]
    dataset = os.getenv("BQ_DATASET", "dhaka_air_quality")
    gcs, bq = storage.Client(project=project), bigquery.Client(project=project)
    bq.create_dataset(bigquery.Dataset(f"{project}.{dataset}"), exists_ok=True)

    for table in TABLES:
        df = read_delta("gold", table)
        with tempfile.TemporaryDirectory() as tmp:
            local = os.path.join(tmp, f"{table}.parquet")
            df.to_parquet(local, index=False)
            blob = gcs.bucket(bucket_name).blob(f"gold/{table}/{table}.parquet")
            blob.upload_from_filename(local)
        job = bq.load_table_from_uri(
            f"gs://{bucket_name}/gold/{table}/{table}.parquet",
            f"{project}.{dataset}.{table}",
            job_config=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                                              write_disposition="WRITE_TRUNCATE"),
        )
        job.result()
        log.info("loaded %s rows into %s.%s.%s", job.output_rows, project, dataset, table)


if __name__ == "__main__":
    main()
