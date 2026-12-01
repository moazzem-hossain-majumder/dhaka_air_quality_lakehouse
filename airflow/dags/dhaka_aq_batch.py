"""Daily batch pipeline: ingest, bronze to silver, quality, silver to gold, warehouse, quality, cloud."""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from dhaka_aq import alerts, ingest_batch
from dhaka_aq.warehouse import load


def _notify_failure(context) -> None:
    ti = context["task_instance"]
    alerts.send(f"task {ti.task_id} failed in DAG {ti.dag_id} for run {context['ds']}")


default_args = {
    "owner": "data_engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=45),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": _notify_failure,
}

with DAG(
    dag_id="dhaka_aq_batch",
    description="Dhaka air quality lakehouse, daily batch",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Dhaka"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "air_quality"],
) as dag:
    ingest = PythonOperator(task_id="ingest_bronze", python_callable=ingest_batch.run)
    to_silver = BashOperator(task_id="bronze_to_silver", bash_command="python -m dhaka_aq.spark_jobs.bronze_to_silver")
    dq_silver = BashOperator(task_id="quality_silver", bash_command="python -m dhaka_aq.quality silver")
    to_gold = BashOperator(task_id="silver_to_gold", bash_command="python -m dhaka_aq.spark_jobs.silver_to_gold")
    to_warehouse = PythonOperator(task_id="load_warehouse", python_callable=load.run)
    dq_warehouse = BashOperator(task_id="quality_warehouse", bash_command="python -m dhaka_aq.quality warehouse")
    cloud_enabled = ShortCircuitOperator(
        task_id="cloud_enabled", python_callable=lambda: os.getenv("GCP_ENABLED", "false").lower() == "true")
    to_cloud = BashOperator(task_id="sync_to_gcp", bash_command="python /opt/airflow/cloud/gcp_sync.py")

    ingest >> to_silver >> dq_silver >> to_gold >> to_warehouse >> dq_warehouse >> cloud_enabled >> to_cloud
