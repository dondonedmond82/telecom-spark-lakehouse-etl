"""Apache Airflow DAG: run the pipeline every day with spark-submit.

Copy this file to your Airflow `dags/` folder and set PROJECT_DIR. The Spark
cluster (or local Spark) must be reachable from the Airflow worker, and the
LAKEHOUSE_* environment variables must be set (use Airflow Variables/Connections
or a secrets backend for LAKEHOUSE_PII_SALT).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/telecom-spark-lakehouse-etl"
SUBMIT = (
    "spark-submit --master ${SPARK_MASTER:-local[*]} "
    "--packages io.delta:delta-spark_2.12:3.2.0 "
    f"{PROJECT_DIR}/run_pipeline.py --config {PROJECT_DIR}/conf/pipeline.yaml "
    "run --date {{ ds }} --steps "
)

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="telecom_lakehouse_daily",
    description="Bronze -> silver -> gold -> optimize for one day of telecom data",
    start_date=datetime(2025, 6, 1),
    schedule="30 2 * * *",
    catchup=True,             # back-fill missed days in order
    max_active_runs=1,        # SCD2 snapshots must be loaded in date order
    default_args=default_args,
    tags=["telecom", "lakehouse", "spark"],
) as dag:
    tasks = [BashOperator(task_id=step, bash_command=SUBMIT + step, cwd=PROJECT_DIR)
             for step in ["bronze", "silver", "gold", "optimize"]]
    for upstream, downstream in zip(tasks, tasks[1:]):
        upstream >> downstream
