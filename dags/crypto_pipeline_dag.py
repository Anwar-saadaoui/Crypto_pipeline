import os
import sys
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Add all module directories to path
sys.path.insert(0, "/opt/airflow/bronze")
sys.path.insert(0, "/opt/airflow/silver")
sys.path.insert(0, "/opt/airflow/gold")
sys.path.insert(0, "/opt/airflow/snowflake")

default_args = {
    "owner": "anwar",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

dag = DAG(
    dag_id="crypto_pipeline_dag",
    default_args=default_args,
    description="CoinGecko → Bronze → Silver → Gold → Snowflake",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["crypto", "medallion", "coingecko"],
)


def task_bronze(**context):
    from step1_bronze_ingestion import run_bronze_ingestion
    path = run_bronze_ingestion()
    context["ti"].xcom_push(key="bronze_path", value=path)
    return path


def task_silver(**context):
    from step2_silver_transform import run_silver_transform
    path, _ = run_silver_transform(bronze_object_name=None)
    context["ti"].xcom_push(key="silver_path", value=path)
    return path


def task_gold(**context):
    from step3_gold_dimensional import run_gold_dimensional
    run_gold_dimensional(silver_df=None)
    return "Gold complete"


def task_snowflake(**context):
    from step4_snowflake_load import run_snowflake_load
    run_snowflake_load(gold_tables=None)
    return "Snowflake load complete"


ingest_bronze = PythonOperator(
    task_id="ingest_bronze",
    python_callable=task_bronze,
    dag=dag,
)

transform_silver = PythonOperator(
    task_id="transform_silver",
    python_callable=task_silver,
    dag=dag,
)

build_gold = PythonOperator(
    task_id="build_gold_model",
    python_callable=task_gold,
    dag=dag,
)

load_snowflake = PythonOperator(
    task_id="load_snowflake",
    python_callable=task_snowflake,
    dag=dag,
)

ingest_bronze >> transform_silver >> build_gold >> load_snowflake