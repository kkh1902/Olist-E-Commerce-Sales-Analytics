from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.standard.operators.empty import EmptyOperator


def _get_env() -> str:
    env = Variable.get("ACTIVE_ENV", default_var="dev").strip().lower()
    if env not in {"dev", "prod"}:
        raise ValueError(f"Unsupported ACTIVE_ENV: {env}. Expected one of: dev, prod")
    return env


def _get_gcp_conn_id(env: str) -> str:
    conn_id_by_env = {
        "dev": Variable.get("GCP_CONN_ID_DEV", default_var="gcp_connections"),
        "prod": Variable.get("GCP_CONN_ID_PROD", default_var="gcp_connections"),
    }
    return conn_id_by_env[env]


def _get_gcs_bucket(env: str) -> str:
    bucket_by_env = {
        "dev": Variable.get("GCS_BUCKET_DEV", default_var="dev_olist_ecommerce_data"),
        "prod": Variable.get("GCS_BUCKET_PROD", default_var="prod_olist_ecommerce_data"),
    }
    return bucket_by_env[env]


def _get_bq_location() -> str:
    return Variable.get("BQ_LOCATION", default_var="US")


env = _get_env()
gcp_conn_id = _get_gcp_conn_id(env)
gcs_test_bucket = _get_gcs_bucket(env)
bq_location = _get_bq_location()

with DAG(
    dag_id="smoke_gcp_conn",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["smoke", "gcp", "connections", env],
) as dag:
    start = EmptyOperator(task_id="start")

    bq_select_1 = BigQueryInsertJobOperator(
        task_id="bigquery_select_1",
        gcp_conn_id=gcp_conn_id,
        location=bq_location,
        configuration={
            "query": {
                "query": "SELECT 1 AS ok",
                "useLegacySql": False,
            }
        },
    )

    @task(task_id="gcs_smoke")
    def gcs_smoke_check() -> None:
        hook = GCSHook(gcp_conn_id=gcp_conn_id)
        hook.list(bucket_name=gcs_test_bucket, max_results=1)

    gcs_smoke = gcs_smoke_check()

    end = EmptyOperator(task_id="end")

    start >> [bq_select_1, gcs_smoke] >> end
