from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.standard.operators.empty import EmptyOperator


def _get_env() -> str:
    # 실행 환경(dev/prod)을 Airflow Variable에서 읽고 유효성 검증
    env = Variable.get("ACTIVE_ENV", default_var="dev").strip().lower()
    if env not in {"dev", "prod"}:
        raise ValueError(f"Unsupported ACTIVE_ENV: {env}. Expected one of: dev, prod")
    return env


def _get_gcp_conn_id(env: str) -> str:
    # 환경별 GCP Connection ID 매핑
    conn_id_by_env = {
        "dev": Variable.get("GCP_CONN_ID_DEV", default_var="gcp_connections"),
        "prod": Variable.get("GCP_CONN_ID_PROD", default_var="gcp_connections"),
    }
    return conn_id_by_env[env]


def _get_gcs_bucket(env: str) -> str:
    # 환경별 GCS 버킷 매핑(스모크 체크 대상)
    bucket_by_env = {
        "dev": Variable.get("GCS_BUCKET_DEV", default_var="dev_olist_ecommerce_data"),
        "prod": Variable.get("GCS_BUCKET_PROD", default_var="prod_olist_ecommerce_data"),
    }
    return bucket_by_env[env]


def _get_bq_location() -> str:
    # BigQuery Job 실행 리전/로케이션
    return Variable.get("BQ_LOCATION", default_var="US")


# DAG 파싱 시점에 환경/연결 설정을 확정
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

    # BigQuery 연결 스모크 테스트: 가장 단순한 쿼리(SELECT 1) 실행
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
        # GCS 연결 스모크 테스트: 버킷 목록 조회(최대 1개)로 접근 가능 여부 확인
        hook = GCSHook(gcp_conn_id=gcp_conn_id)
        hook.list(bucket_name=gcs_test_bucket, max_results=1)

    gcs_smoke = gcs_smoke_check()

    end = EmptyOperator(task_id="end")

    # 두 스모크 테스트를 병렬로 실행 후 종료
    start >> [bq_select_1, gcs_smoke] >> end
