from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task

# DAG 파싱 위치와 무관하게 airflow/src 모듈을 찾을 수 있도록 경로를 보강한다.
PROJECT_ROOT = Path(__file__).resolve().parents[1]  # airflow/
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.local_csv_to_gcs.src_csv_to_gcs import _resolve_local_dir, upload_local_csv_to_gcs
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


# Airflow Variable의 실행 환경(dev/prod)을 읽고 유효성을 검사한다.
def _get_env() -> str:
    env = Variable.get("ACTIVE_ENV", default_var="dev").strip().lower()
    if env not in {"dev", "prod"}:
        raise ValueError(f"Unsupported ACTIVE_ENV: {env}. Expected one of: dev, prod")
    return env


# 환경별 GCP Connection ID를 조회한다.
def _get_gcp_conn_id(env: str) -> str:
    conn_id_by_env = {
        "dev": Variable.get("GCP_CONN_ID_DEV", default_var="gcp_connections"),
        "prod": Variable.get("GCP_CONN_ID_PROD", default_var="gcp_connections"),
    }
    return conn_id_by_env[env]


# 환경별 업로드 대상 GCS 버킷명을 조회한다.
def _get_gcs_bucket(env: str) -> str:
    bucket_by_env = {
        "dev": Variable.get("GCS_BUCKET_DEV", default_var="dev_olist_ecommerce_data"),
        "prod": Variable.get("GCS_BUCKET_PROD", default_var="prod_olist_ecommerce_data"),
    }
    return bucket_by_env[env]


def _parse_csv_filenames() -> list[str] | None:
    # 비어 있으면 local_dir의 모든 csv를 업로드한다.
    raw = Variable.get("CSV_FILENAMES", default_var="").strip()
    if not raw:
        return None
    filenames = [name.strip() for name in raw.split(",") if name.strip()]
    return filenames or None


with DAG(
    # 수동 실행 전용 DAG: 필요한 시점에 Trigger로 실행한다.
    dag_id="local_csv_to_gcs",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["gcs", "upload", "local_csv"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="upload_local_csv")
    def upload_local_csv_task() -> list[dict[str, str | int]]:
        # Airflow Variable 기반으로 실행 환경별 설정을 조립한다.
        env = _get_env()
        gcp_conn_id = _get_gcp_conn_id(env)
        bucket_name = _get_gcs_bucket(env)
        local_dir = _resolve_local_dir(Variable.get("LOCAL_DATA_DIR", default_var="/opt/airflow/data"))
        gcs_prefix = Variable.get("GCS_RAW_PREFIX", default_var="raw")
        csv_filenames = _parse_csv_filenames()

        # 실제 업로드 로직은 src 모듈 함수로 위임한다.
        return upload_local_csv_to_gcs(
            bucket_name=bucket_name,
            gcp_conn_id=gcp_conn_id,
            local_dir=local_dir,
            gcs_prefix=gcs_prefix,
            csv_filenames=csv_filenames,
        )

    @task(task_id="report_upload_result")
    def report_upload_result(uploaded: list[dict[str, str | int]]) -> None:
        # 로그에서 업로드 결과를 빠르게 확인할 수 있도록 요약 출력
        logger.info("Uploaded %d file(s)", len(uploaded))
        for item in uploaded:
            logger.info("%s", item["gcs_uri"])

    uploaded_files = upload_local_csv_task()
    report = report_upload_result(uploaded_files)

    end = EmptyOperator(task_id="end")

    # 실행 순서: 시작 -> 업로드 -> 결과 리포트 -> 종료
    start >> uploaded_files >> report >> end
