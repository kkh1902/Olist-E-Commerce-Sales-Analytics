"""
로컬 파일 시스템의 CSV 파일을 Google Cloud Storage로 업로드하는 DAG
"""
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from google.cloud import storage

logger = logging.getLogger(__name__)
# 설정
GCS_BUCKET_NAME = "olist-ecommerce-pipeline-ecommerce-data"
GCS_PREFIX = "raw/"  # GCS 버킷 내 폴더
LOCAL_DATA_DIR = "/opt/airflow/dags/../data"  # Airflow 컨테이너 기준 경로
GCP_CONN_ID = "google_cloud_default"

# 업로드에서 제외할 파일
EXCLUDE_FILES = ["product_category_name_translation.csv"]


def upload_csv_to_gcs(**context):
    """
    로컬 디렉터리의 CSV 파일을 GCS 버킷으로 업로드
    """
    # GCS 클라이언트 초기화 (Airflow Connection 사용)
    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    client = hook.get_conn()
    bucket = client.bucket(GCS_BUCKET_NAME)

    # 데이터 디렉터리 확인
    data_dir = Path(LOCAL_DATA_DIR)

    if not data_dir.exists():
        raise FileNotFoundError(f"Data directory not found: {data_dir}")

    # 모든 CSV 파일 검색
    csv_files = list(data_dir.glob("*.csv"))
    logger.info("로컬 CSV 디렉터리: %s", data_dir.resolve())
    logger.info("발견된 CSV 파일 수: %s", len(csv_files))

    uploaded_files = []
    skipped_files = []
    failed_files = []

    for csv_file in csv_files:
        filename = csv_file.name

        # 제외 대상 파일 건너뛰기
        if filename in EXCLUDE_FILES:
            logger.info("제외 파일 건너뜀: %s", filename)
            skipped_files.append(filename)
            continue

        # GCS 대상 경로
        gcs_path = f"{GCS_PREFIX}{filename}"
        logger.info("업로드 대상: %s -> gs://%s/%s", csv_file, GCS_BUCKET_NAME, gcs_path)

        # 파일 업로드
        try:
            blob = bucket.blob(gcs_path)
            blob.upload_from_filename(str(csv_file))

            file_size_mb = csv_file.stat().st_size / (1024 * 1024)
            logger.info(
                "업로드 완료: %s (%.2f MB) -> gs://%s/%s",
                filename,
                file_size_mb,
                GCS_BUCKET_NAME,
                gcs_path,
            )
            uploaded_files.append(filename)
        except Exception:
            logger.exception("업로드 실패: %s", filename)
            failed_files.append(filename)

    # 요약 출력
    logger.info("=== 업로드 요약 ===")
    logger.info("업로드: %s 파일", len(uploaded_files))
    logger.info("제외: %s 파일", len(skipped_files))
    logger.info("CSV 전체: %s 파일", len(csv_files))
    logger.info("실패: %s 파일", len(failed_files))

    if uploaded_files:
        logger.info("업로드된 파일:")
        for f in uploaded_files:
            logger.info("  - %s", f)

    if skipped_files:
        logger.info("제외된 파일:")
        for f in skipped_files:
            logger.info("  - %s", f)

    if failed_files:
        logger.info("실패한 파일:")
        for f in failed_files:
            logger.info("  - %s", f)

    # 다운스트림 작업을 위해 XCom에 저장
    context['ti'].xcom_push(key='uploaded_files', value=uploaded_files)
    context['ti'].xcom_push(key='skipped_files', value=skipped_files)
    context['ti'].xcom_push(key='failed_files', value=failed_files)

    return {
        'uploaded': uploaded_files,
        'skipped': skipped_files,
        'failed': failed_files,
        'total': len(csv_files)
    }


# 기본 인자
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# DAG 정의
with DAG(
    dag_id='upload_csv_to_gcs',
    default_args=default_args,
    description='Upload Olist e-commerce CSV files to GCS',
    schedule=None,  # Manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['gcs', 'upload', 'csv', 'olist'],
) as dag:

    upload_task = PythonOperator(
        task_id='upload_csv_files',
        python_callable=upload_csv_to_gcs,
    )

    upload_task
