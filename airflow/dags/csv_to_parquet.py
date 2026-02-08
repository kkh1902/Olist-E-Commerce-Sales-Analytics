"""
Airflow DAG: CSV to Parquet with Local Spark + GCS (다중 데이터셋)
===================================================================

이 DAG는 로컬 Spark 컨테이너를 사용하여 여러 CSV 파일을 Parquet 형식으로 변환하고,
GCS에서 파일을 관리합니다.

처리되는 데이터셋:
- orders: 연도/월별 파티셔닝 (팩트 테이블)
- order_items, customers, products, sellers, geolocation,
  order_payments, order_reviews: Parquet만 (디멘션 및 소규모 팩트)

워크플로우 (데이터셋별):
1. 인증 정보 준비: Airflow Connection에서 GCP 인증 정보 가져오기 (1회)
2. Spark 변환: CSV → Parquet (temp/)
3. Processed로 이동: temp/ → processed/
4. 임시 파일 정리
5. 인증 정보 정리 (마지막에 항상 실행)

아키텍처:
- 재사용성을 위한 모듈식 태스크 빌더 사용
- 중앙 집중식 구성 관리
- Spark 실행을 위한 Docker-in-Docker
- 중간 및 최종 저장소로 GCS 사용
- 데이터셋 구성 기반 동적 태스크 생성
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator

from common.config import Config
from common.notifications import smart_alert_failure, slack_alert_sla_miss
from tasks.gcp_tasks import (
    create_prepare_credentials_task,
    create_cleanup_credentials_task,
    create_move_to_processed_task,
    create_cleanup_temp_task,
)
from tasks.spark_tasks import create_spark_transform_task

# 환경 변수에서 구성 로드
config = Config.from_env()

# DAG 기본 인자
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,  # Slack 알림을 사용하므로 Email은 비활성화
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    # 실패 시 Slack 알림 (재시도 중에는 알림 안 보냄)
    'on_failure_callback': smart_alert_failure,
    # SLA 미달 시 알림 (선택적)
    # 'sla': timedelta(hours=2),  # 2시간 이내 완료 필요
    # 'sla_miss_callback': slack_alert_sla_miss,
}

# DAG 생성
with DAG(
    dag_id='csv_to_parquet_multi_dataset',
    default_args=default_args,
    description='Transform multiple CSV datasets to Parquet using local Spark with GCS',
    schedule=None,  # 수동 트리거
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['spark', 'parquet', 'gcs', 'multi-dataset'],
) as dag:

    # 태스크 0: GCP 인증 정보 준비 (모든 데이터셋에서 공유)
    prepare_credentials = create_prepare_credentials_task(
        gcp_conn_id=config.gcp_conn_id,
        tmp_cred_path=config.tmp_cred_path,
    )

    # 시작 마커
    start = EmptyOperator(task_id='start')

    # 종료 마커 (정리 작업 전)
    end = EmptyOperator(task_id='end', trigger_rule='none_failed')

    # 인증 정보 정리 (항상 실행)
    cleanup_creds = create_cleanup_credentials_task()

    # 각 데이터셋에 대한 태스크 생성
    dataset_task_groups = []

    for dataset_config in config.datasets:
        dataset_name = dataset_config.name

        # 태스크 1: Spark 변환
        transform_task = create_spark_transform_task(
            task_id=f'transform_{dataset_name}',
            dataset=dataset_name,
            spark_jobs_path=config.spark_jobs_path,
            cred_path=config.cred_path,
            needs_partition=dataset_config.needs_partition,
            csv_filename=dataset_config.csv_filename,
        )

        # 태스크 2: processed로 이동
        move_task = create_move_to_processed_task(
            task_id=f'move_{dataset_name}_to_processed',
            dataset=dataset_name,
            gcp_conn_id=config.gcp_conn_id,
            bucket_name=config.gcs_bucket,
        )

        # 태스크 3: 임시 파일 정리
        cleanup_task = create_cleanup_temp_task(
            task_id=f'cleanup_{dataset_name}_temp',
            dataset=dataset_name,
            gcp_conn_id=config.gcp_conn_id,
            bucket_name=config.gcs_bucket,
        )

        # 이 데이터셋에 대한 의존성 정의
        transform_task >> move_task >> cleanup_task

        # 나중에 의존성 정의를 위해 그룹에 추가
        dataset_task_groups.append({
            'name': dataset_name,
            'transform': transform_task,
            'move': move_task,
            'cleanup': cleanup_task,
        })

    # 전체 DAG 구조 정의
    # 인증 정보 준비 후 모든 데이터셋이 병렬로 실행
    prepare_credentials >> start

    for group in dataset_task_groups:
        start >> group['transform']
        group['cleanup'] >> end

    # 모든 데이터셋 완료 후 인증 정보 정리
    end >> cleanup_creds
