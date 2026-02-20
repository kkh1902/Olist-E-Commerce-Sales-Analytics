from __future__ import annotations  # (선택) 타입 힌트 평가/호환성 관련

from datetime import datetime

from airflow import DAG  # DAG(워크플로우) 정의
from airflow.decorators import task  # TaskFlow API: 함수 -> Airflow task로 변환
from airflow.providers.google.cloud.hooks.gcs import GCSHook  # GCS 접근용 Hook
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,  # BigQuery 쿼리 실행 Operator
)
from airflow.providers.standard.operators.empty import EmptyOperator  # 시작/끝 더미 task

# Airflow Connections에 등록된 GCP 연결 ID (예: gcp_connections)
GCP_CONN_ID = "gcp_connections"

# 테스트할 GCP 프로젝트 ID
GCP_PROJECT_ID = "olist-ecommerce-pipeline"

# 권한 확인용으로 "이미 존재하는" 버킷 이름(최소 list 권한 필요)
GCS_TEST_BUCKET = "dev_olist_ecommerce_data"

with DAG(
    dag_id="smoke_gcp_connections",   # DAG ID (UI에 표시되는 이름)
    start_date=datetime(2024, 1, 1),  # DAG 시작 기준일
    schedule=None,                   # 스케줄 없음(수동 실행)
    catchup=False,                   # 과거 스케줄 backfill 안함
    tags=["smoke", "gcp", "connections"],
) as dag:
    # 흐름 제어를 위한 시작 노드(실제 작업 없음)
    start = EmptyOperator(task_id="start")

    # BigQuery에 간단 쿼리(SELECT 1) 실행해서:
    # - 연결/인증이 되는지
    # - BigQuery Job 생성 권한이 있는지
    # 를 확인하는 스모크 테스트
    bq_select_1 = BigQueryInsertJobOperator(
        task_id="bigquery_select_1",
        gcp_conn_id=GCP_CONN_ID,  # 어떤 GCP Connection을 쓸지
        project_id=GCP_PROJECT_ID,  # 어떤 프로젝트에 job을 만들지
        location="US",  # BigQuery location(환경에 맞게 변경)
        configuration={
            "query": {
                "query": "SELECT 1 AS ok",
                "useLegacySql": False,  # 표준 SQL 사용
            }
        },
    )

    # TaskFlow 방식: 아래 파이썬 함수가 Airflow task가 됨
    @task(task_id="gcs_smoke")
    def gcs_smoke_check() -> None:
        # GCSHook으로 해당 버킷의 object 목록을 1개만 조회(list 권한 있으면 성공)
        hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
        hook.list(bucket_name=GCS_TEST_BUCKET, max_results=1)

    # DAG 정의 시점에 "호출"하면 task 인스턴스가 생성됨(즉시 실행 X)
    gcs_smoke = gcs_smoke_check()

    # 흐름 제어를 위한 종료 노드
    end = EmptyOperator(task_id="end")

    # start 이후 BigQuery/GCS 테스트를 병렬로 실행한 뒤 end로 합류
    start >> [bq_select_1, gcs_smoke] >> end