from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator

# Variables 읽기
PROJECT_ID = Variable.get("gcp_project_id", default_var="olist-ecommerce-pipeline")
GCS_BUCKET = Variable.get("gcs_bucket", default_var="olist-ecommerce-pipeline-ecommerce-data")
BQ_DATASET = Variable.get("bq_dataset", default_var="ecommerce")
LOCATION = Variable.get("gcp_region", default_var="asia-northeast3")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def print_variables(**context):
    """Variables 출력"""
    print(f"Project ID: {PROJECT_ID}")
    print(f"GCS Bucket: {GCS_BUCKET}")
    print(f"BQ Dataset: {BQ_DATASET}")
    print(f"Location: {LOCATION}")
    print("✅ Variables loaded successfully!")

def create_test_file(**context):
    """테스트용 파일 생성"""
    test_file_path = "/tmp/test_data.txt"
    with open(test_file_path, "w") as f:
        f.write(f"Test file created at {datetime.now()}\n")
        f.write(f"Project: {PROJECT_ID}\n")
        f.write(f"Bucket: {GCS_BUCKET}\n")
    print(f"✅ Test file created: {test_file_path}")
    return test_file_path

def test_gcp_connection(**context):
    """GCP 연결 테스트"""
    from google.cloud import bigquery
    from google.cloud import storage

    # BigQuery 연결 테스트
    bq_client = bigquery.Client(project=PROJECT_ID)
    datasets = list(bq_client.list_datasets())
    print(f"✅ BigQuery connected! Found {len(datasets)} datasets")

    # GCS 연결 테스트
    storage_client = storage.Client(project=PROJECT_ID)
    buckets = list(storage_client.list_buckets())
    print(f"✅ GCS connected! Found {len(buckets)} buckets")

def cleanup_gcs(**context):
    """GCS 테스트 파일 정리"""
    from google.cloud import storage

    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.bucket(GCS_BUCKET)
    blob = bucket.blob('test/test_data.txt')

    if blob.exists():
        blob.delete()
        print("✅ GCS test file deleted")
    else:
        print("ℹ️ GCS test file not found")

def verify_gcs_upload(**context):
    """GCS 업로드 결과 확인"""
    from google.cloud import storage

    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.bucket(GCS_BUCKET)
    blob = bucket.blob('test/test_data.txt')

    if blob.exists():
        content = blob.download_as_text()
        print("=" * 50)
        print("✅ GCS 업로드 성공!")
        print(f"📁 Bucket: {GCS_BUCKET}")
        print(f"📄 File: test/test_data.txt")
        print("📝 Content:")
        print(content)
        print("=" * 50)
    else:
        raise Exception("❌ GCS 파일을 찾을 수 없습니다!")

def verify_bigquery_data(**context):
    """BigQuery 데이터 확인"""
    from google.cloud import bigquery

    bq_client = bigquery.Client(project=PROJECT_ID)
    query = f"""
        SELECT id, name, created_at
        FROM `{PROJECT_ID}.{BQ_DATASET}.test_table`
        ORDER BY id
    """

    results = bq_client.query(query).result()
    rows = list(results)

    print("=" * 50)
    print("✅ BigQuery 테이블 조회 성공!")
    print(f"📊 Table: {PROJECT_ID}.{BQ_DATASET}.test_table")
    print(f"📈 Row count: {len(rows)}")
    print("\n데이터:")
    for row in rows:
        print(f"  - ID: {row.id}, Name: {row.name}, Created: {row.created_at}")
    print("=" * 50)

def cleanup_bigquery(**context):
    """BigQuery 테스트 테이블 정리"""
    from google.cloud import bigquery

    bq_client = bigquery.Client(project=PROJECT_ID)
    table_id = f"{PROJECT_ID}.{BQ_DATASET}.test_table"

    bq_client.delete_table(table_id, not_found_ok=True)
    print("✅ BigQuery test table deleted")

with DAG(
    dag_id='test_gcp_connection',
    default_args=default_args,
    description='GCP 연결 테스트 DAG',
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['test', 'gcp'],
) as dag:

    check_variables = PythonOperator(
        task_id='check_variables',
        python_callable=print_variables,
    )

    test_connection = PythonOperator(
        task_id='test_gcp_connection',
        python_callable=test_gcp_connection,
    )

    create_file = PythonOperator(
        task_id='create_test_file',
        python_callable=create_test_file,
    )

    upload_to_gcs = LocalFilesystemToGCSOperator(
        task_id='upload_to_gcs',
        src='/tmp/test_data.txt',
        dst='test/test_data.txt',
        bucket=GCS_BUCKET,
        gcp_conn_id='gcp_default',
    )

    create_test_table = BigQueryInsertJobOperator(
        task_id='create_test_table',
        configuration={
            "query": {
                "query": f"""
                    CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{BQ_DATASET}.test_table` (
                        id INT64,
                        name STRING,
                        created_at TIMESTAMP
                    )
                """,
                "useLegacySql": False,
            }
        },
        gcp_conn_id='gcp_default',
        location=LOCATION,
    )

    insert_data = BigQueryInsertJobOperator(
        task_id='insert_test_data',
        configuration={
            "query": {
                "query": f"""
                    INSERT INTO `{PROJECT_ID}.{BQ_DATASET}.test_table` (id, name, created_at)
                    VALUES
                        (1, 'Test 1', CURRENT_TIMESTAMP()),
                        (2, 'Test 2', CURRENT_TIMESTAMP())
                """,
                "useLegacySql": False,
            }
        },
        gcp_conn_id='gcp_default',
        location=LOCATION,
    )

    verify_gcs_task = PythonOperator(
        task_id='verify_gcs_upload',
        python_callable=verify_gcs_upload,
    )

    verify_bq_task = PythonOperator(
        task_id='verify_bigquery_data',
        python_callable=verify_bigquery_data,
    )

    cleanup_gcs_task = PythonOperator(
        task_id='cleanup_gcs',
        python_callable=cleanup_gcs,
        trigger_rule='all_done',
    )

    cleanup_bq_task = PythonOperator(
        task_id='cleanup_bigquery',
        python_callable=cleanup_bigquery,
        trigger_rule='all_done',
    )

    # Task 의존성 - 모든 테스트 완료 후 정리
    check_variables >> test_connection >> create_file >> upload_to_gcs >> verify_gcs_task
    test_connection >> create_test_table >> insert_data >> verify_bq_task

    # 검증 완료 후 정리
    [verify_gcs_task, verify_bq_task] >> cleanup_gcs_task >> cleanup_bq_task
