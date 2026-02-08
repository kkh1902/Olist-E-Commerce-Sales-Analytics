"""
pytest 설정 및 공통 fixture
"""
import os
import sys
import pytest
from pathlib import Path

# DAG 폴더를 Python path에 추가
dag_folder = Path(__file__).parent.parent
sys.path.insert(0, str(dag_folder))

print(dag_folder)

# 환경 변수 설정 (테스트용)
os.environ['GCP_CONN_ID'] = 'google_cloud_default'
os.environ['GCS_BUCKET'] = 'test-ecommerce-bucket'
os.environ['TMP_CRED_PATH'] = '/tmp/gcp_creds.json'
os.environ['CRED_PATH'] = '/opt/airflow/gcp_creds.json'
os.environ['SPARK_JOBS_PATH'] = '/opt/airflow/spark/jobs'


@pytest.fixture(scope='session')
def test_config():
    """테스트용 설정"""
    return {
        'gcp_conn_id': 'google_cloud_default',
        'gcs_bucket': 'test-ecommerce-bucket',
        'datasets': ['orders', 'customers', 'products'],
    }


@pytest.fixture(scope='session')
def sample_context():
    """Airflow context mock"""
    from datetime import datetime
    return {
        'ds': '2024-01-01',
        'ds_nodash': '20240101',
        'execution_date': datetime(2024, 1, 1),
        'dag_run': None,
        'task_instance': None,
    }
