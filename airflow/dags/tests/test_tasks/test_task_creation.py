"""
태스크 생성 테스트 (Mock 사용)
"""
import pytest
from unittest.mock import patch, MagicMock


class TestTaskCreation:
    """태스크 생성 함수 테스트"""

    def test_prepare_credentials_task_creation(self):
        """인증 정보 준비 태스크 생성 테스트"""
        from tasks.gcp_tasks import create_prepare_credentials_task

        task = create_prepare_credentials_task(
            gcp_conn_id='google_cloud_default',
            tmp_cred_path='/tmp/gcp_creds.json'
        )

        assert task.task_id == 'prepare_credentials'
        assert task.trigger_rule.value == 'all_success'

    def test_cleanup_credentials_task_creation(self):
        """인증 정보 정리 태스크 생성 테스트"""
        from tasks.gcp_tasks import create_cleanup_credentials_task

        task = create_cleanup_credentials_task()

        assert task.task_id == 'cleanup_credentials'
        assert task.trigger_rule.value == 'all_done'

    def test_move_to_processed_task_creation(self):
        """processed로 이동 태스크 생성 테스트"""
        from tasks.gcp_tasks import create_move_to_processed_task

        task = create_move_to_processed_task(
            task_id='move_orders_to_processed',
            dataset='orders',
            gcp_conn_id='google_cloud_default',
            bucket_name='test-bucket'
        )

        assert task.task_id == 'move_orders_to_processed'
        assert task.trigger_rule.value == 'all_success'

    def test_cleanup_temp_task_creation(self):
        """임시 파일 정리 태스크 생성 테스트"""
        from tasks.gcp_tasks import create_cleanup_temp_task

        task = create_cleanup_temp_task(
            task_id='cleanup_orders_temp',
            dataset='orders',
            gcp_conn_id='google_cloud_default',
            bucket_name='test-bucket'
        )

        assert task.task_id == 'cleanup_orders_temp'
        assert task.trigger_rule.value == 'all_done'

    def test_spark_transform_task_creation(self):
        """Spark 변환 태스크 생성 테스트"""
        from tasks.spark_tasks import create_spark_transform_task

        task = create_spark_transform_task(
            task_id='transform_orders',
            dataset='orders',
            spark_jobs_path='/opt/airflow/spark/jobs',
            cred_path='/opt/airflow/gcp_creds.json',
            needs_partition=True,
            csv_filename='olist_orders_dataset.csv'
        )

        assert task.task_id == 'transform_orders'
        assert task.trigger_rule.value == 'all_success'


class TestConfigLoading:
    """Config 로딩 테스트"""

    def test_config_from_env(self):
        """환경 변수에서 Config 로드 테스트"""
        from common.config import Config

        config = Config.from_env()

        assert config.gcp_conn_id is not None
        assert config.gcs_bucket is not None
        assert len(config.datasets) > 0

    def test_dataset_config(self):
        """Dataset 설정 확인"""
        from common.config import Config

        config = Config.from_env()

        for dataset in config.datasets:
            assert dataset.name is not None
            assert dataset.csv_filename is not None
            assert isinstance(dataset.needs_partition, bool)

    def test_orders_dataset_partition(self):
        """orders 데이터셋이 파티션을 사용하는지 확인"""
        from common.config import Config

        config = Config.from_env()

        orders_config = next(
            (d for d in config.datasets if d.name == 'orders'),
            None
        )

        if orders_config:
            assert orders_config.needs_partition is True, \
                "orders dataset should use partitioning"
