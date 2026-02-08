"""
Unit Tests for GCP Tasks
=========================

GCP 접근 없이 로직만 빠르게 테스트합니다.

실행:
    cd /home/pc/dev/fin/ecommerce-pipeline
    poetry run pytest airflow/dags/tests/test_gcp_tasks.py -v
"""

import pytest
import json
import os
import tempfile
from unittest.mock import Mock, patch, MagicMock
from pathlib import Path


class TestPrepareCredentials:
    """prepare_gcp_credentials 함수 테스트"""

    @patch('common.gcp.credentials.BaseHook.get_connection')
    def test_prepare_credentials_from_keyfile_dict(self, mock_get_conn):
        """keyfile_dict에서 credentials 준비 테스트"""
        from common.gcp.credentials import prepare_gcp_credentials

        # Mock connection with keyfile_dict
        mock_conn = Mock()
        mock_conn.extra_dejson = {
            'keyfile_dict': {
                'type': 'service_account',
                'project_id': 'test-project',
                'private_key_id': 'test-key-id',
                'private_key': '-----BEGIN PRIVATE KEY-----\ntest\n-----END PRIVATE KEY-----\n',
                'client_email': 'test@test.iam.gserviceaccount.com'
            }
        }
        mock_get_conn.return_value = mock_conn

        # Mock context
        mock_ti = Mock()
        context = {'ti': mock_ti}

        # Execute
        with tempfile.TemporaryDirectory() as tmpdir:
            cred_path = os.path.join(tmpdir, 'cred.json')
            result = prepare_gcp_credentials(
                gcp_conn_id='test_conn',
                tmp_cred_path=cred_path,
                **context
            )

            # Verify
            assert result == cred_path
            assert os.path.exists(cred_path)

            # Check file content
            with open(cred_path) as f:
                saved_cred = json.load(f)
                assert saved_cred['project_id'] == 'test-project'
                assert saved_cred['type'] == 'service_account'

            # Check XCom push
            mock_ti.xcom_push.assert_called_once_with(
                key='cred_path',
                value=cred_path
            )

            print("✅ Keyfile dict test passed")

    @patch('common.gcp.credentials.BaseHook.get_connection')
    def test_prepare_credentials_from_key_path(self, mock_get_conn):
        """key_path에서 credentials 준비 테스트"""
        from common.gcp.credentials import prepare_gcp_credentials

        # Mock connection with key_path
        existing_path = '/path/to/existing/cred.json'
        mock_conn = Mock()
        mock_conn.extra_dejson = {
            'key_path': existing_path
        }
        mock_get_conn.return_value = mock_conn

        # Mock context
        mock_ti = Mock()
        context = {'ti': mock_ti}

        # Execute
        result = prepare_gcp_credentials(
            gcp_conn_id='test_conn',
            tmp_cred_path='/tmp/unused.json',
            **context
        )

        # Verify - should use existing path
        assert result == existing_path
        mock_ti.xcom_push.assert_called_once_with(
            key='cred_path',
            value=existing_path
        )

        print("✅ Key path test passed")

    @patch('common.gcp.credentials.BaseHook.get_connection')
    def test_prepare_credentials_missing(self, mock_get_conn):
        """Credentials 없을 때 에러 테스트"""
        from common.gcp.credentials import prepare_gcp_credentials

        # Mock connection without credentials
        mock_conn = Mock()
        mock_conn.extra_dejson = {}
        mock_get_conn.return_value = mock_conn

        # Mock context
        mock_ti = Mock()
        context = {'ti': mock_ti}

        # Execute - should raise error
        with pytest.raises(ValueError, match="No credentials found"):
            prepare_gcp_credentials(
                gcp_conn_id='test_conn',
                tmp_cred_path='/tmp/test.json',
                **context
            )

        print("✅ Missing credentials error test passed")


class TestCleanupCredentials:
    """cleanup_credentials 함수 테스트"""

    @patch('os.path.exists')
    @patch('os.remove')
    def test_cleanup_temp_credentials(self, mock_remove, mock_exists):
        """임시 credentials 삭제 테스트"""
        from common.gcp.credentials import cleanup_credentials

        # Mock context with temp path
        mock_ti = Mock()
        mock_ti.xcom_pull.return_value = '/tmp/gcp_credentials.json'
        context = {'ti': mock_ti}

        mock_exists.return_value = True

        # Execute
        cleanup_credentials(**context)

        # Verify
        mock_remove.assert_called_once_with('/tmp/gcp_credentials.json')

        print("✅ Cleanup temp credentials test passed")

    @patch('os.path.exists')
    @patch('os.remove')
    def test_cleanup_skips_permanent_credentials(self, mock_remove, mock_exists):
        """영구 credentials는 삭제하지 않는 테스트"""
        from common.gcp.credentials import cleanup_credentials

        # Mock context with permanent path
        mock_ti = Mock()
        mock_ti.xcom_pull.return_value = '/home/user/cred/service-account.json'
        context = {'ti': mock_ti}

        # Execute
        cleanup_credentials(**context)

        # Verify - should NOT remove
        mock_remove.assert_not_called()

        print("✅ Skip permanent credentials test passed")


class TestGCSOperations:
    """GCS 작업 함수 테스트"""

    @patch('common.gcp.storage.storage.Client')
    @patch('common.gcp.storage.service_account.Credentials.from_service_account_file')
    def test_move_to_processed(self, mock_creds, mock_client):
        """temp/ → processed/ 이동 테스트"""
        from common.gcp.storage import move_temp_to_processed

        # Mock GCS client
        mock_bucket = Mock()
        mock_blob = Mock()
        mock_blob.name = 'temp/orders/file.parquet'

        mock_bucket.list_blobs.return_value = [mock_blob]
        mock_client.return_value.bucket.return_value = mock_bucket

        # Mock Airflow connection
        with patch('common.gcp.storage.BaseHook.get_connection') as mock_conn:
            mock_conn.return_value.extra_dejson = {
                'key_path': '/tmp/cred.json'
            }

            # Execute
            move_temp_to_processed(
                gcp_conn_id='test_conn',
                bucket_name='test-bucket',
                dataset='orders'
            )

            # Verify copy and delete were called
            mock_bucket.copy_blob.assert_called()
            mock_blob.delete.assert_called()

            print("✅ Move to processed test passed")

    @patch('common.gcp.storage.storage.Client')
    @patch('common.gcp.storage.service_account.Credentials.from_service_account_file')
    def test_cleanup_temp_directory(self, mock_creds, mock_client):
        """temp/ 디렉토리 삭제 테스트"""
        from common.gcp.storage import cleanup_temp_directory

        # Mock GCS client
        mock_bucket = Mock()
        mock_blob = Mock()
        mock_blob.name = 'temp/orders/file.parquet'

        mock_bucket.list_blobs.return_value = [mock_blob]
        mock_client.return_value.bucket.return_value = mock_bucket

        # Mock Airflow connection
        with patch('common.gcp.storage.BaseHook.get_connection') as mock_conn:
            mock_conn.return_value.extra_dejson = {
                'key_path': '/tmp/cred.json'
            }

            # Execute
            cleanup_temp_directory(
                gcp_conn_id='test_conn',
                bucket_name='test-bucket',
                dataset='orders'
            )

            # Verify delete was called
            mock_blob.delete.assert_called()

            print("✅ Cleanup temp directory test passed")


class TestTaskCreators:
    """Task creator 함수 테스트"""

    def test_create_prepare_credentials_task(self):
        """prepare_credentials task 생성 테스트"""
        from tasks.gcp_tasks import create_prepare_credentials_task

        task = create_prepare_credentials_task(
            gcp_conn_id='test_conn',
            tmp_cred_path='/tmp/test.json'
        )

        # Verify task properties
        assert task.task_id == 'prepare_credentials'
        assert task.python_callable is not None

        print("✅ Create prepare credentials task test passed")

    def test_create_cleanup_credentials_task(self):
        """cleanup_credentials task 생성 테스트"""
        from tasks.gcp_tasks import create_cleanup_credentials_task
        from airflow.task.trigger_rule import TriggerRule

        task = create_cleanup_credentials_task()

        # Verify task properties
        assert task.task_id == 'cleanup_credentials'
        assert task.trigger_rule == TriggerRule.ALL_DONE

        print("✅ Create cleanup credentials task test passed")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
