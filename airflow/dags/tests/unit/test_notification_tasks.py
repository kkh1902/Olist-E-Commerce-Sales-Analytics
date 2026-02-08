"""
Unit Tests for Notification Tasks
===================================

Slack webhook 없이 로직만 빠르게 테스트합니다.

실행:
    cd /home/pc/dev/fin/ecommerce-pipeline
    poetry run pytest airflow/dags/tests/test_notification_tasks.py -v
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
import json


class TestNotifications:
    """Notification 함수 테스트"""

    @patch('requests.post')
    def test_send_success_notification(self, mock_post):
        """성공 알림 테스트"""
        from common.notifications import send_slack_notification

        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        # Execute
        send_slack_notification(
            webhook_url='https://hooks.slack.com/test',
            message='Test message',
            status='success'
        )

        # Verify
        assert mock_post.called
        call_args = mock_post.call_args

        # Check webhook URL
        assert call_args[0][0] == 'https://hooks.slack.com/test'

        # Check payload
        payload = json.loads(call_args[1]['data'])
        assert 'Test message' in payload['text']
        assert payload['attachments'][0]['color'] == 'good'

        print("✅ Success notification test passed")

    @patch('requests.post')
    def test_send_failure_notification(self, mock_post):
        """실패 알림 테스트"""
        from common.notifications import send_slack_notification

        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        # Execute
        send_slack_notification(
            webhook_url='https://hooks.slack.com/test',
            message='Error occurred',
            status='failure'
        )

        # Verify
        call_args = mock_post.call_args
        payload = json.loads(call_args[1]['data'])

        assert 'Error occurred' in payload['text']
        assert payload['attachments'][0]['color'] == 'danger'

        print("✅ Failure notification test passed")

    @patch('requests.post')
    def test_notification_with_empty_webhook(self, mock_post):
        """빈 webhook URL 처리 테스트"""
        from common.notifications import send_slack_notification

        # Execute with empty webhook
        send_slack_notification(
            webhook_url='',
            message='Test',
            status='success'
        )

        # Verify - should not call requests.post
        mock_post.assert_not_called()

        print("✅ Empty webhook test passed")

    @patch('requests.post')
    def test_notification_retry_on_failure(self, mock_post):
        """실패 시 재시도 테스트"""
        from common.notifications import send_slack_notification

        # Mock failed then success
        mock_response_fail = Mock()
        mock_response_fail.status_code = 500

        mock_response_success = Mock()
        mock_response_success.status_code = 200

        mock_post.side_effect = [mock_response_fail, mock_response_success]

        # Execute (should retry)
        send_slack_notification(
            webhook_url='https://hooks.slack.com/test',
            message='Test',
            status='success'
        )

        # Verify - should be called twice
        assert mock_post.call_count == 2

        print("✅ Retry on failure test passed")


class TestTaskCreators:
    """Notification task creator 함수 테스트"""

    def test_create_success_notification_task(self):
        """성공 알림 task 생성 테스트"""
        from tasks.notification_tasks import create_success_notification_task

        task = create_success_notification_task(
            task_id='test_success',
            dataset='orders',
            bucket_name='test-bucket',
            webhook_url='https://hooks.slack.com/test'
        )

        # Verify task properties
        assert task.task_id == 'test_success'
        assert task.python_callable is not None

        print("✅ Create success notification task test passed")

    def test_create_failure_notification_task(self):
        """실패 알림 task 생성 테스트"""
        from tasks.notification_tasks import create_failure_notification_task
        from airflow.task.trigger_rule import TriggerRule

        task = create_failure_notification_task(
            task_id='test_failure',
            dataset='orders',
            bucket_name='test-bucket',
            webhook_url='https://hooks.slack.com/test'
        )

        # Verify task properties
        assert task.task_id == 'test_failure'
        assert task.trigger_rule == TriggerRule.ONE_FAILED

        print("✅ Create failure notification task test passed")

    @patch('common.notifications.send_slack_notification')
    def test_notification_with_dag_context(self, mock_send):
        """DAG context를 사용한 알림 테스트"""
        from common.notifications import notify_success

        # Mock context
        context = {
            'dag': Mock(dag_id='test_dag'),
            'task': Mock(task_id='test_task'),
            'execution_date': '2026-02-07',
            'run_id': 'manual_test'
        }

        # Execute
        notify_success(
            webhook_url='https://hooks.slack.com/test',
            dataset='orders',
            bucket_name='test-bucket',
            **context
        )

        # Verify
        assert mock_send.called
        call_args = mock_send.call_args[1]
        assert 'test_dag' in call_args['message']

        print("✅ Notification with DAG context test passed")


class TestSlackMessageFormatting:
    """Slack 메시지 포맷팅 테스트"""

    def test_message_includes_dataset_info(self):
        """메시지에 dataset 정보 포함 테스트"""
        from common.notifications import format_success_message

        message = format_success_message(
            dataset='orders',
            bucket_name='test-bucket',
            row_count=1000
        )

        assert 'orders' in message
        assert '1000' in message or '1,000' in message

        print("✅ Dataset info in message test passed")

    def test_message_includes_gcs_links(self):
        """메시지에 GCS 링크 포함 테스트"""
        from common.notifications import format_success_message

        message = format_success_message(
            dataset='orders',
            bucket_name='test-bucket',
            row_count=1000
        )

        assert 'gs://' in message or 'test-bucket' in message

        print("✅ GCS links in message test passed")

    def test_failure_message_includes_error(self):
        """실패 메시지에 에러 정보 포함 테스트"""
        from common.notifications import format_failure_message

        context = {
            'exception': Exception('Test error'),
            'task_instance': Mock(task_id='test_task')
        }

        message = format_failure_message(
            dataset='orders',
            **context
        )

        assert 'Test error' in message or 'test_task' in message

        print("✅ Error info in failure message test passed")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
