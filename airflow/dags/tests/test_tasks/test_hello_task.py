import sys
import types
import pytest
from unittest.mock import Mock, patch


def _mock_slack_webhook_module():
    module = types.ModuleType("airflow.providers.slack.hooks.slack_webhook")
    module.SlackWebhookHook = Mock()
    return module

class TestHelloTask:
    """Hello 태스크 테스트"""

    def test_hello_task_creation(self):
        "Hello 태스크가 생성되는지 테스트"
        from tasks.hello_tasks import create_hello_task

        task = create_hello_task(task_id='hello')

        # 검증
        assert task.task_id == 'hello'
        assert task.trigger_rule.value == 'all_success'

    def test_hello_function_returns_message(self):
        """Hello 함수가 메시지를 반환하는지 테스트"""
        from tasks.hello_tasks import say_hello
        
        # 실행
        result = say_hello(name='World')

        # 검증
        assert result == 'Hello World'
        assert 'Hello' in result
    
    @patch('tasks.hello_tasks.logger')
    def test_hello_function_logs_message(self,mock_logger):
        """Hello 함수가 로그를 남기는지 테스트"""
        from tasks.hello_tasks import say_hello

        #실행
        say_hello(name="Test")

        # 검증
        mock_logger.info.assert_called()
    
    def test_hello_with_airflow_context(self):
        "Airflow context와 함께 실행되는지 테스트"
        from tasks.hello_tasks import hello_with_context
        
        # Mock context 생성
        context = {
            'ds' : '2024-01-01',
            'task_instance': Mock(),
        }

        # 실행
        result = hello_with_context(**context)

        # 검증
        assert result is not None
        assert '2024-01-01' in str(result)

        
class TestHelloWithNotification:
    """Hello 태스크 + Slack 알림 테스트"""

    def test_hello_with_slack_callback(self):
        """Hello 태스크 성공 시 Slack 알림 테스트"""
        from tasks.hello_tasks import create_hello_task
        from common.notifications import slack_alert_success

        # 태스크 생성 (성공 콜백 포함)
        task = create_hello_task(
            task_id='hello',
            success_callback=slack_alert_success,
        )

        # 검증
        assert task.on_success_callback == [slack_alert_success]

    def test_slack_notification_called_on_success(self):
        """실제로 Slack이 호출되는지 테스트"""
        fake_slack_module = _mock_slack_webhook_module()
        modules = {
            "airflow.providers": types.ModuleType("airflow.providers"),
            "airflow.providers.slack": types.ModuleType("airflow.providers.slack"),
            "airflow.providers.slack.hooks": types.ModuleType("airflow.providers.slack.hooks"),
            "airflow.providers.slack.hooks.slack_webhook": fake_slack_module,
        }

        with patch.dict(sys.modules, modules):
            from common.notifications import slack_alert_success

            # Mock context
            context = {
                'task_instance': Mock(
                    dag_id='test_dag',
                    task_id='hello',
                    duration=1.23,
                ),
                'execution_date': '2024-01-01',
            }

            # 실행
            slack_alert_success(context)

        # 검증: SlackWebhookHook이 호출되었는지
        fake_slack_module.SlackWebhookHook.assert_called_once()
        fake_slack_module.SlackWebhookHook.return_value.execute.assert_called_once()
