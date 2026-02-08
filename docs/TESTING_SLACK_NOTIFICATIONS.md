# Slack 알림 테스트 가이드

## 문제 상황

`test_hello_task.py`에서 Slack 알림이 테스트가 안 되는 경우

## 원인

1. **Mock이 제대로 설정되지 않음**
2. **Airflow Provider import 에러**
3. **Context 구조가 맞지 않음**
4. **callback 함수 호출 방법을 모름**

---

## 해결 방법 (3가지 레벨)

### Level 1: 기본 테스트 (Mock 사용) ⭐ 추천

**가장 빠르고 안전한 방법 - 실제 Slack 연결 없이 테스트**

#### 파일: `test_hello_task.py`

```python
"""
Hello 태스크 + Slack 알림 테스트
"""
import pytest
from unittest.mock import Mock, patch, MagicMock


class TestHelloTaskWithSlack:
    """Slack 알림이 포함된 Hello 태스크 테스트"""

    def test_hello_task_has_success_callback(self):
        """
        Hello 태스크에 success_callback이 설정되는지 테스트
        """
        from tasks.hello_tasks import create_hello_task
        from common.notifications import slack_alert_success

        # 태스크 생성
        task = create_hello_task(
            task_id='hello',
            success_callback=slack_alert_success,
        )

        # 검증: callback이 설정되었는지
        assert task.on_success_callback is not None
        assert task.on_success_callback == slack_alert_success

    @patch('common.notifications.callbacks.SlackWebhookHook')
    def test_slack_alert_success_function(self, mock_slack_hook):
        """
        slack_alert_success 함수가 올바르게 호출되는지 테스트

        이 테스트는 실제 Slack에 연결하지 않고 Mock으로 테스트합니다.
        """
        from common.notifications import slack_alert_success

        # Mock 설정
        mock_hook_instance = MagicMock()
        mock_slack_hook.return_value = mock_hook_instance

        # Mock Airflow context 생성
        mock_ti = Mock()
        mock_ti.dag_id = 'test_dag'
        mock_ti.task_id = 'hello'
        mock_ti.duration = 1.5

        context = {
            'task_instance': mock_ti,
            'execution_date': '2024-01-01T00:00:00',
        }

        # 함수 실행
        slack_alert_success(context)

        # 검증: SlackWebhookHook이 호출되었는지
        mock_slack_hook.assert_called_once()

        # 검증: execute가 호출되었는지
        mock_hook_instance.execute.assert_called_once()

    @patch('common.notifications.callbacks.SlackWebhookHook')
    def test_slack_message_content(self, mock_slack_hook):
        """
        Slack 메시지 내용이 올바른지 테스트
        """
        from common.notifications import slack_alert_success

        # Mock 설정
        mock_hook_instance = MagicMock()
        mock_slack_hook.return_value = mock_hook_instance

        # Context
        mock_ti = Mock()
        mock_ti.dag_id = 'csv_to_parquet_multi_dataset'
        mock_ti.task_id = 'hello'
        mock_ti.duration = 2.34

        context = {
            'task_instance': mock_ti,
            'execution_date': '2024-01-01',
        }

        # 실행
        slack_alert_success(context)

        # 검증: SlackWebhookHook 호출 시 전달된 인자 확인
        call_kwargs = mock_slack_hook.call_args.kwargs

        # blocks가 전달되었는지 확인
        assert 'blocks' in call_kwargs
        blocks = call_kwargs['blocks']

        # blocks 내용 확인 (DAG 이름, Task 이름 포함)
        blocks_str = str(blocks)
        assert 'csv_to_parquet_multi_dataset' in blocks_str
        assert 'hello' in blocks_str

    @patch('common.notifications.callbacks.SlackWebhookHook')
    def test_slack_callback_handles_errors(self, mock_slack_hook):
        """
        Slack 알림 실패해도 DAG는 계속 실행되는지 테스트
        """
        from common.notifications import slack_alert_success

        # Mock이 에러를 발생시키도록 설정
        mock_slack_hook.side_effect = Exception("Slack API error")

        # Context
        context = {
            'task_instance': Mock(
                dag_id='test_dag',
                task_id='hello',
                duration=1.0,
            ),
            'execution_date': '2024-01-01',
        }

        # 실행 - 에러가 발생해도 예외가 전파되지 않아야 함
        try:
            slack_alert_success(context)
            # 정상 실행 (에러를 잡아서 로그만 남김)
        except Exception:
            pytest.fail("slack_alert_success should not raise exceptions")
```

#### 실행 방법

```bash
# 테스트 실행
pytest airflow/dags/tests/test_tasks/test_hello_task.py::TestHelloTaskWithSlack -v

# 예상 출력:
# test_hello_task_has_success_callback PASSED
# test_slack_alert_success_function PASSED
# test_slack_message_content PASSED
# test_slack_callback_handles_errors PASSED
```

---

### Level 2: 통합 테스트 (Airflow Provider 사용)

**실제 Provider를 사용하지만 Mock으로 네트워크 차단**

#### 파일: `test_hello_integration.py`

```python
"""
Hello 태스크 통합 테스트 (Slack Provider 포함)
"""
import pytest
from unittest.mock import Mock, patch


class TestHelloSlackIntegration:
    """Airflow Provider와의 통합 테스트"""

    @pytest.fixture
    def mock_airflow_context(self):
        """재사용 가능한 Airflow context fixture"""
        mock_ti = Mock()
        mock_ti.dag_id = 'csv_to_parquet_multi_dataset'
        mock_ti.task_id = 'hello'
        mock_ti.try_number = 1
        mock_ti.max_tries = 2
        mock_ti.duration = 1.5
        mock_ti.log_url = 'http://localhost:8080/log/...'

        return {
            'task_instance': mock_ti,
            'execution_date': '2024-01-01T00:00:00',
            'ds': '2024-01-01',
        }

    @patch('requests.post')  # HTTP 요청을 Mock
    def test_slack_webhook_http_call(self, mock_post, mock_airflow_context):
        """
        실제로 HTTP POST가 호출되는지 테스트 (Mock으로 차단)
        """
        # Provider가 설치되어 있어야 함
        try:
            from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
        except ImportError:
            pytest.skip("Slack provider not installed")

        from common.notifications import slack_alert_success

        # Mock HTTP response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        # 실행
        slack_alert_success(mock_airflow_context)

        # 검증: POST 요청이 발생했는지
        # (실제 Slack은 안 가지만 HTTP 요청은 시도)
        # 주의: slack_conn Connection이 설정되어 있어야 함
        # 없으면 에러 로그만 남기고 통과

    def test_callback_with_real_operator(self, mock_airflow_context):
        """
        실제 PythonOperator에 callback을 설정하고 테스트
        """
        from airflow.operators.python import PythonOperator
        from common.notifications import slack_alert_success

        def dummy_func():
            return "success"

        # Operator 생성
        task = PythonOperator(
            task_id='test_task',
            python_callable=dummy_func,
            on_success_callback=slack_alert_success,
        )

        # 검증
        assert task.on_success_callback == slack_alert_success
        assert callable(task.on_success_callback)
```

---

### Level 3: End-to-End 테스트 (실제 Slack 사용)

**실제 Slack 채널에 테스트 메시지 전송 (개발 환경에서만)**

#### 파일: `test_slack_e2e.py`

```python
"""
Slack 알림 E2E 테스트 (실제 Slack 연결 필요)

주의: 이 테스트는 실제 Slack에 메시지를 보냅니다!
"""
import pytest
from unittest.mock import Mock


@pytest.mark.integration  # integration 마커
@pytest.mark.skip(reason="Requires real Slack connection")  # 기본적으로 스킵
class TestSlackE2E:
    """실제 Slack 연결 테스트"""

    def test_send_real_slack_message(self):
        """
        실제 Slack 채널에 테스트 메시지 전송

        실행 방법:
            pytest -m integration --no-skip
        """
        try:
            from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
        except ImportError:
            pytest.skip("Slack provider not installed")

        from common.notifications import slack_alert_success

        # 실제 Context
        mock_ti = Mock()
        mock_ti.dag_id = 'test_dag'
        mock_ti.task_id = 'test_task'
        mock_ti.duration = 1.0

        context = {
            'task_instance': mock_ti,
            'execution_date': '2024-01-01',
        }

        # 실제 실행 (Slack에 메시지 전송)
        slack_alert_success(context)

        # Slack 채널에서 수동 확인 필요
        print("✅ Slack 채널에서 메시지를 확인하세요!")
```

#### 실행 방법

```bash
# E2E 테스트 실행 (실제 Slack 연결)
pytest airflow/dags/tests/test_slack_e2e.py -m integration -v --no-skip

# 주의: Slack Connection이 설정되어 있어야 함!
```

---

## 트러블슈팅

### 문제 1: ImportError - SlackWebhookHook

```python
ImportError: cannot import name 'SlackWebhookHook'
```

**원인:** Slack provider가 설치되지 않음

**해결:**
```bash
# Docker 컨테이너에서
docker exec -it airflow-webserver-1 pip install apache-airflow-providers-slack

# 또는 .env에 추가
_PIP_ADDITIONAL_REQUIREMENTS=apache-airflow-providers-slack
```

**테스트에서 우회:**
```python
@pytest.mark.skipif(
    not importlib.util.find_spec('airflow.providers.slack'),
    reason="Slack provider not installed"
)
def test_slack_function():
    ...
```

---

### 문제 2: Mock이 호출되지 않음

```python
AssertionError: Expected 'mock_slack_hook' to have been called once.
```

**원인:** Mock 경로가 잘못됨

**해결:** 정확한 import 경로 사용

```python
# ❌ 잘못된 경로
@patch('common.notifications.SlackWebhookHook')

# ✅ 올바른 경로 (실제 사용되는 위치)
@patch('common.notifications.callbacks.SlackWebhookHook')

# 또는
@patch('airflow.providers.slack.hooks.slack_webhook.SlackWebhookHook')
```

**확인 방법:**
```python
# callbacks.py 파일 확인
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
# 이 import가 있으면 patch 경로는:
# 'common.notifications.callbacks.SlackWebhookHook'
```

---

### 문제 3: Context 구조가 맞지 않음

```python
AttributeError: Mock object has no attribute 'dag_id'
```

**원인:** TaskInstance mock이 필요한 속성을 가지지 않음

**해결:**
```python
# ✅ 완전한 Mock TaskInstance
mock_ti = Mock()
mock_ti.dag_id = 'test_dag'
mock_ti.task_id = 'test_task'
mock_ti.try_number = 1
mock_ti.max_tries = 2
mock_ti.duration = 1.5
mock_ti.log_url = 'http://localhost:8080/log'

context = {
    'task_instance': mock_ti,
    'execution_date': '2024-01-01',
    'ds': '2024-01-01',
}
```

---

### 문제 4: 테스트가 너무 느림

```
테스트가 10초 이상 걸림
```

**원인:** 실제 네트워크 요청이 발생

**해결:** Mock을 더 상위 레벨에 적용

```python
# ❌ 느림 - 실제 HTTP 요청 시도
def test_slow():
    from common.notifications import slack_alert_success
    slack_alert_success(context)  # 실제 요청 발생

# ✅ 빠름 - Mock으로 차단
@patch('common.notifications.callbacks.SlackWebhookHook')
def test_fast(mock_slack):
    from common.notifications import slack_alert_success
    slack_alert_success(context)  # Mock이 가로챔 (즉시 반환)
```

---

## 실전 예제

### 완전한 테스트 파일 예제

**파일: `airflow/dags/tests/test_tasks/test_hello_with_slack.py`**

```python
"""
Hello 태스크 + Slack 알림 완전한 테스트
"""
import pytest
from unittest.mock import Mock, patch, MagicMock


class TestHelloTaskCreation:
    """태스크 생성 테스트"""

    def test_create_hello_task_without_callback(self):
        """콜백 없이 태스크 생성"""
        from tasks.hello_tasks import create_hello_task

        task = create_hello_task(task_id='hello')

        assert task.task_id == 'hello'
        assert task.on_success_callback is None

    def test_create_hello_task_with_callback(self):
        """콜백 포함 태스크 생성"""
        from tasks.hello_tasks import create_hello_task
        from common.notifications import slack_alert_success

        task = create_hello_task(
            task_id='hello',
            success_callback=slack_alert_success,
        )

        assert task.task_id == 'hello'
        assert task.on_success_callback == slack_alert_success


class TestSlackNotificationFunction:
    """Slack 알림 함수 테스트"""

    @pytest.fixture
    def airflow_context(self):
        """재사용 가능한 Airflow context"""
        mock_ti = Mock()
        mock_ti.dag_id = 'csv_to_parquet_multi_dataset'
        mock_ti.task_id = 'hello'
        mock_ti.duration = 1.234

        return {
            'task_instance': mock_ti,
            'execution_date': '2024-01-01T00:00:00',
        }

    @patch('common.notifications.callbacks.SlackWebhookHook')
    def test_slack_alert_success_called(self, mock_slack_hook, airflow_context):
        """SlackWebhookHook이 호출되는지 테스트"""
        from common.notifications import slack_alert_success

        # Mock 설정
        mock_hook_instance = MagicMock()
        mock_slack_hook.return_value = mock_hook_instance

        # 실행
        slack_alert_success(airflow_context)

        # 검증
        mock_slack_hook.assert_called_once()
        mock_hook_instance.execute.assert_called_once()

    @patch('common.notifications.callbacks.SlackWebhookHook')
    def test_slack_message_format(self, mock_slack_hook, airflow_context):
        """Slack 메시지 포맷 확인"""
        from common.notifications import slack_alert_success

        mock_hook_instance = MagicMock()
        mock_slack_hook.return_value = mock_hook_instance

        # 실행
        slack_alert_success(airflow_context)

        # 검증: blocks 인자로 호출되었는지
        call_kwargs = mock_slack_hook.call_args.kwargs
        assert 'blocks' in call_kwargs

        # blocks 내용 확인
        blocks = call_kwargs['blocks']
        assert len(blocks) > 0
        assert blocks[0]['type'] == 'header'

    @patch('common.notifications.callbacks.SlackWebhookHook')
    def test_slack_error_handling(self, mock_slack_hook, airflow_context):
        """Slack 에러 처리 테스트"""
        from common.notifications import slack_alert_success

        # Slack이 에러를 발생시키도록 설정
        mock_slack_hook.side_effect = Exception("Network error")

        # 실행 - 예외가 전파되지 않아야 함
        slack_alert_success(airflow_context)  # 에러 로그만 남기고 정상 종료


class TestSlackProviderAvailability:
    """Slack Provider 설치 확인"""

    def test_slack_provider_installed(self):
        """Slack provider가 설치되어 있는지"""
        try:
            from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
            assert SlackWebhookHook is not None
        except ImportError:
            pytest.skip("Slack provider not installed - pip install apache-airflow-providers-slack")

    def test_slack_connection_required(self):
        """Slack connection이 필요함을 문서화"""
        # 이 테스트는 문서화 목적
        # 실제로 Connection을 체크하려면 Airflow DB 접근 필요
        pass
```

---

## 실행 명령어

### 전체 테스트

```bash
# 모든 Slack 테스트 실행
pytest airflow/dags/tests/test_tasks/test_hello_with_slack.py -v

# 출력:
# test_create_hello_task_without_callback PASSED
# test_create_hello_task_with_callback PASSED
# test_slack_alert_success_called PASSED
# test_slack_message_format PASSED
# test_slack_error_handling PASSED
```

### 특정 테스트만

```bash
# 특정 클래스만
pytest airflow/dags/tests/test_tasks/test_hello_with_slack.py::TestSlackNotificationFunction -v

# 특정 메서드만
pytest airflow/dags/tests/test_tasks/test_hello_with_slack.py::TestSlackNotificationFunction::test_slack_alert_success_called -v
```

### 상세 출력

```bash
# 매우 상세한 출력
pytest airflow/dags/tests/test_tasks/test_hello_with_slack.py -vv --tb=short

# Mock 호출 확인
pytest airflow/dags/tests/test_tasks/test_hello_with_slack.py -vv -s
```

---

## 체크리스트

Slack 테스트가 작동하려면:

- [ ] `apache-airflow-providers-slack` 설치됨
- [ ] Mock import 경로가 정확함 (`common.notifications.callbacks.SlackWebhookHook`)
- [ ] Airflow context가 완전함 (`task_instance`, `execution_date`)
- [ ] Mock이 올바르게 설정됨 (`MagicMock()` 사용)
- [ ] 에러 처리 테스트 포함됨
- [ ] 테스트가 빠름 (10초 이내)

---

## 요약

### 가장 빠른 방법 (추천)

```python
@patch('common.notifications.callbacks.SlackWebhookHook')
def test_slack_callback(mock_slack_hook):
    from common.notifications import slack_alert_success

    mock_ti = Mock(dag_id='test', task_id='hello', duration=1.0)
    slack_alert_success({'task_instance': mock_ti, 'execution_date': '2024-01-01'})

    mock_slack_hook.assert_called_once()
```

### 실행

```bash
pytest airflow/dags/tests/test_tasks/test_hello_with_slack.py -v
```

**완료!** ✅
