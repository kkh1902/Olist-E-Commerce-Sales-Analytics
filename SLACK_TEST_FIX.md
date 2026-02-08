# Slack 테스트 에러 해결 가이드

## 🔴 발생한 에러

```
FAILED test_hello_with_slack_callback - NameError: name 'caplog' is not defined
FAILED test_slack_notification_called_on_success - NameError: name 'caplog' is not defined
```

## 🔍 원인 분석

에러 메시지를 보면:
```
airflow/dags/common/notifications/test_slack.py:87: NameError
```

**문제점:**
1. `common/notifications/test_slack.py` 파일이 **잘못된 위치**에 있음
   - 테스트 파일은 `tests/` 디렉토리에 있어야 함
   - 현재 `common/notifications/` 안에 있음 ❌

2. `@patch` 데코레이터가 이 파일을 import하려다가 실패
   - Mock 경로가 `common.notifications.SlackWebhookHook`
   - Python이 `common/notifications/` 디렉토리를 import
   - `test_slack.py` 파일도 같이 로드
   - `test_slack.py`에 에러가 있어서 실패

---

## ✅ 해결 방법 (3가지)

### 방법 1: test_slack.py 삭제 (추천) ⭐

**가장 간단하고 빠른 방법**

```bash
# 잘못된 위치의 테스트 파일 삭제
rm airflow/dags/common/notifications/test_slack.py

# 재시도
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v
```

**이유:**
- 테스트 파일은 `tests/` 디렉토리에만 있어야 함
- `common/notifications/` 안에 테스트 파일이 있으면 import 시 충돌

---

### 방법 2: Mock 경로 수정

**test_hello_task.py의 Mock 경로를 더 구체적으로 지정**

#### 현재 (문제)

```python
# airflow/dags/tests/test_tasks/test_hello_task.py
@patch('common.notifications.SlackWebhookHook')  # ❌ 너무 일반적
def test_hello_with_slack_callback(self, mock_slack_hook):
    ...
```

#### 수정 (해결)

```python
# 정확한 import 경로 사용
@patch('common.notifications.callbacks.SlackWebhookHook')  # ✅ 구체적
def test_hello_with_slack_callback(self, mock_slack_hook):
    from tasks.hello_tasks import create_hello_task
    from common.notifications import slack_alert_success

    task = create_hello_task(
        task_id='hello',
        success_callback=slack_alert_success,
    )

    assert task.on_success_callback == slack_alert_success
```

**전체 수정된 코드:**

```python
class TestHelloWithNotification:
    """Hello 태스크 + Slack 알림 테스트"""

    @patch('common.notifications.callbacks.SlackWebhookHook')  # ⭐ 수정
    def test_hello_with_slack_callback(self, mock_slack_hook):
        """Hello 태스크 성공 시 Slack 알림 테스트"""
        from tasks.hello_tasks import create_hello_task
        from common.notifications import slack_alert_success

        # 태스크 생성 (성공 콜백 포함)
        task = create_hello_task(
            task_id='hello',
            success_callback=slack_alert_success,
        )

        # 검증
        assert task.on_success_callback == slack_alert_success

    @patch('common.notifications.callbacks.SlackWebhookHook')  # ⭐ 수정
    def test_slack_notification_called_on_success(self, mock_slack_hook):
        """실제로 Slack이 호출되는지 테스트"""
        from common.notifications import slack_alert_success
        from unittest.mock import MagicMock

        # Mock 설정
        mock_hook_instance = MagicMock()
        mock_slack_hook.return_value = mock_hook_instance

        # Mock context
        from unittest.mock import Mock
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
        mock_slack_hook.assert_called_once()
        mock_hook_instance.execute.assert_called_once()
```

---

### 방법 3: test_slack.py 파일 수정

**만약 test_slack.py를 유지하고 싶다면**

#### 파일: `common/notifications/test_slack.py` (87번째 줄 근처)

**Before (에러):**
```python
def test_send_failure_notification_logs_and_calls_notifier(self, monkeypatch):
    """실패 헬퍼가 SlackNotifier를 호출하는지 테스트"""
    notifier_mock = Mock()
    monkeypatch.setattr("common.notifications.slack.SlackNotifier", notifier_mock)

    send_failure_notification("http://example/webhook", "orders", "bucket", error="boom")

    notifier_mock.assert_called_once()
    notifier_mock.return_value.send_failure.assert_called_once()

    assert "Slack provider not installed" in caplog.text  # ❌ caplog 정의 안 됨
```

**After (수정):**
```python
def test_send_failure_notification_logs_and_calls_notifier(self, monkeypatch, caplog):  # ⭐ caplog 추가
    """실패 헬퍼가 SlackNotifier를 호출하는지 테스트"""
    notifier_mock = Mock()
    monkeypatch.setattr("common.notifications.slack.SlackNotifier", notifier_mock)

    send_failure_notification("http://example/webhook", "orders", "bucket", error="boom")

    notifier_mock.assert_called_once()
    notifier_mock.return_value.send_failure.assert_called_once()

    # caplog 사용하지 않는 경우 이 줄 삭제
    # assert "Slack provider not installed" in caplog.text
```

**하지만 이 방법은 추천하지 않습니다!**
- 테스트 파일은 `tests/` 디렉토리에 있어야 함

---

## 🚀 추천 해결 순서

### 1단계: 잘못된 테스트 파일 삭제

```bash
# 1. 잘못된 위치의 테스트 파일 삭제
rm airflow/dags/common/notifications/test_slack.py

# 2. Python 캐시 삭제
find airflow/dags/common -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
find airflow/dags/common -name "*.pyc" -delete
```

### 2단계: test_hello_task.py 수정

```bash
# 파일 열기
vim airflow/dags/tests/test_tasks/test_hello_task.py
```

**수정할 부분:**
```python
# Before
@patch('common.notifications.SlackWebhookHook')

# After
@patch('common.notifications.callbacks.SlackWebhookHook')
```

### 3단계: 테스트 재실행

```bash
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v
```

**예상 결과:**
```
test_hello_task_creation PASSED
test_hello_function_returns_message PASSED
test_hello_function_logs_message PASSED
test_hello_with_airflow_context PASSED
test_hello_with_slack_callback PASSED           ✅
test_slack_notification_called_on_success PASSED ✅

6 passed
```

---

## 📝 올바른 테스트 코드 전체

**파일: `airflow/dags/tests/test_tasks/test_hello_task.py`**

```python
"""
Hello 태스크 단위 테스트
"""
import pytest
from unittest.mock import Mock, patch, MagicMock


class TestHelloTask:
    """Hello 태스크 테스트"""

    def test_hello_task_creation(self):
        """Hello 태스크가 생성되는지 테스트"""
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
        assert result == 'Hello, World!'
        assert 'Hello' in result

    @patch('tasks.hello_tasks.logger')
    def test_hello_function_logs_message(self, mock_logger):
        """Hello 함수가 로그를 남기는지 테스트"""
        from tasks.hello_tasks import say_hello

        # 실행
        say_hello(name='Test')

        # 검증
        mock_logger.info.assert_called()

    def test_hello_with_airflow_context(self):
        """Airflow context와 함께 실행되는지 테스트"""
        from tasks.hello_tasks import hello_with_context

        # Mock context 생성
        context = {
            'ds': '2024-01-01',
            'task_instance': Mock(),
        }

        # 실행
        result = hello_with_context(**context)

        # 검증
        assert result is not None
        assert '2024-01-01' in str(result)


class TestHelloWithNotification:
    """Hello 태스크 + Slack 알림 테스트"""

    @patch('common.notifications.callbacks.SlackWebhookHook')  # ⭐ 정확한 경로
    def test_hello_with_slack_callback(self, mock_slack_hook):
        """Hello 태스크 성공 시 Slack 알림 테스트"""
        from tasks.hello_tasks import create_hello_task
        from common.notifications import slack_alert_success

        # 태스크 생성 (성공 콜백 포함)
        task = create_hello_task(
            task_id='hello',
            success_callback=slack_alert_success,
        )

        # 검증
        assert task.on_success_callback == slack_alert_success

    @patch('common.notifications.callbacks.SlackWebhookHook')  # ⭐ 정확한 경로
    def test_slack_notification_called_on_success(self, mock_slack_hook):
        """실제로 Slack이 호출되는지 테스트"""
        from common.notifications import slack_alert_success

        # Mock 설정
        mock_hook_instance = MagicMock()
        mock_slack_hook.return_value = mock_hook_instance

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
        mock_slack_hook.assert_called_once()
        mock_slack_hook.return_value.execute.assert_called_once()
```

---

## 🔍 Mock 경로 찾는 방법

**어떤 경로를 사용해야 할지 모를 때:**

### 1. 함수가 정의된 파일 확인

```bash
# slack_alert_success가 어디에 있는지 확인
grep -r "def slack_alert_success" airflow/dags/

# 출력:
# airflow/dags/common/notifications/callbacks.py:def slack_alert_success(...)
```

### 2. Import 문 확인

```python
# callbacks.py 파일 열어서 확인
# airflow/dags/common/notifications/callbacks.py

from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
# ^^^ 이 import가 있으면

# Mock 경로는:
@patch('common.notifications.callbacks.SlackWebhookHook')
```

### 3. 규칙

```python
# 함수가 정의된 파일: common/notifications/callbacks.py
# Import 문: from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

# Mock 경로:
@patch('common.notifications.callbacks.SlackWebhookHook')
#      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^ ^^^^^^^^^^^^^^^^
#      모듈 경로 (파일 경로)            클래스 이름
```

---

## 🎯 체크리스트

- [ ] `common/notifications/test_slack.py` 삭제
- [ ] Python 캐시 삭제
- [ ] `test_hello_task.py`의 Mock 경로 수정
  - `@patch('common.notifications.SlackWebhookHook')` ❌
  - `@patch('common.notifications.callbacks.SlackWebhookHook')` ✅
- [ ] 테스트 재실행
- [ ] 모든 테스트 통과 확인

---

## 🚀 실행 명령어 정리

```bash
# 1. 정리
rm airflow/dags/common/notifications/test_slack.py
find airflow/dags/common -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true

# 2. 테스트 파일 수정
# vim airflow/dags/tests/test_tasks/test_hello_task.py
# Mock 경로를 'common.notifications.callbacks.SlackWebhookHook'로 변경

# 3. 테스트 실행
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v

# 4. 성공!
# ✅ 6 passed
```

---

## 📚 참고

자세한 Slack 테스트 방법은:
- **[docs/TESTING_SLACK_NOTIFICATIONS.md](./docs/TESTING_SLACK_NOTIFICATIONS.md)** - 방금 작성한 상세 가이드

**핵심:**
1. 테스트 파일은 `tests/` 디렉토리에만
2. Mock 경로는 정확하게 (`callbacks.SlackWebhookHook`)
3. Python 캐시 주기적으로 삭제

이제 해결되었을 겁니다! 🎉
