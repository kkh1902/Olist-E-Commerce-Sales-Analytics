# 새로운 태스크 추가 가이드 (TDD 방식)

## 시나리오

**목표:** `hello` 태스크를 추가
- **위치:** Task 0 (prepare_credentials) 다음
- **기능:** 간단한 메시지 출력
- **알림:** 완료 시 Slack 알림

## 전체 프로세스 (TDD)

```
1. 테스트 작성 (Test)
   ↓
2. 태스크 함수 작성 (Code)
   ↓
3. 테스트 실행 (확인)
   ↓
4. DAG에 통합
   ↓
5. DAG 테스트
   ↓
6. 실제 실행
```

---

## Step 1: 테스트 먼저 작성 (TDD)

### 1.1 테스트 파일 생성

**파일:** `airflow/dags/tests/test_tasks/test_hello_task.py`

```python
"""
Hello 태스크 단위 테스트
"""
import pytest
from unittest.mock import Mock, patch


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
```

### 1.2 테스트 실행 (실패 확인)

```bash
# 테스트 실행 - 아직 코드가 없으므로 실패해야 함
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v

# 예상 출력:
# ImportError: cannot import name 'create_hello_task' from 'tasks.hello_tasks'
# ✅ 이게 정상! (TDD의 첫 단계)
```

---

## Step 2: 태스크 함수 작성

### 2.1 태스크 파일 생성

**파일:** `airflow/dags/tasks/hello_tasks.py`

```python
"""
Hello 태스크 관련 함수
"""
import logging
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)


def say_hello(name: str = 'Airflow') -> str:
    """
    간단한 인사 메시지 반환

    Args:
        name: 인사할 이름

    Returns:
        인사 메시지
    """
    message = f'Hello, {name}!'
    logger.info(message)
    return message


def hello_with_context(**context) -> dict:
    """
    Airflow context를 사용하는 Hello 함수

    Args:
        **context: Airflow context

    Returns:
        실행 정보 딕셔너리
    """
    ds = context.get('ds')
    ti = context.get('task_instance')

    logger.info(f"Hello from task: {ti.task_id}")
    logger.info(f"Execution date: {ds}")

    result = {
        'message': f'Hello from {ti.task_id}',
        'execution_date': ds,
        'status': 'success',
    }

    return result


def create_hello_task(
    task_id: str = 'hello',
    name: str = 'Airflow',
) -> PythonOperator:
    """
    Hello 태스크 생성

    Args:
        task_id: 태스크 ID
        name: 인사할 이름

    Returns:
        PythonOperator 태스크
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=say_hello,
        op_kwargs={'name': name},
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
```

### 2.2 테스트 재실행 (통과 확인)

```bash
# 테스트 실행 - 이제 통과해야 함
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v

# 예상 출력:
# test_hello_task.py::TestHelloTask::test_hello_task_creation PASSED
# test_hello_task.py::TestHelloTask::test_hello_function_returns_message PASSED
# test_hello_task.py::TestHelloTask::test_hello_function_logs_message PASSED
# ✅ 모든 테스트 통과!
```

---

## Step 3: Slack 알림 테스트

### 3.1 Slack 알림 테스트 추가

**파일:** `airflow/dags/tests/test_tasks/test_hello_task.py` (추가)

```python
class TestHelloWithNotification:
    """Hello 태스크 + Slack 알림 테스트"""

    @patch('common.notifications.SlackWebhookHook')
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

    @patch('common.notifications.SlackWebhookHook')
    def test_slack_notification_called_on_success(self, mock_slack_hook):
        """실제로 Slack이 호출되는지 테스트"""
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
        mock_slack_hook.assert_called_once()
        mock_slack_hook.return_value.execute.assert_called_once()
```

### 3.2 태스크 함수 업데이트

**파일:** `airflow/dags/tasks/hello_tasks.py` (수정)

```python
def create_hello_task(
    task_id: str = 'hello',
    name: str = 'Airflow',
    success_callback=None,  # ⭐ 추가
) -> PythonOperator:
    """
    Hello 태스크 생성 (Slack 알림 포함)

    Args:
        task_id: 태스크 ID
        name: 인사할 이름
        success_callback: 성공 시 콜백 함수

    Returns:
        PythonOperator 태스크
    """
    return PythonOperator(
        task_id=task_id,
        python_callable=say_hello,
        op_kwargs={'name': name},
        trigger_rule=TriggerRule.ALL_SUCCESS,
        on_success_callback=success_callback,  # ⭐ 추가
    )
```

### 3.3 테스트 실행

```bash
# 전체 테스트 실행
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v

# 성공!
```

---

## Step 4: DAG 구조 테스트

### 4.1 DAG 통합 테스트 작성

**파일:** `airflow/dags/tests/test_dag_with_hello.py`

```python
"""
Hello 태스크가 포함된 DAG 테스트
"""
import pytest
from airflow.models import DagBag


class TestDagWithHello:
    """Hello 태스크가 추가된 DAG 테스트"""

    DAGBAG = DagBag(dag_folder='airflow/dags', include_examples=False)
    DAG_ID = 'csv_to_parquet_multi_dataset'

    def test_hello_task_exists(self):
        """Hello 태스크가 DAG에 존재하는지"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        task_ids = [task.task_id for task in dag.tasks]

        assert 'hello' in task_ids

    def test_hello_task_dependencies(self):
        """Hello 태스크의 의존성 확인"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)

        hello_task = dag.get_task('hello')
        prepare_creds = dag.get_task('prepare_credentials')

        # hello는 prepare_credentials 이후에 실행되어야 함
        assert prepare_creds.task_id in hello_task.upstream_task_ids

    def test_hello_task_has_success_callback(self):
        """Hello 태스크에 성공 콜백이 있는지"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)
        hello_task = dag.get_task('hello')

        assert hello_task.on_success_callback is not None

    def test_task_order(self):
        """태스크 순서 확인: prepare_credentials → hello → start"""
        dag = self.DAGBAG.get_dag(self.DAG_ID)

        prepare_creds = dag.get_task('prepare_credentials')
        hello_task = dag.get_task('hello')
        start = dag.get_task('start')

        # prepare_credentials → hello
        assert hello_task in prepare_creds.downstream_list

        # hello → start
        assert start in hello_task.downstream_list
```

### 4.2 테스트 실행 (실패 확인)

```bash
# DAG 테스트 실행 - 아직 DAG에 추가 안 했으므로 실패
pytest airflow/dags/tests/test_dag_with_hello.py -v

# 예상 출력:
# KeyError: 'hello'  # 태스크가 DAG에 없음
# ✅ 정상! 이제 DAG에 추가할 차례
```

---

## Step 5: DAG에 태스크 추가

### 5.1 DAG 파일 수정

**파일:** `airflow/dags/csv_to_parquet.py`

```python
from tasks.hello_tasks import create_hello_task
from common.notifications import slack_alert_success, smart_alert_failure

# ... (기존 코드)

with DAG(...) as dag:

    # Task 0: Prepare GCP Credentials
    prepare_credentials = create_prepare_credentials_task(...)

    # ⭐ 새로운 태스크: Hello
    hello = create_hello_task(
        task_id='hello',
        name='Ecommerce Pipeline',
        success_callback=slack_alert_success,  # 성공 시 Slack 알림
    )

    # Start marker
    start = EmptyOperator(task_id='start')

    # ... (기존 코드)

    # ⭐ 의존성 정의
    prepare_credentials >> hello >> start

    # 나머지는 기존과 동일
    for group in dataset_task_groups:
        start >> group['transform']
        # ...
```

### 5.2 구조 검증

```bash
# 1. Python import 검증 (1초)
python3 airflow/dags/csv_to_parquet.py

# 2. DAG 구조 테스트 (5초)
pytest airflow/dags/tests/test_dag_with_hello.py -v

# 3. 전체 DAG 테스트 (10초)
pytest airflow/dags/tests/test_dag_integrity.py -v

# 모두 통과!
```

---

## Step 6: 개별 태스크 테스트 (로컬)

### 6.1 Docker에서 태스크 실행

```bash
# Hello 태스크만 실행
docker exec -it airflow-webserver-1 \
    airflow tasks test csv_to_parquet_multi_dataset hello 2024-01-01

# 예상 출력:
# [2024-01-01] {hello_tasks.py:XX} INFO - Hello, Ecommerce Pipeline!
# ✅ 성공!
```

### 6.2 Slack 알림 확인

```bash
# Slack Connection이 설정되어 있어야 함
# 태스크 실행 후 Slack 채널 확인

# Slack에 다음과 같은 메시지가 와야 함:
# ✅ Airflow Task Succeeded
# DAG: csv_to_parquet_multi_dataset
# Task: hello
# ...
```

---

## Step 7: 전체 DAG 테스트

### 7.1 DAG 테스트 모드 실행

```bash
# 전체 DAG 실행 (DB에 기록 안 함)
docker exec -it airflow-webserver-1 \
    airflow dags test csv_to_parquet_multi_dataset 2024-01-01

# 실행 순서 확인:
# 1. prepare_credentials
# 2. hello (⭐ 여기서 Slack 알림!)
# 3. start
# 4. transform_* (병렬)
# ...
```

### 7.2 Makefile 명령어 (편리)

```bash
# Quick test
make quick-test

# DAG test
make dag-test

# 개별 태스크 테스트
make task-test-hello  # 이건 Makefile에 추가 필요
```

---

## Step 8: 실제 실행

### 8.1 Airflow UI에서 실행

1. http://localhost:8080 접속
2. `csv_to_parquet_multi_dataset` DAG 찾기
3. "Trigger DAG" 클릭
4. Graph View에서 실행 확인:
   ```
   prepare_credentials → hello → start → transform_* ...
   ```

### 8.2 CLI에서 실행

```bash
# DAG 트리거
docker exec -it airflow-webserver-1 \
    airflow dags trigger csv_to_parquet_multi_dataset

# 실행 상태 확인
docker exec -it airflow-webserver-1 \
    airflow dags state csv_to_parquet_multi_dataset <execution_date>
```

---

## 전체 프로세스 요약

### 개발 순서 (TDD)

```bash
# 1. 테스트 작성
vim airflow/dags/tests/test_tasks/test_hello_task.py
pytest airflow/dags/tests/test_tasks/test_hello_task.py  # 실패 확인

# 2. 코드 작성
vim airflow/dags/tasks/hello_tasks.py
pytest airflow/dags/tests/test_tasks/test_hello_task.py  # 통과 확인

# 3. DAG 통합 테스트 작성
vim airflow/dags/tests/test_dag_with_hello.py
pytest airflow/dags/tests/test_dag_with_hello.py  # 실패 확인

# 4. DAG 수정
vim airflow/dags/csv_to_parquet.py
pytest airflow/dags/tests/test_dag_with_hello.py  # 통과 확인

# 5. 빠른 검증
python3 airflow/dags/csv_to_parquet.py  # 1초
make quick-test  # 10초

# 6. 개별 태스크 테스트
airflow tasks test csv_to_parquet_multi_dataset hello 2024-01-01  # 30초

# 7. 전체 DAG 테스트
make dag-test  # 2분

# 8. 실제 실행
airflow dags trigger csv_to_parquet_multi_dataset
```

### 시간 비교

| 단계 | TDD 방식 | 기존 방식 (바로 DAG 작성) |
|------|----------|-------------------------|
| 1. 테스트 작성 | 5분 | - |
| 2. 코드 작성 | 5분 | 10분 |
| 3. 검증 | 10초 | 10분 (DAG 실행) |
| 4. 버그 발견 | - | 5분 |
| 5. 수정 | - | 10분 (재실행) |
| **총 시간** | **10분** | **35분** |

**TDD가 70% 빠름!** ⚡

---

## 파일 구조 (최종)

```
airflow/dags/
├── csv_to_parquet.py              # ⭐ DAG 파일 (hello 추가됨)
├── tasks/
│   ├── hello_tasks.py             # ⭐ 새로 생성
│   ├── gcp_tasks.py
│   └── spark_tasks.py
├── tests/
│   ├── test_dag_integrity.py
│   ├── test_dag_with_hello.py     # ⭐ 새로 생성
│   └── test_tasks/
│       ├── test_hello_task.py     # ⭐ 새로 생성
│       ├── test_gcp_tasks.py
│       └── test_spark_tasks.py
└── common/
    └── notifications/
        └── callbacks.py
```

---

## 핵심 원칙

### 1. 테스트 먼저 (Test First)
```python
# ❌ 나쁜 예: 코드부터 작성
def say_hello():
    return "Hello"

# ✅ 좋은 예: 테스트부터 작성
def test_say_hello():
    assert say_hello() == "Hello"
```

### 2. 작은 단위로 (Small Steps)
- 함수 → 태스크 → DAG 순서로
- 각 단계마다 테스트

### 3. 빠른 피드백 (Fast Feedback)
- Unit Test: 10초
- DAG 실행: 10분
- **Unit Test를 먼저!**

### 4. 리팩토링 안전 (Safe Refactoring)
- 테스트가 있으면 안심하고 수정 가능
- 테스트 통과 = 기능 정상

---

## 다음 단계

### Spark 태스크 추가하는 경우

동일한 프로세스:

```bash
# 1. 테스트 작성
vim airflow/dags/tests/test_tasks/test_spark_transform.py

# 2. Spark 함수 작성
vim spark/jobs/transform_new_dataset.py

# 3. 태스크 생성 함수
vim airflow/dags/tasks/spark_tasks.py

# 4. DAG에 추가
vim airflow/dags/csv_to_parquet.py

# 5. 테스트
make quick-test
make dag-test
```

### 복잡한 태스크의 경우

Mock을 더 많이 사용:

```python
@patch('google.cloud.storage.Client')
@patch('pyspark.sql.SparkSession')
def test_spark_transform_with_gcs(mock_spark, mock_gcs):
    # GCS와 Spark를 Mock으로 처리
    # 실제 연결 없이 로직만 테스트
    ...
```

---

## 체크리스트

### 새 태스크 추가 시

- [ ] 테스트 파일 생성 (`test_xxx_task.py`)
- [ ] 테스트 작성 (실패 확인)
- [ ] 태스크 함수 작성 (`xxx_tasks.py`)
- [ ] 테스트 통과 확인
- [ ] Slack 알림 테스트 추가
- [ ] DAG 통합 테스트 작성
- [ ] DAG에 태스크 추가
- [ ] `make quick-test` 통과
- [ ] 개별 태스크 테스트 (`airflow tasks test`)
- [ ] 전체 DAG 테스트 (`make dag-test`)
- [ ] 실제 실행 및 Slack 확인

---

이 프로세스를 따르면 **안전하고 빠르게** 새로운 태스크를 추가할 수 있습니다! 🚀
