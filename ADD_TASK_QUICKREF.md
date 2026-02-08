# 새 태스크 추가 빠른 참조 (TDD)

## 🎯 시나리오: `hello` 태스크 추가

**목표:** Task 0 다음에 hello 태스크 추가 → 성공 시 Slack 알림

---

## ⚡ 빠른 체크리스트

```bash
☐ 1. 테스트 작성        (5분)
☐ 2. 함수 작성          (5분)
☐ 3. 테스트 통과        (10초)
☐ 4. DAG 추가           (2분)
☐ 5. 검증               (1분)
☐ 6. 실행               (10분)
```

---

## 📝 단계별 명령어

### 1️⃣ 테스트 작성 (실패 확인)

```bash
# 파일 생성
vim airflow/dags/tests/test_tasks/test_hello_task.py
```

```python
# 기본 구조
class TestHelloTask:
    def test_hello_task_creation(self):
        from tasks.hello_tasks import create_hello_task
        task = create_hello_task(task_id='hello')
        assert task.task_id == 'hello'

    def test_hello_function_returns_message(self):
        from tasks.hello_tasks import say_hello
        result = say_hello(name='World')
        assert result == 'Hello, World!'
```

```bash
# 실행 - 실패해야 정상!
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v
# ImportError: cannot import... ✅ 예상된 실패!
```

---

### 2️⃣ 함수 작성 (테스트 통과)

```bash
# 파일 생성
vim airflow/dags/tasks/hello_tasks.py
```

```python
# 기본 구조
from airflow.operators.python import PythonOperator

def say_hello(name: str = 'Airflow') -> str:
    return f'Hello, {name}!'

def create_hello_task(task_id='hello', success_callback=None):
    return PythonOperator(
        task_id=task_id,
        python_callable=say_hello,
        on_success_callback=success_callback,
    )
```

```bash
# 실행 - 통과해야 함!
pytest airflow/dags/tests/test_tasks/test_hello_task.py -v
# ✅ 모두 PASSED!
```

---

### 3️⃣ DAG 통합 테스트

```bash
# 파일 생성
vim airflow/dags/tests/test_dag_with_hello.py
```

```python
# DAG에 hello가 있는지 확인
class TestDagWithHello:
    def test_hello_task_exists(self):
        dag = DagBag().get_dag('csv_to_parquet_multi_dataset')
        assert 'hello' in [t.task_id for t in dag.tasks]

    def test_hello_after_prepare_credentials(self):
        dag = DagBag().get_dag('csv_to_parquet_multi_dataset')
        hello = dag.get_task('hello')
        assert 'prepare_credentials' in hello.upstream_task_ids
```

```bash
# 실행 - 실패해야 정상!
pytest airflow/dags/tests/test_dag_with_hello.py -v
# KeyError: 'hello' ✅ 아직 DAG에 없음!
```

---

### 4️⃣ DAG에 추가

```bash
# DAG 파일 수정
vim airflow/dags/csv_to_parquet.py
```

```python
# Import 추가
from tasks.hello_tasks import create_hello_task
from common.notifications import slack_alert_success

# DAG 안에 추가
with DAG(...) as dag:
    prepare_credentials = create_prepare_credentials_task(...)

    # ⭐ Hello 태스크 추가
    hello = create_hello_task(
        task_id='hello',
        success_callback=slack_alert_success,
    )

    start = EmptyOperator(task_id='start')

    # ⭐ 의존성 정의
    prepare_credentials >> hello >> start

    # 나머지 동일...
```

---

### 5️⃣ 빠른 검증 (1분)

```bash
# 1. 구조 검증 (1초)
python3 airflow/dags/csv_to_parquet.py

# 2. Unit Test (10초)
make quick-test

# 3. DAG 테스트 (10초)
pytest airflow/dags/tests/test_dag_with_hello.py -v

# ✅ 모두 통과!
```

---

### 6️⃣ 개별 태스크 테스트 (Docker)

```bash
# Hello 태스크만 실행
docker exec -it airflow-webserver-1 \
    airflow tasks test csv_to_parquet_multi_dataset hello 2024-01-01

# 출력:
# INFO - Hello, Airflow!
# ✅ 성공!

# Slack 채널에서 알림 확인
# ✅ Airflow Task Succeeded
# DAG: csv_to_parquet_multi_dataset
# Task: hello
```

---

### 7️⃣ 전체 DAG 실행

```bash
# 테스트 모드 (DB 기록 안 함)
docker exec -it airflow-webserver-1 \
    airflow dags test csv_to_parquet_multi_dataset 2024-01-01

# 또는 실제 실행
docker exec -it airflow-webserver-1 \
    airflow dags trigger csv_to_parquet_multi_dataset

# Airflow UI 확인: http://localhost:8080
# Graph View:
# prepare_credentials → hello → start → transform_* ...
```

---

## 🔥 핵심 포인트

### TDD 순서
```
테스트 작성 → 실패 확인 → 코드 작성 → 통과 확인 → DAG 추가
```

### 시간 절약
```
TDD:     10분 (안전함)
기존 방식: 35분 (에러 많음)
```

### 검증 레벨
```
1. python csv_to_parquet.py     (1초)   - 구조 검증
2. pytest test_hello_task.py    (10초)  - 함수 테스트
3. make quick-test              (10초)  - 전체 Unit
4. airflow tasks test           (30초)  - 개별 태스크
5. airflow dags test            (2분)   - 전체 DAG
```

---

## 📁 파일 위치

```
airflow/dags/
├── csv_to_parquet.py                    # DAG (여기에 추가)
├── tasks/
│   └── hello_tasks.py                   # ⭐ 새로 만들기
└── tests/
    ├── test_dag_with_hello.py           # ⭐ 새로 만들기
    └── test_tasks/
        └── test_hello_task.py           # ⭐ 새로 만들기
```

---

## 🎨 템플릿 코드

### 테스트 템플릿

```python
# airflow/dags/tests/test_tasks/test_YOUR_TASK.py
import pytest
from unittest.mock import Mock, patch

class TestYourTask:
    def test_task_creation(self):
        from tasks.your_tasks import create_your_task
        task = create_your_task(task_id='your_task')
        assert task.task_id == 'your_task'

    def test_function_logic(self):
        from tasks.your_tasks import your_function
        result = your_function()
        assert result is not None
```

### 태스크 템플릿

```python
# airflow/dags/tasks/your_tasks.py
from airflow.operators.python import PythonOperator
import logging

logger = logging.getLogger(__name__)

def your_function(**context):
    """메인 로직"""
    logger.info("Executing your function")
    return {'status': 'success'}

def create_your_task(
    task_id='your_task',
    success_callback=None,
    failure_callback=None,
):
    """태스크 생성"""
    return PythonOperator(
        task_id=task_id,
        python_callable=your_function,
        on_success_callback=success_callback,
        on_failure_callback=failure_callback,
    )
```

### DAG 통합 템플릿

```python
# airflow/dags/csv_to_parquet.py
from tasks.your_tasks import create_your_task
from common.notifications import slack_alert_success, smart_alert_failure

with DAG(...) as dag:
    # 기존 태스크
    previous_task = ...

    # 새 태스크
    your_task = create_your_task(
        task_id='your_task',
        success_callback=slack_alert_success,
        failure_callback=smart_alert_failure,
    )

    next_task = ...

    # 의존성
    previous_task >> your_task >> next_task
```

---

## 🚨 자주 하는 실수

### ❌ 바로 DAG에 코딩
```python
# 나쁜 예: 테스트 없이 바로 DAG 수정
with DAG(...) as dag:
    hello = PythonOperator(
        task_id='hello',
        python_callable=lambda: print('Hello'),  # 인라인 작성
    )
```

**문제점:**
- 테스트 불가능
- 재사용 불가능
- 디버깅 어려움

### ✅ 함수로 분리 + 테스트
```python
# tasks/hello_tasks.py
def say_hello():
    print('Hello')
    return 'success'

# tests/test_hello_task.py
def test_say_hello():
    result = say_hello()
    assert result == 'success'

# DAG에서 사용
hello = PythonOperator(
    task_id='hello',
    python_callable=say_hello,
)
```

---

## 🔧 트러블슈팅

### Import Error
```bash
# 캐시 삭제
find airflow/dags -name "__pycache__" -exec rm -rf {} +

# 재시작
docker-compose restart
```

### 테스트 실패
```bash
# 상세 출력
pytest -vv --tb=short

# 특정 테스트만
pytest test_file.py::TestClass::test_method -v
```

### Slack 알림 안 옴
```bash
# Connection 확인
docker exec -it airflow-webserver-1 airflow connections get slack_conn

# Provider 확인
docker exec -it airflow-webserver-1 pip show apache-airflow-providers-slack
```

---

## 📚 참고 문서

- **[전체 가이드](./docs/ADD_NEW_TASK_GUIDE.md)** - 상세 설명
- **[DAG 개발 프로세스](./docs/DAG_DEVELOPMENT_PROCESS.md)** - TDD 전체 프로세스
- **[테스트 가이드](./docs/QUICK_START_TESTING.md)** - 테스트 명령어

---

## ⏱️ 시간 비교

| 작업 | 기존 방식 | TDD 방식 |
|------|----------|----------|
| 개발 | 10분 | 10분 |
| 디버깅 | 25분 | 0분 |
| **총 시간** | **35분** | **10분** |

**TDD가 3배 빠름!** 🚀

---

**이제 바로 시작하세요!**

```bash
# 1. 테스트 파일 생성
vim airflow/dags/tests/test_tasks/test_hello_task.py

# 2. 함수 파일 생성
vim airflow/dags/tasks/hello_tasks.py

# 3. 검증
make quick-test

# Done! ✅
```
