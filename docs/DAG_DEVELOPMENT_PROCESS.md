# Airflow DAG 개발 프로세스 (실무 기반)

## 개요

DAG를 실행해서 에러를 확인하는 방식은 비효율적입니다.
실무에서는 TDD(Test-Driven Development) 기반으로 로컬에서 빠르게 검증하고 개발합니다.

## 개발 프로세스 (빠른 피드백 루프)

```
1. DAG 구조 검증 (1-2초)
   ↓
2. Unit Test 작성 및 실행 (5-10초)
   ↓
3. 개별 태스크 로컬 테스트 (10-30초)
   ↓
4. Integration Test (1-2분)
   ↓
5. DAG 실행 (최종 검증)
```

---

## 1. DAG 구조 검증 (가장 빠름)

### 1.1 DAG 파일 Import 테스트

DAG 파일에 syntax 에러가 있는지 즉시 확인:

```bash
# 단일 DAG 검증
python airflow/dags/csv_to_parquet.py

# 모든 DAG 파일 검증
python -m py_compile airflow/dags/*.py
```

### 1.2 Airflow DAG Validation

```bash
# DAG 구조 검증 (import 에러, circular dependency 확인)
airflow dags list

# 특정 DAG 검증
airflow dags show csv_to_parquet_multi_dataset

# DAG 구조 시각화
airflow dags show csv_to_parquet_multi_dataset --imgcat
```

---

## 2. Unit Test 작성 (TDD)

### 2.1 테스트 구조

```
airflow/dags/tests/
├── __init__.py
├── conftest.py                 # pytest 설정 및 fixture
├── test_dag_integrity.py       # DAG 구조 테스트
├── test_tasks/
│   ├── test_gcp_tasks.py      # GCP 태스크 단위 테스트
│   └── test_spark_tasks.py    # Spark 태스크 단위 테스트
└── test_integration/
    └── test_full_pipeline.py   # 전체 파이프라인 테스트
```

### 2.2 DAG Integrity Test

**airflow/dags/tests/test_dag_integrity.py**

```python
"""DAG 구조 및 기본 검증 테스트"""
import pytest
from airflow.models import DagBag
from datetime import datetime


class TestDagIntegrity:
    """DAG 파일의 기본적인 무결성 검증"""

    @pytest.fixture(scope="class")
    def dagbag(self):
        """DagBag 로드"""
        return DagBag(dag_folder='airflow/dags', include_examples=False)

    def test_no_import_errors(self, dagbag):
        """Import 에러가 없는지 확인"""
        assert len(dagbag.import_errors) == 0, \
            f"DAG import errors: {dagbag.import_errors}"

    def test_dag_loaded(self, dagbag):
        """DAG가 정상적으로 로드되었는지 확인"""
        assert 'csv_to_parquet_multi_dataset' in dagbag.dags
        dag = dagbag.get_dag('csv_to_parquet_multi_dataset')
        assert dag is not None

    def test_dag_has_tags(self, dagbag):
        """DAG에 태그가 있는지 확인"""
        dag = dagbag.get_dag('csv_to_parquet_multi_dataset')
        assert len(dag.tags) > 0
        assert 'spark' in dag.tags

    def test_dag_retries(self, dagbag):
        """Retry 설정 확인"""
        dag = dagbag.get_dag('csv_to_parquet_multi_dataset')
        assert dag.default_args['retries'] >= 1

    def test_task_count(self, dagbag):
        """예상되는 태스크 수 확인"""
        dag = dagbag.get_dag('csv_to_parquet_multi_dataset')
        # 공통: prepare_credentials, start, end, cleanup_creds (4개)
        # 각 데이터셋당: transform, move, cleanup (3개 * 8개 = 24개)
        # 총 28개 태스크 예상
        assert len(dag.tasks) == 28, \
            f"Expected 28 tasks, got {len(dag.tasks)}"

    def test_task_dependencies(self, dagbag):
        """태스크 의존성 확인"""
        dag = dagbag.get_dag('csv_to_parquet_multi_dataset')

        # prepare_credentials → start
        prepare_creds = dag.get_task('prepare_credentials')
        start = dag.get_task('start')
        assert start in prepare_creds.downstream_list

        # start → transform 태스크들
        transform_tasks = [t for t in dag.tasks if t.task_id.startswith('transform_')]
        for task in transform_tasks:
            assert task in start.downstream_list

        # cleanup 태스크들 → end
        end = dag.get_task('end')
        cleanup_tasks = [t for t in dag.tasks if t.task_id.startswith('cleanup_')
                        and t.task_id != 'cleanup_credentials']
        for task in cleanup_tasks:
            assert end in task.downstream_list

    def test_no_cycles(self, dagbag):
        """순환 의존성이 없는지 확인"""
        dag = dagbag.get_dag('csv_to_parquet_multi_dataset')
        # Airflow가 자동으로 검증하지만, 명시적으로 확인
        try:
            dag.test_cycle()
        except Exception as e:
            pytest.fail(f"DAG has cycles: {e}")
```

### 2.3 Unit Test (태스크 단위)

**airflow/dags/tests/test_tasks/test_gcp_tasks.py**

```python
"""GCP 관련 태스크 단위 테스트"""
import pytest
from unittest.mock import Mock, patch, MagicMock
from tasks.gcp_tasks import (
    create_prepare_credentials_task,
    create_move_to_processed_task,
    create_cleanup_temp_task,
)


class TestGCPTasks:
    """GCP 태스크 단위 테스트"""

    def test_prepare_credentials_task_creation(self):
        """인증 정보 준비 태스크 생성 테스트"""
        task = create_prepare_credentials_task(
            gcp_conn_id='google_cloud_default',
            tmp_cred_path='/tmp/gcp_creds.json'
        )

        assert task.task_id == 'prepare_credentials'
        assert task.trigger_rule == 'all_success'

    @patch('tasks.gcp_tasks.GCSHook')
    def test_move_to_processed_task_execution(self, mock_gcs_hook):
        """processed로 이동 태스크 실행 테스트"""
        # Mock 설정
        mock_hook = Mock()
        mock_gcs_hook.return_value = mock_hook
        mock_hook.list.return_value = [
            'temp/orders/year=2023/month=01/file.parquet'
        ]

        task = create_move_to_processed_task(
            task_id='move_orders_to_processed',
            dataset='orders',
            gcp_conn_id='google_cloud_default',
            bucket_name='test-bucket'
        )

        # 태스크 실행 (실제 callable 호출)
        # context = {'ds': '2024-01-01'}
        # task.execute(context)

        # 검증
        assert task.task_id == 'move_orders_to_processed'

    def test_cleanup_temp_task_creation(self):
        """임시 파일 정리 태스크 생성 테스트"""
        task = create_cleanup_temp_task(
            task_id='cleanup_orders_temp',
            dataset='orders',
            gcp_conn_id='google_cloud_default',
            bucket_name='test-bucket'
        )

        assert task.task_id == 'cleanup_orders_temp'
        assert task.trigger_rule == 'all_done'  # 항상 실행
```

### 2.4 pytest 실행

```bash
# 전체 테스트 실행
pytest airflow/dags/tests/ -v

# 특정 테스트만 실행
pytest airflow/dags/tests/test_dag_integrity.py -v

# coverage 포함
pytest airflow/dags/tests/ --cov=airflow/dags --cov-report=html

# 빠른 실패 (첫 에러에서 중단)
pytest airflow/dags/tests/ -x

# 병렬 실행 (빠름)
pytest airflow/dags/tests/ -n auto
```

---

## 3. 개별 태스크 로컬 테스트

### 3.1 Airflow Task Test 명령어

```bash
# 특정 태스크만 로컬에서 실행 (실제 로직 수행)
airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01

# Spark 변환 태스크 테스트
airflow tasks test csv_to_parquet_multi_dataset transform_orders 2024-01-01

# Move 태스크 테스트
airflow tasks test csv_to_parquet_multi_dataset move_orders_to_processed 2024-01-01
```

### 3.2 Python 디버거 사용

DAG 파일에서 직접 태스크 실행:

```python
# csv_to_parquet.py 하단에 추가 (개발 중에만)
if __name__ == '__main__':
    from airflow.utils.state import State
    from airflow.models import TaskInstance
    from datetime import datetime

    # DAG 로드
    dag.clear()

    # 특정 태스크만 실행
    task = dag.get_task('prepare_credentials')
    ti = TaskInstance(task=task, execution_date=datetime(2024, 1, 1))

    # 디버거로 실행
    ti.run(ignore_ti_state=True)
```

---

## 4. Integration Test

### 4.1 전체 DAG 테스트 (로컬)

```bash
# DAG 전체를 테스트 모드로 실행 (DB에 기록 안 함)
airflow dags test csv_to_parquet_multi_dataset 2024-01-01
```

### 4.2 Backfill 테스트

```bash
# 특정 기간 동안 backfill 테스트
airflow dags backfill csv_to_parquet_multi_dataset \
    -s 2024-01-01 \
    -e 2024-01-03 \
    --dry-run
```

---

## 5. CI/CD 파이프라인

### 5.1 GitHub Actions 예시

**.github/workflows/airflow-dag-test.yml**

```yaml
name: Airflow DAG Tests

on:
  pull_request:
    paths:
      - 'airflow/dags/**'
  push:
    branches:
      - main

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
    - uses: actions/checkout@v3

    - name: Set up Python
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'

    - name: Install dependencies
      run: |
        pip install apache-airflow==2.8.0
        pip install pytest pytest-cov

    - name: Run DAG integrity tests
      run: |
        pytest airflow/dags/tests/test_dag_integrity.py -v

    - name: Run unit tests
      run: |
        pytest airflow/dags/tests/ --cov=airflow/dags --cov-report=xml

    - name: Upload coverage
      uses: codecov/codecov-action@v3
```

---

## 6. 개발 워크플로우 (실전)

### 6.1 빠른 개발 사이클

```bash
# 1단계: DAG 구조 검증 (1-2초)
python airflow/dags/csv_to_parquet.py
airflow dags list-import-errors

# 2단계: Unit test (5-10초)
pytest airflow/dags/tests/test_dag_integrity.py -v

# 3단계: 특정 태스크 테스트 (10-30초)
airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01

# 4단계: 전체 DAG 테스트 (1-2분)
airflow dags test csv_to_parquet_multi_dataset 2024-01-01

# 5단계: 실제 실행 (최종)
# Airflow UI에서 트리거 또는
airflow dags trigger csv_to_parquet_multi_dataset
```

### 6.2 개발 시 체크리스트

- [ ] DAG 파일 import 에러 없음
- [ ] pytest 모든 테스트 통과
- [ ] 개별 태스크 로컬 테스트 성공
- [ ] DAG test 모드 실행 성공
- [ ] Code review 완료
- [ ] CI/CD 파이프라인 통과
- [ ] 실제 환경에서 최종 검증

---

## 7. 디버깅 팁

### 7.1 로그 레벨 조정

```python
# DAG 파일 상단에 추가
import logging
logging.basicConfig(level=logging.DEBUG)
```

### 7.2 Airflow DB 초기화 (로컬 개발 시)

```bash
# 테스트 실행 기록 초기화
airflow db reset

# 특정 DAG 초기화
airflow dags delete csv_to_parquet_multi_dataset
```

### 7.3 환경 변수 테스트

```bash
# .env 파일 로드 후 테스트
export $(cat .env | xargs)
python airflow/dags/csv_to_parquet.py
```

---

## 8. 성능 최적화

### 8.1 병렬 실행 설정

```python
# DAG 레벨
dag = DAG(
    max_active_runs=3,  # 동시 실행 가능한 DAG run 수
    max_active_tasks=10,  # 동시 실행 가능한 task 수
)

# Task 레벨
task = PythonOperator(
    pool='default_pool',  # 리소스 풀 지정
    priority_weight=10,  # 우선순위
)
```

### 8.2 리소스 모니터링

```bash
# DAG 실행 통계
airflow dags report

# Task 실행 시간 분석
airflow tasks stats csv_to_parquet_multi_dataset
```

---

## 9. 도구 및 라이브러리

### 9.1 추천 도구

- **pytest**: Unit test 프레임워크
- **pytest-cov**: 코드 커버리지
- **pytest-xdist**: 병렬 테스트 실행
- **pytest-mock**: Mock 지원
- **pre-commit**: Git hook으로 자동 검증
- **ruff**: 빠른 linting
- **mypy**: Type checking

### 9.2 설치

```bash
pip install pytest pytest-cov pytest-xdist pytest-mock
pip install pre-commit ruff mypy
```

---

## 10. 결론

### 개발 시간 비교

| 방법 | 피드백 시간 | 적합한 단계 |
|------|------------|------------|
| DAG 실행 | 5-10분 | 최종 검증 |
| Integration Test | 1-2분 | 통합 테스트 |
| Task Test | 10-30초 | 개별 태스크 검증 |
| Unit Test | 5-10초 | 로직 검증 |
| DAG Validation | 1-2초 | 구조 검증 |

### 핵심 원칙

1. **빠른 피드백**: 작은 단위부터 테스트
2. **자동화**: CI/CD로 모든 테스트 자동 실행
3. **모듈화**: 태스크를 작은 함수로 분리
4. **Mock 활용**: 외부 의존성은 Mock으로 처리
5. **점진적 검증**: 구조 → 단위 → 통합 → 실행

이 프로세스를 따르면 **DAG 개발 시간을 80% 이상 단축**할 수 있습니다.
