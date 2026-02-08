# Airflow DAG 테스트

이 디렉토리는 Airflow DAG의 단위 테스트 및 통합 테스트를 포함합니다.

## 테스트 구조

```
tests/
├── conftest.py                 # pytest 설정 및 fixture
├── test_dag_integrity.py       # DAG 구조 테스트
├── test_tasks/                 # 태스크 단위 테스트
│   ├── __init__.py
│   └── test_task_creation.py  # 태스크 생성 테스트
└── README.md
```

## 테스트 실행

### 전체 테스트

```bash
# 프로젝트 루트에서 실행
pytest airflow/dags/tests/ -v
```

### 특정 테스트만 실행

```bash
# DAG 구조 테스트만
pytest airflow/dags/tests/test_dag_integrity.py -v

# 특정 테스트 클래스만
pytest airflow/dags/tests/test_dag_integrity.py::TestDagIntegrity -v

# 특정 테스트 메서드만
pytest airflow/dags/tests/test_dag_integrity.py::TestDagIntegrity::test_no_import_errors -v
```

### 커버리지 포함

```bash
pytest airflow/dags/tests/ --cov=airflow/dags --cov-report=html
```

### 병렬 실행 (빠름)

```bash
pip install pytest-xdist
pytest airflow/dags/tests/ -n auto
```

## 빠른 개발 워크플로우

### 1단계: DAG 구조 검증 (1-2초)

```bash
python airflow/dags/csv_to_parquet.py
```

### 2단계: Unit Test (5-10초)

```bash
pytest airflow/dags/tests/test_dag_integrity.py -v
```

### 3단계: 개별 태스크 테스트 (10-30초)

```bash
airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01
```

### 4단계: 전체 DAG 테스트 (1-2분)

```bash
airflow dags test csv_to_parquet_multi_dataset 2024-01-01
```

## 테스트 내용

### test_dag_integrity.py

- DAG import 에러 확인
- DAG 로딩 확인
- 태그, retry, schedule 설정 확인
- 태스크 수 및 필수 태스크 존재 확인
- 태스크 의존성 확인
- 순환 의존성 확인
- Trigger rule 확인
- 태스크 플로우 확인 (transform → move → cleanup)

### test_tasks/test_task_creation.py

- 각 태스크 생성 함수 테스트
- Config 로딩 테스트
- Dataset 설정 확인

## 테스트 추가 가이드

새로운 테스트를 추가할 때:

1. `test_tasks/` 디렉토리에 테스트 파일 생성
2. 파일명은 `test_*.py` 형식으로 작성
3. 테스트 클래스는 `Test*` 형식으로 작성
4. 테스트 메서드는 `test_*` 형식으로 작성
5. Mock이 필요한 경우 `unittest.mock` 또는 `pytest-mock` 사용

## CI/CD 연동

GitHub Actions에서 자동으로 테스트를 실행하려면:

```yaml
# .github/workflows/airflow-test.yml
- name: Run tests
  run: pytest airflow/dags/tests/ -v
```

## 참고 문서

- [DAG 개발 프로세스](../../../docs/DAG_DEVELOPMENT_PROCESS.md)
- [Airflow Testing Documentation](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#testing-a-dag)
