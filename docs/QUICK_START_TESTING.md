# DAG 테스트 빠른 시작 가이드

## 1. 의존성 설치 (최초 1회)

```bash
# 테스트 도구 설치
pip install pytest pytest-cov pytest-xdist pytest-mock

# 또는 uv 사용 시
uv pip install pytest pytest-cov pytest-xdist pytest-mock
```

## 2. 가장 빠른 검증 (1-2초)

```bash
# DAG 파일 구조만 검증
python airflow/dags/csv_to_parquet.py

# 성공하면 아무 출력 없음 = 정상
# 에러 발생 시 즉시 에러 메시지 출력
```

## 3. Makefile 사용 (추천)

### 빠른 테스트

```bash
# 구조 검증 + Unit Test (5-10초)
make quick-test
```

### 전체 테스트

```bash
# 모든 테스트 실행
make test

# 커버리지 포함
make test-coverage

# 병렬 실행 (빠름)
make test-parallel
```

### DAG 관련

```bash
# DAG 구조만 검증
make dag-validate

# DAG 전체 테스트 (로컬)
make dag-test

# DAG 목록 확인
make dag-list
```

### 개별 태스크 테스트

```bash
# prepare_credentials 테스트
make task-test-prepare

# transform_orders 테스트
make task-test-transform-orders
```

### 사용 가능한 모든 명령어 보기

```bash
make help
```

## 4. pytest 직접 사용

### 전체 테스트

```bash
# 프로젝트 루트에서
pytest airflow/dags/tests/ -v
```

### 특정 테스트만

```bash
# DAG 구조 테스트만
pytest airflow/dags/tests/test_dag_integrity.py -v

# 태스크 생성 테스트만
pytest airflow/dags/tests/test_tasks/test_task_creation.py -v

# 특정 테스트 메서드만
pytest airflow/dags/tests/test_dag_integrity.py::TestDagIntegrity::test_no_import_errors -v
```

### 테스트 옵션

```bash
# 첫 실패에서 중단
pytest airflow/dags/tests/ -x

# 간략한 출력
pytest airflow/dags/tests/ -q

# 상세한 출력
pytest airflow/dags/tests/ -vv

# 실패한 테스트만 다시 실행
pytest airflow/dags/tests/ --lf
```

## 5. Airflow 명령어 사용

### DAG 검증

```bash
# DAG import 에러 확인
airflow dags list-import-errors

# DAG 목록
airflow dags list

# DAG 구조 시각화
airflow dags show csv_to_parquet_multi_dataset
```

### 개별 태스크 테스트

```bash
# 기본 형식
airflow tasks test <dag_id> <task_id> <execution_date>

# 예시
airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01
airflow tasks test csv_to_parquet_multi_dataset transform_orders 2024-01-01
airflow tasks test csv_to_parquet_multi_dataset move_orders_to_processed 2024-01-01
```

### DAG 전체 테스트

```bash
# 테스트 모드 (DB에 기록 안 함)
airflow dags test csv_to_parquet_multi_dataset 2024-01-01

# 실제 실행
airflow dags trigger csv_to_parquet_multi_dataset
```

## 6. 실무 개발 워크플로우

### Case 1: 새로운 기능 추가

```bash
# 1. 코드 작성
vim airflow/dags/csv_to_parquet.py

# 2. 빠른 검증 (1-2초)
python airflow/dags/csv_to_parquet.py

# 3. Unit Test (5-10초)
make quick-test

# 4. 개별 태스크 테스트 (10-30초)
airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01

# 5. 전체 DAG 테스트 (1-2분)
make dag-test

# 6. 실제 실행 (최종 검증)
make dag-trigger
```

### Case 2: 버그 수정

```bash
# 1. 실패한 태스크 확인
airflow tasks list csv_to_parquet_multi_dataset

# 2. 코드 수정
vim airflow/dags/csv_to_parquet.py

# 3. 즉시 검증
python airflow/dags/csv_to_parquet.py

# 4. 해당 태스크만 테스트
airflow tasks test csv_to_parquet_multi_dataset <failed_task_id> 2024-01-01

# 5. 통과하면 커밋
git add .
git commit -m "fix: ..."
```

### Case 3: 리팩토링

```bash
# 1. 테스트 먼저 실행 (현재 동작 확인)
make test

# 2. 코드 리팩토링
vim airflow/dags/csv_to_parquet.py

# 3. 테스트 다시 실행 (동작 유지 확인)
make test

# 4. 통과하면 완료
```

## 7. 트러블슈팅

### Import Error

```bash
# 에러 메시지 확인
python airflow/dags/csv_to_parquet.py

# 또는
airflow dags list-import-errors
```

### 환경 변수 문제

```bash
# .env 파일 로드 후 테스트
export $(cat .env | xargs)
python airflow/dags/csv_to_parquet.py
```

### 의존성 문제

```bash
# 의존성 재설치
pip install -r requirements.txt

# 또는
uv sync
```

### 캐시 문제

```bash
# 캐시 정리
make clean

# 또는
find . -type d -name "__pycache__" -exec rm -rf {} +
```

## 8. 성능 비교

| 방법 | 시간 | 언제 사용? |
|------|------|-----------|
| `python csv_to_parquet.py` | 1-2초 | 매번 (구조 확인) |
| `make quick-test` | 5-10초 | 자주 (빠른 검증) |
| `airflow tasks test` | 10-30초 | 개별 태스크 테스트 |
| `make dag-test` | 1-2분 | 전체 통합 테스트 |
| DAG 실제 실행 | 5-10분 | 최종 검증 |

## 9. Git Hook 설정 (선택)

커밋 전 자동 테스트:

```bash
# .git/hooks/pre-commit
#!/bin/bash
echo "Running tests before commit..."
make quick-test
if [ $? -ne 0 ]; then
    echo "Tests failed. Commit aborted."
    exit 1
fi
```

```bash
chmod +x .git/hooks/pre-commit
```

## 10. VS Code 통합 (선택)

**.vscode/settings.json**

```json
{
    "python.testing.pytestEnabled": true,
    "python.testing.pytestArgs": [
        "airflow/dags/tests"
    ]
}
```

이제 VS Code의 Testing 패널에서 테스트를 실행할 수 있습니다.

## 요약

```bash
# 가장 빠른 워크플로우 (10초 이내)
python airflow/dags/csv_to_parquet.py  # 1-2초
make quick-test                          # 5-10초

# 실무에서 가장 많이 사용
make quick-test                          # 개발 중
make dag-test                            # 커밋 전
make dag-trigger                         # 배포 후
```
