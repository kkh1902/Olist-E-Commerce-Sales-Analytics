# Spark Job 개발 가이드 ⚡

## 문제점: 현재 개발 워크플로우가 너무 느림

```
❌ 현재 방식 (느림):
1. Spark job 코드 수정
2. Airflow DAG 실행 → prepare_credentials 실행 (필수)
3. spark_transform_orders 실행
4. 에러 발견
5. 다시 1번으로... (전체 시간: 5-10분)
```

```
✅ 개선된 방식 (빠름):
1. Spark job 코드 수정
2. 로컬에서 직접 실행 (30초)
3. Unit test 실행 (10초)
4. 통과하면 DAG 통합 테스트
```

---

## 🚀 빠른 개발 워크플로우

### 1단계: Spark Job 단독 실행 (가장 빠름 - 30초)

```bash
cd /home/pc/dev/fin/ecommerce-pipeline

# Credential 설정
export GOOGLE_APPLICATION_CREDENTIALS=/home/pc/dev/fin/ecommerce-pipeline/cred/ecommerse-sa.json

# Poetry 환경에서 직접 실행
poetry run python spark/test_transform_orders.py
```

**장점:**
- ✅ Airflow 없이 바로 실행
- ✅ Upstream task (prepare_credentials) 불필요
- ✅ 30초 안에 결과 확인
- ✅ 빠른 디버깅

---

### 2단계: Unit Test 실행 (가장 빠름 - 10초)

```bash
# GCS 접근 없이 로직만 테스트
poetry run pytest spark/tests/unit/test_transform_orders_unit.py -v

# 특정 테스트만 실행
poetry run pytest spark/tests/unit/test_transform_orders_unit.py::TestTransformOrders::test_type_casting -v

# Coverage 포함
poetry run pytest spark/tests/unit/test_transform_orders_unit.py --cov=spark/jobs --cov-report=html
```

**테스트 내용:**
- ✅ 타임스탬프 변환 로직
- ✅ 파티션 컬럼 추가
- ✅ NULL 값 처리
- ✅ Row 수 보존

**장점:**
- ✅ GCS 접근 불필요 (Mock 사용)
- ✅ 10초 안에 완료
- ✅ 자동화된 검증
- ✅ CI/CD에 통합 가능

---

### 3단계: DAG 통합 테스트 (중간 - 2-3분)

로직이 검증되면 DAG에 통합:

```bash
# Airflow에서 단일 task만 테스트
docker exec airflow-airflow-worker-1 \
  airflow tasks test csv_to_parquet_local_spark_gcs spark_transform_orders 2026-02-07
```

**또는 Docker로 직접 테스트:**

```bash
docker run --rm \
  -v /home/pc/dev/fin/ecommerce-pipeline/spark/jobs:/opt/spark-jobs:ro \
  -v /home/pc/dev/fin/ecommerce-pipeline/cred:/cred:ro \
  -e GOOGLE_APPLICATION_CREDENTIALS=/cred/ecommerse-sa.json \
  apache/spark:3.5.1 \
  bash -c '
    curl -fsSL -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
        https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar && \
    /opt/spark/bin/spark-submit \
        --master local[*] \
        --conf spark.driver.memory=4g \
        --conf spark.executor.memory=4g \
        /opt/spark-jobs/transform_orders.py
  '
```

---

### 4단계: 전체 DAG 실행 (느림 - 5-10분)

마지막 검증만:

```bash
# Airflow UI에서 트리거
# 또는
docker exec airflow-airflow-worker-1 \
  airflow dags trigger csv_to_parquet_local_spark_gcs
```

---

## 📁 프로젝트 구조

```
spark/
├── jobs/
│   ├── transform_orders.py      # 실제 Spark job
│   └── validate_parquet.py
│
├── tests/
│   ├── __init__.py
│   └── test_transform_orders_unit.py  # Unit tests
│
├── test_transform_orders.py     # 단독 실행 스크립트
└── DEVELOPMENT_GUIDE.md         # 이 문서
```

**Phase 2: 점진적 개선 (시간 날 때)**

```
spark/tests/
└── unit/                         # 시간 날 때 추가
    └── test_transform_orders_unit.py
```

---

## 🎯 개발 시나리오별 가이드

### 시나리오 1: 새로운 기능 추가

```bash
# 1. 코드 수정
vim spark/jobs/transform_orders.py

# 2. Unit test 작성/수정
vim spark/tests/unit/test_transform_orders_unit.py

# 3. Unit test 실행 (10초)
poetry run pytest spark/tests/unit/test_transform_orders_unit.py -v

# 4. 실제 데이터로 테스트 (30초)
poetry run python spark/test_transform_orders.py

# 5. 통과하면 DAG 테스트
docker exec airflow-airflow-worker-1 \
  airflow tasks test csv_to_parquet_local_spark_gcs spark_transform_orders 2026-02-07
```

**총 소요 시간: 1-2분** (이전: 5-10분)

---

### 시나리오 2: 버그 수정

```bash
# 1. Unit test로 버그 재현
poetry run pytest spark/tests/unit/test_transform_orders_unit.py::TestTransformOrders::test_null_handling -v

# 2. 코드 수정
vim spark/jobs/transform_orders.py

# 3. Unit test 재실행 (10초)
poetry run pytest spark/tests/unit/test_transform_orders_unit.py::TestTransformOrders::test_null_handling -v

# 4. 전체 테스트 실행
poetry run pytest spark/tests/ -v

# 5. 실제 데이터로 검증
poetry run python spark/test_transform_orders.py
```

**총 소요 시간: 1분 이내** (이전: 5-10분)

---

### 시나리오 3: 리팩토링

```bash
# 1. 먼저 Unit test 작성 (Test-Driven Development)
vim spark/tests/unit/test_transform_orders_unit.py
poetry run pytest spark/tests/unit/test_transform_orders_unit.py -v

# 2. 코드 리팩토링
vim spark/jobs/transform_orders.py

# 3. 테스트 재실행 (10초)
poetry run pytest spark/tests/unit/test_transform_orders_unit.py -v

# 4. 모든 테스트가 통과하면 완료
```

**총 소요 시간: 1분 이내** (이전: 10-20분)

---

## 🧪 Unit Test 작성 팁

### 좋은 Unit Test의 특징

```python
# ✅ GOOD: GCS 없이 로직만 테스트
def test_type_casting(spark, sample_data):
    df = spark.createDataFrame(sample_data, schema)
    df_typed = apply_type_casting(df)  # 로직 분리
    assert df_typed.schema['timestamp'].dataType == TimestampType()

# ❌ BAD: GCS 접근 필요
def test_read_from_gcs():
    df = spark.read.csv("gs://bucket/file.csv")  # 느림, 의존성 높음
```

### Mock 사용 예시

```python
from unittest.mock import patch, MagicMock

def test_with_mock_gcs():
    """GCS 접근을 Mock으로 대체"""
    with patch('spark.read.csv') as mock_read:
        # Mock 데이터 설정
        mock_df = create_mock_dataframe()
        mock_read.return_value = mock_df

        # 테스트 실행
        result = transform_orders()

        # 검증
        assert result.count() > 0
```

---

## ⚙️ Poetry 설정 (필요시)

```bash
# PySpark 설치 (아직 안 했다면)
cd /home/pc/dev/fin/ecommerce-pipeline
poetry add pyspark
poetry add pytest pytest-cov --group dev
```

---

## 🔄 CI/CD 통합

`.github/workflows/test.yml`:

```yaml
name: Spark Job Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2

      - name: Setup Python
        uses: actions/setup-python@v2
        with:
          python-version: 3.10

      - name: Install Poetry
        run: pip install poetry

      - name: Install dependencies
        run: poetry install

      - name: Run Unit Tests
        run: poetry run pytest spark/tests/ -v --cov=spark/jobs

      - name: Upload Coverage
        uses: codecov/codecov-action@v2
```

---

## 📊 성능 비교

| 워크플로우 | 시간 | 반복 가능성 |
|-----------|------|------------|
| 전체 DAG 실행 | 5-10분 | ❌ 느림 |
| DAG Task 단독 | 2-3분 | ⚠️ 중간 |
| Docker 직접 실행 | 30초 | ✅ 빠름 |
| Poetry 단독 실행 | 30초 | ✅ 빠름 |
| Unit Test | 10초 | ✅✅ 매우 빠름 |

---

## 🎓 권장 사항

### 개발 중 (매일)
1. **Unit Test 우선** - 가장 빠름
2. **로컬 실행** - 실제 데이터 검증
3. **DAG는 마지막** - 통합 테스트만

### 배포 전 (1회)
1. 전체 Unit Test 실행
2. DAG 단일 Task 테스트
3. 전체 DAG 실행

### PR 전 (필수)
1. 모든 Unit Test 통과
2. Coverage 80% 이상
3. DAG 통합 테스트 1회

---

## 🐛 트러블슈팅

### "ModuleNotFoundError: No module named 'pyspark'"

```bash
poetry add pyspark
```

### "GOOGLE_APPLICATION_CREDENTIALS not set"

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/home/pc/dev/fin/ecommerce-pipeline/cred/ecommerse-sa.json
```

### Unit Test가 GCS에 접근하려고 함

```python
# Mock을 사용하도록 테스트 수정
from unittest.mock import patch

@patch('pyspark.sql.SparkSession.read')
def test_with_mock(mock_read):
    # ...
```

---

## 📚 추가 자료

- [PySpark Testing Best Practices](https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html)
- [pytest Documentation](https://docs.pytest.org/)
- [Great Expectations Testing](https://docs.greatexpectations.io/docs/guides/validation/validate_data_overview/)

---

## 🎯 핵심 요약

```bash
# 개발 루프 (90% 시간)
poetry run pytest spark/tests/ -v          # 10초
poetry run python spark/test_transform_orders.py  # 30초

# 통합 테스트 (10% 시간)
airflow tasks test csv_to_parquet_local_spark_gcs spark_transform_orders 2026-02-07

# 최종 검증 (배포 전 1회)
airflow dags trigger csv_to_parquet_local_spark_gcs
```

**결과: 개발 속도 5-10배 향상! 🚀**
