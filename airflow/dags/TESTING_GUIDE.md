# Airflow Tasks 테스트 가이드 🧪

## 개요

Airflow task들도 Spark job처럼 **단독으로 빠르게 테스트**할 수 있습니다.

```
❌ 느린 방식: DAG 실행 → upstream 대기 → task 실행 (5-10분)
✅ 빠른 방식: Unit test → Task 단독 실행 (10-30초)
```

---

## 📂 테스트 구조

**현재**

```
airflow/dags/
├── common/              # 비즈니스 로직
│   ├── gcp/
│   │   ├── credentials.py
│   │   └── storage.py
│   └── notifications.py
│
├── tasks/              # Task builders
│   ├── gcp_tasks.py
│   ├── spark_tasks.py
│   └── notification_tasks.py
│
└── tests/              # Unit tests ⭐
    ├── test_gcp_tasks.py
    ├── test_spark_tasks.py
    └── test_notification_tasks.py
```

**Phase 2: 점진적 개선 (시간 날 때)**

```
airflow/dags/tests/
└── unit/               # 시간 날 때 추가
    ├── test_gcp_tasks.py
    ├── test_spark_tasks.py
    └── test_notification_tasks.py
```

---

## 🎯 Task별 테스트 전략

### 1️⃣ GCP Tasks (credentials, storage)

**테스트할 내용:**
- ✅ Credential 파일 생성/삭제
- ✅ GCS 파일 이동 (temp → processed)
- ✅ GCS 디렉토리 정리

**실행 방법:**

```bash
# 전체 테스트
poetry run pytest airflow/dags/tests/unit/test_gcp_tasks.py -v

# 특정 테스트만
poetry run pytest airflow/dags/tests/unit/test_gcp_tasks.py::TestPrepareCredentials::test_prepare_credentials_from_keyfile_dict -v
```

**Mock 사용 예시:**

```python
@patch('common.gcp.credentials.BaseHook.get_connection')
def test_prepare_credentials(mock_get_conn):
    # GCP 접근 없이 로직만 테스트
    mock_conn = Mock()
    mock_conn.extra_dejson = {'keyfile_dict': {...}}
    mock_get_conn.return_value = mock_conn

    # 실제 함수 실행
    result = prepare_gcp_credentials(...)

    # 검증
    assert result == expected_path
```

---

### 2️⃣ Notification Tasks (Slack)

**테스트할 내용:**
- ✅ 성공/실패 메시지 포맷
- ✅ Slack webhook 호출
- ✅ 재시도 로직

**실행 방법:**

```bash
# 전체 테스트
poetry run pytest airflow/dags/tests/unit/test_notification_tasks.py -v

# Slack 호출 없이 테스트
poetry run pytest airflow/dags/tests/unit/test_notification_tasks.py::TestNotifications::test_send_success_notification -v
```

**Mock 사용 예시:**

```python
@patch('requests.post')
def test_send_notification(mock_post):
    # Slack 실제 호출 없이 테스트
    mock_response = Mock()
    mock_response.status_code = 200
    mock_post.return_value = mock_response

    # 실제 함수 실행
    send_slack_notification(...)

    # 검증
    assert mock_post.called
    assert 'success' in mock_post.call_args[1]['data']
```

---

### 3️⃣ Spark Tasks (DockerOperator)

**테스트할 내용:**
- ✅ Docker 이미지 설정
- ✅ Mount 경로 설정
- ✅ 환경 변수 설정
- ✅ Spark 명령어 생성

**실행 방법:**

```bash
# 전체 테스트
poetry run pytest airflow/dags/tests/unit/test_spark_tasks.py -v

# Docker 없이 설정만 테스트
poetry run pytest airflow/dags/tests/unit/test_spark_tasks.py::TestDockerOperatorConfig -v
```

**테스트 예시:**

```python
def test_spark_task_mounts():
    # Docker 실행 없이 설정만 확인
    task = create_spark_transform_task(
        task_id='test',
        dataset='orders',
        spark_jobs_path='/host/jobs',
        cred_path='/host/cred'
    )

    # Mount 설정 검증
    assert len(task.mounts) == 2
    assert task.environment['GOOGLE_APPLICATION_CREDENTIALS'] == '/cred/ecommerse-sa.json'
```

---

## 🚀 빠른 개발 워크플로우

### 개발 단계별 실행 시간

| 단계 | 방법 | 시간 | 용도 |
|------|------|------|------|
| 1️⃣ Unit Test | `pytest` | **10초** | 로직 검증 (가장 빠름) |
| 2️⃣ 함수 단독 실행 | `python -c "..."` | 30초 | 실제 동작 확인 |
| 3️⃣ Task 단독 실행 | `airflow tasks test` | 1-2분 | Airflow 통합 |
| 4️⃣ DAG 전체 실행 | `airflow dags trigger` | 5-10분 | 최종 검증 |

---

## 📝 시나리오별 가이드

### 시나리오 1: Credential 로직 수정

```bash
# 1. 코드 수정
vim airflow/dags/common/gcp/credentials.py

# 2. Unit test (10초) ⚡
poetry run pytest airflow/dags/tests/unit/test_gcp_tasks.py::TestPrepareCredentials -v

# 3. 통과하면 Task 테스트 (1-2분)
docker exec airflow-airflow-worker-1 \
  airflow tasks test csv_to_parquet_local_spark_gcs prepare_credentials 2026-02-07

# 4. 전체 DAG는 배포 전 1회만
```

**총 소요 시간: 1-2분** (이전: 5-10분)

---

### 시나리오 2: Notification 메시지 수정

```bash
# 1. 코드 수정
vim airflow/dags/common/notifications.py

# 2. Unit test (10초) ⚡
poetry run pytest airflow/dags/tests/unit/test_notification_tasks.py::TestSlackMessageFormatting -v

# 3. 함수 직접 실행 (30초)
python -c "
from common.notifications import format_success_message
print(format_success_message('orders', 'bucket', 1000))
"

# 4. 통과하면 완료!
```

**총 소요 시간: 40초** (이전: 5-10분)

---

### 시나리오 3: DockerOperator 설정 변경

```bash
# 1. 코드 수정
vim airflow/dags/tasks/spark_tasks.py

# 2. Unit test (10초) ⚡
poetry run pytest airflow/dags/tests/unit/test_spark_tasks.py::TestDockerOperatorConfig -v

# 3. Docker 직접 실행 (30초)
docker run --rm \
  -v /home/pc/dev/fin/ecommerce-pipeline/spark/jobs:/opt/spark-jobs:ro \
  -v /home/pc/dev/fin/ecommerce-pipeline/cred:/cred:ro \
  -e GOOGLE_APPLICATION_CREDENTIALS=/cred/ecommerse-sa.json \
  apache/spark:3.5.1 \
  bash -c '/opt/spark/bin/spark-submit --version'

# 4. 통과하면 DAG 테스트
```

**총 소요 시간: 1분** (이전: 5-10분)

---

## 🧪 Unit Test 작성 팁

### Mock을 사용해야 하는 경우

```python
# ✅ GOOD: Mock으로 외부 의존성 제거
@patch('requests.post')
def test_slack_notification(mock_post):
    mock_post.return_value = Mock(status_code=200)
    send_slack_notification(...)
    assert mock_post.called

# ❌ BAD: 실제 Slack 호출 (느림, 불안정)
def test_slack_notification():
    send_slack_notification(webhook_url='https://...')
```

### 테스트 격리

```python
# ✅ GOOD: 임시 디렉토리 사용
import tempfile

def test_credential_file():
    with tempfile.TemporaryDirectory() as tmpdir:
        cred_path = f"{tmpdir}/cred.json"
        prepare_credentials(cred_path)
        assert os.path.exists(cred_path)
    # 자동 정리됨

# ❌ BAD: 실제 파일시스템 사용
def test_credential_file():
    prepare_credentials('/tmp/cred.json')
    assert os.path.exists('/tmp/cred.json')
    # 수동 정리 필요, 충돌 가능
```

---

## 🔄 CI/CD 통합

`.github/workflows/test-airflow-tasks.yml`:

```yaml
name: Airflow Tasks Tests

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
        run: |
          cd airflow
          poetry install

      - name: Run GCP Tasks Tests
        run: poetry run pytest dags/tests/unit/test_gcp_tasks.py -v

      - name: Run Notification Tasks Tests
        run: poetry run pytest dags/tests/unit/test_notification_tasks.py -v

      - name: Run Spark Tasks Tests
        run: poetry run pytest dags/tests/unit/test_spark_tasks.py -v

      - name: Coverage Report
        run: |
          poetry run pytest dags/tests/ --cov=dags/common --cov=dags/tasks \
            --cov-report=html --cov-report=term
```

---

## 📊 테스트 커버리지

```bash
# 전체 테스트 + 커버리지
poetry run pytest airflow/dags/tests/ \
  --cov=airflow/dags/common \
  --cov=airflow/dags/tasks \
  --cov-report=html \
  --cov-report=term

# HTML 리포트 보기
open htmlcov/index.html
```

**목표 커버리지: 80% 이상**

---

## 🐛 트러블슈팅

### "ModuleNotFoundError: No module named 'airflow'"

```bash
# Airflow 설치
poetry add apache-airflow
poetry add apache-airflow-providers-docker
```

### "Cannot import BaseHook"

```python
# Mock으로 해결
from unittest.mock import Mock
mock_hook = Mock()
```

### "GCS authentication failed in test"

```python
# Mock으로 우회
@patch('google.cloud.storage.Client')
def test_gcs_operation(mock_client):
    # GCS 접근 없이 테스트
    ...
```

---

## 🎯 핵심 요약

### 빠른 개발 루프

```bash
# 90% 시간
poetry run pytest airflow/dags/tests/ -v     # 10초

# 10% 시간
airflow tasks test DAG_ID TASK_ID DATE       # 1-2분

# 배포 전 1회만
airflow dags trigger DAG_ID                   # 5-10분
```

### 테스트 원칙

1. **Unit Test 우선** - 외부 의존성 제거 (Mock)
2. **빠른 피드백** - 10초 안에 결과 확인
3. **격리된 테스트** - 다른 테스트에 영향 없음
4. **자동화** - CI/CD에 통합

---

## 📚 관련 문서

- [Spark Job 개발 가이드](../../spark/DEVELOPMENT_GUIDE.md)
- [Airflow Testing Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#testing-a-dag)
- [pytest Documentation](https://docs.pytest.org/)

---

## 🎉 결과

**개발 속도 5-10배 향상!**

- ✅ 10초만에 로직 검증
- ✅ Upstream 대기 불필요
- ✅ 빠른 디버깅
- ✅ 자신감 있는 배포
