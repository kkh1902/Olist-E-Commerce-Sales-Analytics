# Ecommerce Pipeline 문서

## 📚 문서 목록

### 🚀 빠른 시작

1. **[DAG 테스트 요약](./DAG_TESTING_SUMMARY.md)** ⭐ 여기부터 시작
   - 핵심 개발 프로세스 요약
   - 실무에서 바로 사용 가능
   - TDD vs 기존 방식 비교

2. **[빠른 시작 가이드](./QUICK_START_TESTING.md)**
   - 명령어 레퍼런스
   - 실전 시나리오별 워크플로우
   - 트러블슈팅

### 📖 상세 가이드

3. **[DAG 개발 프로세스](./DAG_DEVELOPMENT_PROCESS.md)**
   - 전체 개발 프로세스 상세 설명
   - 단계별 테스트 방법
   - CI/CD 파이프라인 설정

4. **[새 태스크 추가 가이드](./ADD_NEW_TASK_GUIDE.md)** ⭐ TDD 실무
   - TDD 방식으로 태스크 추가하는 전체 프로세스
   - Hello 태스크 예제
   - 테스트 → 코드 → DAG 통합 순서

5. **[에러 알림 설정](./AIRFLOW_ALERTS.md)**
   - Slack, Discord, Email 알림 설정
   - 실무 Best Practices
   - 고급 알림 전략

6. **[Slack 설정 가이드](./SLACK_SETUP.md)** ⭐ 실무 필수
   - 5분 안에 Slack 알림 설정
   - 단계별 스크린샷 (추후 추가)
   - 트러블슈팅 가이드

### 🔧 실행 가이드

7. **[DAG2 실행 가이드](./DAG2_EXECUTION_GUIDE.md)**
   - CSV to Parquet DAG 실행 방법
   - 검증 및 모니터링

8. **[테스트 가이드](./testing.md)**
   - 테스트 전략
   - 테스트 작성 방법

9. **[CSV→Parquet 표준 설계](./PIPELINE_DATAFLOW_STANDARD.md)** ⭐ 권장
   - Raw/Temp/Processed/Rejected 구조
   - Transform 실패 vs DQ 실패 분기
   - 파티션/타입캐스팅/모니터링 기준

### 📋 빠른 참조

- **[새 태스크 추가 빠른 참조](../ADD_TASK_QUICKREF.md)** - 체크리스트 & 명령어
- **[알림 빠른 시작](../ALERTS_QUICK_START.md)** - 5분 Slack 설정
- **[알림 에러 수정](../FIX_NOTIFICATIONS.md)** - Import 에러 해결

---

## 🎯 시작하기

### 1. 개발 환경 설정

```bash
# 의존성 설치
pip install pytest pytest-cov pytest-xdist pytest-mock
pip install apache-airflow-providers-slack

# 또는 uv 사용
uv pip install pytest pytest-cov apache-airflow-providers-slack
```

### 2. 가장 빠른 테스트 (10초)

```bash
# 방법 1: Makefile (추천)
make quick-test

# 방법 2: Python 직접 실행
python3 airflow/dags/csv_to_parquet.py
pytest airflow/dags/tests/test_dag_integrity.py -v
```

### 3. Slack 알림 설정 (5분)

[Slack 설정 가이드](./SLACK_SETUP.md)를 따라 하세요.

---

## 📁 디렉토리 구조

```
ecommerce-pipeline/
├── airflow/
│   ├── dags/
│   │   ├── csv_to_parquet.py              # 메인 DAG
│   │   ├── test_slack_notification.py     # Slack 테스트 DAG
│   │   ├── common/
│   │   │   ├── config.py                  # 설정
│   │   │   └── notifications.py           # 알림 함수 ⭐
│   │   ├── tasks/
│   │   │   ├── gcp_tasks.py              # GCP 태스크
│   │   │   └── spark_tasks.py            # Spark 태스크
│   │   └── tests/                         # 테스트 ⭐
│   │       ├── conftest.py
│   │       ├── test_dag_integrity.py      # DAG 구조 테스트
│   │       └── test_tasks/
│   ├── docker-compose.yaml
│   └── test_dag.sh                        # 테스트 스크립트
├── docs/                                   # 문서 ⭐
│   ├── README.md                          # 이 파일
│   ├── DAG_TESTING_SUMMARY.md            # 핵심 요약
│   ├── QUICK_START_TESTING.md            # 빠른 시작
│   ├── DAG_DEVELOPMENT_PROCESS.md        # 전체 프로세스
│   ├── AIRFLOW_ALERTS.md                 # 알림 설정
│   └── SLACK_SETUP.md                    # Slack 설정
├── spark/
│   ├── jobs/                              # Spark 작업
│   └── tests/                             # Spark 테스트
├── data/                                   # 데이터
└── Makefile                               # 편의 명령어 ⭐
```

---

## 🛠️ 주요 명령어

```bash
# 도움말
make help

# 빠른 테스트
make quick-test              # 구조 검증 + Unit Test (10초)

# 전체 테스트
make test                    # 모든 테스트
make test-coverage           # 커버리지 포함
make test-parallel           # 병렬 실행

# DAG 관련
make dag-validate            # DAG 구조만 검증
make dag-test                # DAG 전체 테스트
make dag-trigger             # DAG 실행

# 개별 태스크
make task-test-prepare       # prepare_credentials 테스트
make task-test-transform-orders  # transform_orders 테스트

# 유틸리티
make clean                   # 캐시 정리
make lint                    # 코드 lint
make format                  # 코드 포맷팅
```

---

## 🔥 실무 워크플로우

### 일반 개발

```bash
# 1. 코드 수정
vim airflow/dags/csv_to_parquet.py

# 2. 즉시 검증 (1-2초)
python3 airflow/dags/csv_to_parquet.py

# 3. Unit Test (5-10초)
make quick-test

# 4. 커밋
git add .
git commit -m "feat: ..."
```

### 새로운 기능 추가

```bash
# 1. 테스트 먼저 작성 (TDD)
vim airflow/dags/tests/test_tasks/test_new_feature.py

# 2. 테스트 실행 (실패 확인)
pytest airflow/dags/tests/test_tasks/test_new_feature.py

# 3. 기능 구현
vim airflow/dags/tasks/new_feature.py

# 4. 테스트 재실행 (통과 확인)
pytest airflow/dags/tests/test_tasks/test_new_feature.py

# 5. 전체 테스트
make quick-test

# 6. DAG 테스트
make dag-test
```

### 버그 수정

```bash
# 1. 실패한 태스크 확인
airflow tasks list csv_to_parquet_multi_dataset

# 2. 로그 확인
airflow tasks test csv_to_parquet_multi_dataset <task_id> 2024-01-01

# 3. 코드 수정
vim airflow/dags/tasks/...

# 4. 즉시 재테스트
airflow tasks test csv_to_parquet_multi_dataset <task_id> 2024-01-01

# 5. 통과 확인
make quick-test
```

---

## 📊 성능 비교

| 방법 | 소요 시간 | 사용 빈도 |
|------|----------|----------|
| `python csv_to_parquet.py` | 1-2초 | 매번 |
| `make quick-test` | 5-10초 | 자주 |
| `airflow tasks test` | 10-30초 | 가끔 |
| `make dag-test` | 1-2분 | PR 전 |
| 실제 DAG 실행 | 5-10분 | 배포 후 |

---

## 🎓 학습 경로

### 초급 (DAG 개발 기초)

1. [DAG 테스트 요약](./DAG_TESTING_SUMMARY.md) 읽기
2. `make quick-test` 실행해보기
3. [빠른 시작 가이드](./QUICK_START_TESTING.md)로 명령어 익히기

### 중급 (실무 적용)

4. [DAG 개발 프로세스](./DAG_DEVELOPMENT_PROCESS.md) 상세 읽기
5. [Slack 설정](./SLACK_SETUP.md) 따라하기
6. 테스트 코드 작성 연습

### 고급 (최적화)

7. [에러 알림](./AIRFLOW_ALERTS.md)으로 다양한 알림 전략 학습
8. CI/CD 파이프라인 구축
9. 커스텀 Operator 개발

---

## 🔗 외부 링크

- [Apache Airflow 공식 문서](https://airflow.apache.org/docs/)
- [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Slack Incoming Webhooks](https://api.slack.com/messaging/webhooks)
- [pytest 문서](https://docs.pytest.org/)

---

## 💡 팁

### 시간 절약 팁

- **매번**: `python3 csv_to_parquet.py` (1초)
- **커밋 전**: `make quick-test` (10초)
- **PR 전**: `make dag-test` (2분)

### 알림 설정 팁

- **개발 환경**: 알림 끄기
- **Staging**: Slack #dev-alerts
- **Production**: Slack #critical-alerts + Email

### 디버깅 팁

```bash
# 로그 레벨 높이기
export AIRFLOW__LOGGING__LOGGING_LEVEL=DEBUG

# 특정 태스크만 디버깅
airflow tasks test <dag_id> <task_id> <date> --verbose
```

---

## 📝 체크리스트

### 개발 환경 설정

- [ ] pytest 설치
- [ ] Makefile 명령어 확인
- [ ] `make quick-test` 실행 성공

### Slack 알림 설정

- [ ] Slack Webhook URL 생성
- [ ] Airflow Connection 추가
- [ ] Slack provider 설치
- [ ] 테스트 DAG로 알림 확인

### DAG 개발

- [ ] DAG 구조 검증
- [ ] Unit Test 작성
- [ ] 개별 태스크 테스트
- [ ] 전체 DAG 테스트
- [ ] 알림 콜백 설정

---

## 🆘 도움이 필요한가요?

### 문서 확인

1. 문제 증상에 맞는 문서 찾기
2. 트러블슈팅 섹션 확인
3. 예제 코드 참고

### 로그 확인

```bash
# Airflow 로그
docker logs airflow-webserver-1

# 특정 태스크 로그
airflow tasks test <dag_id> <task_id> <date>
```

### 커뮤니티

- Airflow Slack: https://apache-airflow.slack.com/
- Stack Overflow: [airflow] 태그

---

## 🎉 다음 단계

1. ✅ [DAG 테스트 요약](./DAG_TESTING_SUMMARY.md) 읽기
2. ✅ `make quick-test` 실행
3. ✅ [Slack 설정](./SLACK_SETUP.md) 완료
4. ⭐ 실제 프로젝트에 적용
5. ⭐ 팀원들과 공유

**Happy Coding! 🚀**
