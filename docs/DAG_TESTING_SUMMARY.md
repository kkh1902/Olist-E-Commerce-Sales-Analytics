# DAG 개발 및 테스트 전체 요약

## 왜 TDD로 개발해야 하나?

### 기존 방식 (비효율적)
```
코드 작성 → DAG 실행 → 에러 발견 (5-10분 소요)
    ↓
코드 수정 → DAG 재실행 → 또 에러 발견 (5-10분 소요)
    ↓
반복... (총 30분 이상 소요)
```

### TDD 방식 (효율적)
```
테스트 작성 → 코드 작성 → 빠른 검증 (10초)
    ↓
에러 발견 → 즉시 수정 → 재검증 (10초)
    ↓
모든 테스트 통과 → DAG 실행 (5분)
    ↓
한 번에 성공! (총 15분)
```

**시간 절약: 50% 이상**

---

## 핵심 개발 프로세스

### 1단계: 구조 검증 (1-2초) ⚡ 가장 빠름

```bash
python3 airflow/dags/csv_to_parquet.py
```

- syntax 에러 즉시 확인
- import 에러 즉시 확인
- DAG 구조 문제 즉시 확인

**언제 사용**: 코드 수정할 때마다

### 2단계: Unit Test (5-10초) ⚡ 매우 빠름

```bash
# Makefile 사용
make quick-test

# 또는 pytest 직접 사용
pytest airflow/dags/tests/test_dag_integrity.py -v
```

- DAG 로딩 확인
- 태스크 의존성 확인
- 순환 참조 확인
- 예상 태스크 수 확인

**언제 사용**: 커밋 전에 항상

### 3단계: 개별 태스크 테스트 (10-30초) ⚡ 빠름

```bash
# 특정 태스크만 실행
airflow tasks test csv_to_parquet_multi_dataset prepare_credentials 2024-01-01

# Makefile 사용
make task-test-prepare
make task-test-transform-orders
```

- 실제 로직 실행
- 외부 연결 테스트 (GCS, Spark 등)
- 에러 핸들링 확인

**언제 사용**: 특정 태스크 수정 후

### 4단계: 전체 DAG 테스트 (1-2분) 🔄 중간

```bash
# 테스트 모드 (DB에 기록 안 함)
airflow dags test csv_to_parquet_multi_dataset 2024-01-01

# Makefile 사용
make dag-test
```

- 전체 플로우 실행
- 태스크 간 데이터 전달 확인
- End-to-end 검증

**언제 사용**: Pull Request 전에

### 5단계: 실제 실행 (5-10분) 🐢 느림

```bash
# 실제 DAG 실행
airflow dags trigger csv_to_parquet_multi_dataset

# Makefile 사용
make dag-trigger
```

- 프로덕션 환경 검증
- 스케줄링 확인
- 최종 검증

**언제 사용**: 배포 후 최종 확인

---

## 실전 시나리오

### 시나리오 1: 새로운 데이터셋 추가

```bash
# 1. Config 수정
vim airflow/dags/common/config.py

# 2. 즉시 검증 (1-2초)
python3 airflow/dags/csv_to_parquet.py

# 3. Unit Test (5-10초)
make quick-test

# 4. 새 태스크 테스트 (10-30초)
airflow tasks test csv_to_parquet_multi_dataset transform_new_dataset 2024-01-01

# 5. 통과하면 커밋
git add .
git commit -m "feat: add new_dataset support"
```

**총 소요 시간: 1분 이내**

### 시나리오 2: 태스크 로직 수정

```bash
# 1. 테스트 먼저 작성 (TDD)
vim airflow/dags/tests/test_tasks/test_gcp_tasks.py

# 2. 테스트 실행 (실패 확인)
pytest airflow/dags/tests/test_tasks/test_gcp_tasks.py -v

# 3. 코드 작성
vim airflow/dags/tasks/gcp_tasks.py

# 4. 테스트 재실행 (통과 확인)
pytest airflow/dags/tests/test_tasks/test_gcp_tasks.py -v

# 5. 전체 테스트
make quick-test

# 6. 개별 태스크 테스트
airflow tasks test csv_to_parquet_multi_dataset move_orders_to_processed 2024-01-01
```

**총 소요 시간: 2-3분**

### 시나리오 3: 에러 디버깅

```bash
# 1. 실패한 태스크 확인
airflow tasks list csv_to_parquet_multi_dataset

# 2. 로그 확인
airflow tasks test csv_to_parquet_multi_dataset <failed_task> 2024-01-01

# 3. 코드 수정
vim airflow/dags/tasks/spark_tasks.py

# 4. 즉시 재테스트 (10초)
airflow tasks test csv_to_parquet_multi_dataset <failed_task> 2024-01-01

# 5. 통과하면 전체 테스트
make quick-test
```

**총 소요 시간: 3-5분** (기존 30분에서 단축)

---

## 체크리스트

### 커밋 전 체크리스트

- [ ] `python3 airflow/dags/csv_to_parquet.py` 통과
- [ ] `make quick-test` 통과
- [ ] 수정한 태스크 `airflow tasks test` 통과
- [ ] 코드 리뷰 완료

### Pull Request 체크리스트

- [ ] 모든 Unit Test 통과
- [ ] `make dag-test` 통과
- [ ] 문서 업데이트 완료
- [ ] CI/CD 파이프라인 통과

### 배포 체크리스트

- [ ] Staging 환경에서 실제 실행 성공
- [ ] 로그 확인
- [ ] 모니터링 대시보드 확인
- [ ] Production 배포

---

## 주요 명령어 치트시트

```bash
# 가장 빠른 검증 (매번 사용)
python3 airflow/dags/csv_to_parquet.py

# Unit Test (커밋 전)
make quick-test

# 전체 테스트
make test

# 개별 태스크 테스트
make task-test-prepare
make task-test-transform-orders

# DAG 전체 테스트
make dag-test

# DAG 실행
make dag-trigger

# 도움말
make help

# 캐시 정리
make clean
```

---

## 디렉토리 구조

```
ecommerce-pipeline/
├── airflow/
│   ├── dags/
│   │   ├── csv_to_parquet.py          # 메인 DAG
│   │   ├── common/
│   │   │   └── config.py              # 설정
│   │   ├── tasks/
│   │   │   ├── gcp_tasks.py           # GCP 태스크
│   │   │   └── spark_tasks.py         # Spark 태스크
│   │   └── tests/                      # ⭐ 테스트
│   │       ├── conftest.py            # pytest 설정
│   │       ├── test_dag_integrity.py  # DAG 구조 테스트
│   │       ├── test_tasks/            # 태스크 단위 테스트
│   │       └── README.md
│   └── test_dag.sh                     # 테스트 스크립트
├── docs/
│   ├── DAG_DEVELOPMENT_PROCESS.md     # ⭐ 전체 개발 프로세스
│   ├── QUICK_START_TESTING.md         # ⭐ 빠른 시작 가이드
│   └── DAG_TESTING_SUMMARY.md         # ⭐ 요약 (이 문서)
└── Makefile                            # ⭐ 편의 명령어
```

---

## 성능 비교표

| 검증 방법 | 소요 시간 | 피드백 속도 | 사용 빈도 |
|-----------|----------|------------|----------|
| Python 실행 | 1-2초 | ⚡⚡⚡⚡⚡ | 매번 |
| Unit Test | 5-10초 | ⚡⚡⚡⚡ | 자주 |
| Task Test | 10-30초 | ⚡⚡⚡ | 가끔 |
| DAG Test | 1-2분 | ⚡⚡ | PR 전 |
| 실제 실행 | 5-10분 | ⚡ | 배포 후 |

---

## 투자 대비 효과

### 초기 투자 (1회)

- 테스트 환경 설정: 10분
- 테스트 코드 작성: 30분
- **총 투자: 40분**

### 매일 절약

- 기존 방식: 30분 × 10회 = 300분
- TDD 방식: 15분 × 10회 = 150분
- **하루 절약: 150분 (2.5시간)**

### ROI

- 첫날부터 투자 회수
- 2일차부터 순수익
- **주간 절약: 12.5시간**

---

## 다음 단계

1. **지금 바로 시작**
   ```bash
   pip install pytest pytest-cov
   make quick-test
   ```

2. **테스트 작성 습관화**
   - 코드 수정 → `python3 csv_to_parquet.py` → `make quick-test`
   - 이 패턴을 습관화하면 개발 속도 2배 향상

3. **CI/CD 연동**
   - GitHub Actions에서 자동 테스트
   - Pull Request마다 자동 검증

4. **모니터링 추가**
   - Airflow 대시보드 활용
   - 알림 설정

---

## 참고 문서

1. [DAG 개발 프로세스 전체](./DAG_DEVELOPMENT_PROCESS.md) - 상세한 개발 가이드
2. [빠른 시작 가이드](./QUICK_START_TESTING.md) - 명령어 레퍼런스
3. [테스트 디렉토리 README](../airflow/dags/tests/README.md) - 테스트 구조 설명

---

## 핵심 메시지

> **"DAG를 실행하기 전에 테스트하라"**
>
> 10초 투자로 10분 절약

**실무에서 가장 중요한 것은 빠른 피드백 루프입니다.**

```
코드 수정 → 즉시 검증 (10초) → 반복
```

이 패턴만 습관화해도 **개발 속도가 2배 이상 향상**됩니다.
