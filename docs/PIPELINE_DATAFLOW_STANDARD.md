# CSV -> Parquet 파이프라인 표준 설계 (Raw/Temp/Processed/Rejected)

## 목적
- `hello.py` 연습 단계에서 실무형 구조로 확장 가능한 표준 플로우를 정의한다.
- `CSV -> Parquet -> DQ -> Processed` 경로에서 성공/실패를 명확히 분리한다.

## 핵심 원칙
- `raw`: 원본 보존 (재처리 기준점)
- `temp`: 변환 성공 데이터의 임시 저장소 (DQ 전)
- `processed`: DQ 통과 데이터만 저장
- `rejected`: 실패 데이터/실패 메타데이터 저장
- 역할 분리:
  - Spark: 변환/기본 타입 정리
  - Great Expectations: 데이터 품질 검증
  - dbt: 모델 계약(스키마/의미) 확정 및 테스트

## 전체 플로우
```text
raw(csv)
  -> transform + cast
  -> temp(parquet)
  -> DQ(GE)
     -> pass: processed
     -> fail: rejected

transform 실패 시:
  -> rejected(meta only) + DAG fail
```

## 플로우 그래프 (Mermaid)
```mermaid
flowchart TD
    A[raw csv] --> B[Transform + Type Casting]
    B -->|success| C[temp parquet]
    B -->|fail| T1[rejected failure_stage=transform meta]
    T1 --> T2[Slack Alert]
    T2 --> T3[DAG Fail]

    C --> D[GE DQ Check]
    D -->|pass| E[processed year month partition]
    D -->|fail| F[rejected failure_stage=dq data + meta]
    F --> G[Slack Alert]
    G --> H[DAG Fail]

    E --> I[Write Metrics]
    I --> J[Cleanup temp]
```

## GCS 폴더 구조 (권장)
```text
gs://<bucket>/
  raw/<dataset>/*.csv
  temp/<dataset>/run_id=<run_id_safe>/*.parquet
  processed/<dataset>/year=YYYY/month=MM/*.parquet
  rejected/<dataset>/run_id=<run_id_safe>/failure_stage=transform/meta/reason.json
  rejected/<dataset>/run_id=<run_id_safe>/failure_stage=dq/data/*.parquet
  rejected/<dataset>/run_id=<run_id_safe>/failure_stage=dq/meta/reason.json
  monitoring/ge/<dataset>/run_id=<run_id_safe>/{validation_result.json,data_docs/}
```

## run_id 고정 규칙
- `run_id`는 Airflow 기본값을 사용한다.
  - 예: `manual__2026-02-19T10:00:00+00:00`
- GCS 경로에는 `run_id_safe`를 사용한다.
  - 권장: `:` -> `_` 치환
  - 예: `manual__2026-02-19T10_00_00+00_00`
- 적용 위치:
  - `temp/`, `rejected/`, `monitoring/` 경로

### `run_id_safe` 생성 예시 (Python)
```python
def to_run_id_safe(run_id: str) -> str:
    return run_id.replace(":", "_")
```

## GCS 구조 그래프 (Mermaid)
```mermaid
flowchart LR
    B[gs://bucket] --> R[raw dataset csv]
    B --> T[temp dataset run_id parquet]
    B --> P[processed dataset year month parquet]
    B --> X[rejected dataset run_id failure_stage]
    B --> M[monitoring ge dataset run_id]

    T -->|DQ pass| P
    T -->|DQ fail| X
    R -->|transform fail meta only| X
```

## 파티션 기준
- 기본: `year/month`
- 기준 컬럼: 이벤트 시간(`order_purchase_timestamp` 등)
- 이유:
  - 월 단위 조회/재처리에 유리
  - 과도한 small files 방지

## 타입 캐스팅 기준
- 최소 캐스팅은 `processed` 이전에 수행:
  - `object` -> 의미에 맞는 `string/int/timestamp/...`
  - 날짜/시간 -> `timestamp` 또는 `date`
  - 금액 -> `decimal`
  - ID/코드/우편번호 -> `string` 권장
- 주의:
  - 우편번호는 계산 대상이 아니므로 `int`보다 `string`이 안전

## 실패 처리 기준
1. Transform 실패 (`raw -> temp` 실패)
- 일반적으로 데이터 파일은 생성되지 않음
- `rejected/.../failure_stage=transform/meta/reason.json`에 실패 메타데이터 저장
- DAG 실패 처리

2. DQ 실패 (`temp` 생성 후 검증 실패)
- `temp` 데이터 -> `rejected/.../failure_stage=dq/data/`
- 실패 사유 -> `rejected/.../failure_stage=dq/meta/reason.json`
- `processed` 승격 금지

## `reason.json` 스키마 고정
### 필수 필드
| 필드 | 타입 | 설명 |
|---|---|---|
| `version` | string | 메타 스키마 버전 (`1.0`) |
| `dataset` | string | 데이터셋 이름 |
| `failure_stage` | string | `transform` 또는 `dq` |
| `failure_type` | string | 실패 유형 (`cast_error`, `expectation_failed` 등) |
| `dag_id` | string | Airflow DAG ID |
| `task_id` | string | Airflow Task ID |
| `run_id` | string | Airflow run_id (safe 값 권장) |
| `event_ts_utc` | string | 실패 시각(UTC ISO8601) |
| `message` | string | 실패 요약 메시지 |
| `row_count_in` | integer | 입력 row 수 |
| `row_count_out` | integer | 출력 row 수 |

### 권장 필드
| 필드 | 타입 | 설명 |
|---|---|---|
| `source_path` | string | 원본 경로 |
| `temp_path` | string | temp 경로 |
| `rejected_path` | string | rejected 경로 |
| `cast_failed_rows` | integer | cast 실패 row 수 |
| `dq_rule` | string/null | 실패한 DQ 룰명 |
| `retryable` | boolean | 재시도 가능 여부 |
| `owner` | string | 책임 팀/오너 |

### 예시
```json
{
  "version": "1.0",
  "dataset": "orders",
  "failure_stage": "dq",
  "failure_type": "expectation_failed",
  "dag_id": "csv_to_parquet_multi_dataset",
  "task_id": "dq_ge_check_orders",
  "run_id": "manual__2026-02-19T10_00_00+00_00",
  "event_ts_utc": "2026-02-19T10:03:22Z",
  "message": "GE expectation failed: order_id not null",
  "row_count_in": 99441,
  "row_count_out": 99441,
  "cast_failed_rows": 0,
  "dq_rule": "expect_column_values_to_not_be_null(order_id)",
  "retryable": false,
  "owner": "data-platform"
}
```

## Airflow Task 구성 예시
- `check_raw`
- `transform_to_temp`
- `validate_temp_basic`
- `dq_ge_check`
- `move_to_processed` (DQ pass only)
- `move_to_rejected` (DQ fail only)
- `notify_failure`
- `cleanup_temp`

## Processed 승격 정책 (운영안)
### 승격 조건
- `transform_to_temp` 성공
- (권장) `dq_ge_check` 통과

### 승격 대상
- 입력: `temp/<dataset>/run_id=<run_id_safe>/*.parquet`
- 출력: `processed/<dataset>/year=YYYY/month=MM/*.parquet`

### 검증 조건
- `temp_object_count == processed_object_count`
- 파일 크기 0 bytes 금지
- 가능하면 `row_count_in == row_count_out` 메타 검증

### 실패 처리
- 승격 실패 시 `rejected/.../failure_stage=promote/meta/reason.json` 기록
- DAG 실패 + Slack 알림

### 재실행(idempotency) 정책
- 운영 기본값: `overwrite` 또는 `skip` 중 하나를 고정
- 동일 `run_id` 재실행 시 정책에 맞게 동작하도록 구현

## DAG 분리 전략 (권장)
### 1단계 DAG: `gcs_csv_to_parquet`
- 범위: `raw -> temp` (CSV를 Parquet로 변환)
- 목적: 변환 로직만 빠르게 검증/운영

### 2단계 DAG: `gcs_to_parquet_to_gcs`
- 범위: `temp -> dq -> processed/rejected`
- 목적: 품질검증/승격/격리 운영

> 결론: 초기에는 DAG를 분리해 디버깅/운영을 단순화하고, 안정화 후 필요하면 단일 DAG로 통합한다.

## 모니터링 최소 항목
- DAG/Task 성공률
- 최신 파티션 생성 여부
- raw vs processed row count 차이
- cast 실패율
- GE 실패율(룰별)

## DQ 임계치 기준 (기본안)
| 항목 | 계산식 | 기준 | 조치 |
|---|---|---|---|
| cast 실패율 | `cast_failed_rows / row_count_in` | `> 1%` | DAG 실패 |
| row count 차이율 | `abs(row_count_out-row_count_in) / row_count_in` | `> 5%` | 경고 알림 |
| 필수 컬럼 null 비율 | `null_rows / row_count_out` | `> 0%` (PK/핵심키) | DAG 실패 |
| DQ 룰 실패 개수 | `failed_expectations` | `>= 1` (critical 룰) | DAG 실패 |
| 최신 파티션 지연 | 배치 기준 시각 대비 | `> 2h` | 경고 알림 |

> 위 기준은 초기 운영용 기본값이다. 데이터 특성에 따라 단계적으로 조정한다.

## SLA/운영 약속 기준 (기본안)
| 항목 | 기준 | 위반 시 조치 |
|---|---|---|
| 배치 완료 SLA | DAG 시작 후 `2시간` 내 완료 | SLA miss 경고 + Slack 알림 |
| Freshness SLA | 매일 `09:00` 전 당일 `processed` 파티션 생성 | 경고 + 온콜 알림 |
| 알림 SLA | 실패 발생 후 `5분` 내 Slack 전송 | 알림 실패 이벤트 별도 기록/경고 |
| 복구 SLA (P1) | `1시간` 내 임시 복구 | 즉시 에스컬레이션 |
| 복구 SLA (P2) | `4시간` 내 복구 | 이슈 트래킹 + 우선순위 조정 |
| 재처리 시작 SLA | 실패 run 발생 후 `30분` 내 재처리 시작 | 담당자 할당/알림 |
| 재처리 완료 SLA | 재처리 시작 후 `4시간` 내 완료 | 운영 보고 |
| 월간 배치 성공률 | `>= 99%` | 기준 미달 시 RCA 작성 |

### Airflow 적용 포인트
- DAG 기본 인자에 `sla=timedelta(hours=2)` 설정
- `sla_miss_callback`으로 Slack 경고 연결
- `on_failure_callback`으로 실패 즉시 알림

## Lifecycle 정책 (고정안)
| 경로 | 보관 기간 | 목적 |
|---|---|---|
| `temp/` | 7일 | 재실행용 임시 버퍼 |
| `monitoring/ge/` | 30일 | 검증 이력/리포트 |
| `rejected/` | 90일 | 원인 분석/재처리 판단 |
| `processed/` | 400일 이상 또는 무기한 | 분석/서빙 데이터 |
| `raw/` | 최소 1년, 가능하면 무기한 | 감사/재처리 기준점 |

## 운영 고정값 체크리스트
- [ ] `run_id_safe` 생성 규칙 코드로 고정
- [ ] `reason.json` 필수 필드 누락 시 저장 실패 처리
- [ ] `temp`/`rejected`/`monitoring` lifecycle rule 적용
- [ ] DQ 실패 데이터는 `processed` 승격 금지

## 한 줄 요약
- `processed`는 "검증 통과 데이터"만 유지하고, 실패는 `rejected`에서 단계별(`transform`, `dq`)로 분리 관리한다.
