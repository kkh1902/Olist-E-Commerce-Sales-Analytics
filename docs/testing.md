# Testing Guide

## 목표
- 배포 전에 로직/데이터 흐름을 빠르게 검증한다.
- 운영에서는 스모크/품질 게이트로 안전장치를 둔다.

## 기본 폴더 구조 (tree)
```
.
├── airflow/
│   └── dags/
│       └── tests/
│           └── unit/
│               ├── dags/
│               ├── tasks/
│               └── utils/
├── spark/
│   └── tests/
│       └── unit/
│           ├── jobs/
│           ├── transforms/
│           └── utils/
├── tests/
│   ├── integration/
│   │   ├── airflow_spark/
│   │   └── adapters/
│   └── e2e/
│       ├── dags/
│       └── datasets/
├── tests-performance/
│   ├── benchmarks/
│   └── reports/
├── scripts/
│   └── chaos/
├── great_expectations/
│   └── expectations/
└── docs/
    ├── testing.md
    └── chaos-runbook.md
```

## 폴더별 상세 설명

### `airflow/dags/tests/unit/`
- 목적: DAG 정의/의존성/태스크 래핑 로직을 빠르게 검증
- 범위: DAG 로딩, 태스크 개수, 의존성 그래프, 기본 파라미터 검증
- 예시 파일
  - `dags/test_<dag>.py`: DAG 구조 검증
  - `tasks/test_<task>.py`: 태스크 로직 단위 테스트
  - `utils/`: 테스트 헬퍼, 공통 fixture

### `spark/tests/unit/`
- 목적: Spark 변환/정제 로직의 정확성 검증
- 범위: 입력 → 변환 → 출력의 함수 단위 검증
- 예시 파일
  - `jobs/test_<job>.py`: Spark job 함수 테스트
  - `transforms/test_<transform>.py`: 변환 함수 테스트
  - `utils/`: 샘플 데이터 빌더, 공통 fixture

### `tests/integration/` (선택)
- 목적: 컴포넌트 간 연동 검증 (Airflow ↔ Spark, Spark ↔ 저장소)
- 범위: 실제 실행은 최소화하고, 연동 지점의 정상 동작만 확인
- 예시 시나리오
  - Airflow 태스크가 Spark 잡을 정상 호출하는지
  - Spark 결과가 스테이징 경로에 적재되는지

### `tests/e2e/` (선택)
- 목적: 샘플 데이터로 전체 파이프라인 흐름 검증
- 범위: 입력 데이터 준비 → 파이프라인 실행 → 결과 검증
- 예시 시나리오
  - 샘플 입력으로 DAG 전체 실행 후 최종 결과 스키마/건수 확인
  - 실패 케이스 주입 후 에러 처리/알림 확인

### `tests-performance/` (선택)
- 목적: 처리시간/리소스 기준을 벗어나는지 확인
- 범위: Spark 잡 벤치마크/성능 회귀 감지
- 예시 파일
  - `benchmarks/`: 성능 시나리오
  - `reports/`: 실행 결과 리포트

### `scripts/chaos/` (선택)
- 목적: 장애/실패 주입 테스트 스크립트 관리 (운영/스테이징 전용)
- 범위: 네트워크 지연, 권한 차단, 리소스 축소 등 환경 의존 시나리오
- 주의: CI에서는 실행하지 않고 별도 운영 파이프라인/런북으로 실행

### `great_expectations/` (선택)
- 목적: 데이터 품질 기준(null/중복/범위/분포)을 검증
- 범위: GE expectations/config 관리 (pytest와 별도 실행)
- 예시 파일
  - `expectations/`: 기대치/검증 룰 정의

### `docs/chaos-runbook.md` (선택)
- 목적: 장애 시나리오, 실행 절차, 롤백/복구 방법 기록
- 범위: 대상 시스템, 영향 범위, 실행 타이밍, 검증 항목 명시

## 테스트 레벨별 목적
- `unit`: 함수/모듈의 정확성 검증, 빠르고 자주 실행
- `integration`: 연동 지점의 정상 동작 확인
- `e2e`: 전체 흐름 검증, 실행 시간은 길어질 수 있음

## 품질 게이트(선택)
- 목적: "배포/적재 전에 데이터 기준을 만족하는지" 확인
- 일반적으로 프로덕션 직접 접근 대신 **staging 데이터**로 수행
- 도구 예시: Great Expectations, dbt tests

## Contract 테스트(선택)
- 목적: 스키마 변경으로 인한 깨짐을 조기 감지
- 방법: 컬럼/타입/nullable/파티션 키 등의 "기대 스키마"를 고정해 CI에서 검증
 - 실무에서는 dbt tests로 흡수하거나, 스키마 체크 스크립트를 별도 위치에 둠

## 성능/리소스 테스트(선택)
- 목적: Spark 잡의 처리시간/리소스 기준 검증
- 보통 별도 스크립트나 벤치마크 폴더에서 수행

## Chaos/장애 테스트(선택)
- 목적: 장애 상황에서 재시도/복구/알림이 정상 동작하는지 확인
- 관리: `scripts/chaos/` + `docs/chaos-runbook.md`로 운영/문서 분리

## 왜 쓰는지 + 비유
- `unit`: 로직의 정확성을 빠르게 보장; 비유: 나사 하나가 잘 조이는지 확인
- `integration`: 컴포넌트 연결이 정상인지 확인; 비유: 엔진-변속기 맞물림 점검
- `e2e`: 전체 흐름이 목적대로 끝나는지 확인; 비유: 시동부터 주행까지 실제 운행
- `contract`: 스키마 규격이 바뀌는지 감지; 비유: 플러그 규격이 바뀌면 바로 걸림
- `data_quality`: 결과가 기준 품질을 만족하는지 확인; 비유: 출고 전 불량 검사
- `performance`: 처리 시간/자원 기준을 확인; 비유: 연비/최고속도 테스트
- `chaos`: 장애에서도 복구/알림이 되는지 확인; 비유: 브레이크 고장 훈련

## CI 흐름 예시 (GitHub Actions 기준)
1) `unit` 테스트 실행
2) `integration/e2e` 선택 실행
3) (선택) staging 결과에 대해 품질 게이트 실행
4) 통과 시 배포/스케줄 활성화

## 언제 무엇을 추가할까
- 초기 단계: `unit`만으로 시작
- 연동/회귀 리스크가 커질 때: `integration` 추가
- 전체 파이프라인 신뢰가 필요할 때: `e2e` 추가
- 데이터 품질 문제가 자주 발생할 때: 품질 게이트 추가
- 스키마 변경이 잦을 때: contract 추가
