# E-commerce Data Pipeline

이 저장소는 Olist 이커머스 데이터를 대상으로 한 End-to-End 데이터 파이프라인입니다.  
주요 목적은 `원천 CSV -> 정제/검증 -> 데이터마트`까지 일관된 경로를 구성해 분석 가능한 데이터셋을 안정적으로 제공하는 것입니다.

## 0. Business Problem Summary

- 매출 변동이 발생했을 때 원인(주문수/객단가/취소율)을 빠르게 분리하기 어려움
- 어떤 카테고리가 성장을 주도하는지, 카테고리 믹스가 어떻게 변하는지 파악이 어려움
- 결제수단 변화와 배송 지연 이슈를 운영 성과와 연결해 보기 어려움
- 주문 처리 퍼널에서 어느 상태가 병목인지 직관적으로 식별하기 어려움

## 1. What This Project Solves

- 분산된 원천 CSV를 표준 스키마로 정리
- 배치 처리 중 오류를 단계별로 분리(변환 실패 vs 품질 실패)
- BigQuery 분석용 모델(`staging -> intermediate -> marts`) 자동 생성
- 반복 실행 가능한 인프라/워크플로 제공

## 2. Detailed Architecture

![Pipeline Architecture](docs/assets/architecture.png)

## 3. Dashboard Snapshots

주요 mart 기반 차트 스냅샷입니다.

### 3.1 Daily Order KPI
![mart_daily_order_kpi](docs/assets/mart_daily_order_kpi.png)
- 목적: 주문 퍼널의 핵심 지표(주문수, GMV, AOV, 취소율, 배송완료율)를 일 단위로 모니터링합니다.
- 활용: 특정 기간의 매출 하락/취소율 급등 구간을 빠르게 탐지하고 원인 분석 출발점으로 사용합니다.

### 3.2 Category Sales Daily
![mart_category_sales_daily](docs/assets/mart_category_sales_daily.png)
- 목적: 카테고리별 매출 추이와 비중을 비교해 상품군 성과를 파악합니다.
- 활용: Top 카테고리 집중도, 시즌성 패턴, 카테고리 믹스 변화(구성비)를 확인합니다.

### 3.3 Payment Type Daily
![mart_payment_type_daily](docs/assets/mart_payment_type_daily.png)
- 목적: 결제수단별 매출/건수 흐름을 통해 결제 행동 변화를 분석합니다.
- 활용: 특정 결제수단 의존도, 프로모션 효과, 결제 실패 영향 구간을 점검합니다.

### 3.4 Delivery SLA Daily
![mart_delivery_sla_daily](docs/assets/mart_delivery_sla_daily.png)
- 목적: 배송 완료 주문수와 지연률을 통해 운영 품질(SLA) 상태를 추적합니다.
- 활용: 지연률 상승 시점과 물류 병목 구간을 식별해 운영 대응 우선순위를 정합니다.

### 3.5 Order Status Funnel Daily
![mart_order_status_funnel_daily](docs/assets/mart_order_status_funnel_daily.png)
- 목적: 주문 상태별 건수 분포를 시계열로 확인해 퍼널 전환 상태를 진단합니다.
- 활용: 상태 누적(예: invoiced/processing 정체) 발생 시 재고·물류·결제 단계 이슈를 추적합니다.

## Business Problems, Solutions, and Insights

### 문제 1. 매출 변동의 원인(주문수/객단가/취소율) 분리가 어려움
- 해결: `mart_daily_order_kpi`를 구축해 핵심 KPI(`order_count`, `gmv`, `aov`, `cancel_rate`, `delivered_rate`)를 일 단위로 통합 관리.
- 인사이트:
  - `mart_daily_order_kpi` / `일별 주문 KPI`: 매출 하락 구간에서 주문수 감소인지 취소율 증가인지 원인 분리 가능.

### 문제 2. 어떤 카테고리가 성장을 주도하는지 불명확함
- 해결: `mart_category_sales_daily`로 카테고리별 매출 추이/비중/Top N 분석 체계를 표준화하고, 금액은 `USD = BRL * 0.20`로 통일.
- 인사이트:
  - `mart_category_sales_daily` / `카테고리별 일 매출 추이 (USD)`: 시즌성과 카테고리 집중도 확인.
  - `mart_category_sales_daily` / `카테고리 매출 비중 (USD, %)`: 매출 믹스 변화(비중 확대/축소) 파악.
  - `mart_category_sales_daily` / `Top 10 카테고리 매출 (USD)`: 집중 투자 카테고리 우선순위 도출.

### 문제 3. 결제수단 변화와 배송 품질 이슈를 운영 관점에서 연결해 보기 어려움
- 해결: 결제(`mart_payment_type_daily`)와 배송 SLA(`mart_delivery_sla_daily`)를 분리 마트로 운영해 시계열 추적.
- 인사이트:
  - `mart_payment_type_daily` / `결제수단별 일 매출 추이 (USD)`: 결제수단 의존도/프로모션 영향 구간 식별.
  - `mart_delivery_sla_daily` / `일별 배송 지연률 추이`: 지연률 급등 시점 기반 물류 병목 감지.

### 문제 4. 주문 처리 퍼널의 병목 단계가 직관적으로 보이지 않음
- 해결: `mart_order_status_funnel_daily`로 상태별 주문 건수를 일 단위로 집계해 퍼널 흐름 시각화.
- 인사이트:
  - `mart_order_status_funnel_daily` / `일별 주문상태 건수 추이`: 특정 상태 누적(정체) 시점 탐지.
  - `mart_order_status_funnel_daily` / `주문상태 비중 (누적)`: 병목 단계의 상대 비중 변화 추적.

### 2.1 Component Responsibilities

1. Airflow
- 배치 실행 스케줄링 및 태스크 의존성 관리
- ingest/transform/load/dbt 단계 orchestration
- 재시도, 실패 알림, 실행 이력 관리

2. Spark
- CSV -> Parquet 변환
- 스키마 캐스팅 및 컬럼 정리
- 대용량 처리 및 데이터 품질 검증 로직 수행

3. GCS
- 레이어별 스토리지 분리(`raw`, `processed`, `rejected`)
- 실패 데이터와 메타데이터를 보존해 재처리 가능성 확보

4. BigQuery
- source/raw 테이블 저장
- dbt 모델 실행 대상 엔진
- 분석/리포팅 쿼리 종착지

5. dbt
- SQL 기반 계층형 모델링
- 데이터 테스트(`not_null`, `unique` 등)
- lineage/의존성 기반 재현 가능한 변환 파이프라인 제공

### 2.2 Data Contracts (Current)

1. Source Contract
- dataset: `dev_commerce_dataset`
- expected source identifiers:
  - `olist_orders_dataset`
  - `olist_customers_dataset`
  - `olist_order_items_dataset`
  - `olist_order_payments_dataset`
  - `olist_products_dataset`

2. Seed Contract
- `product_category_name_translation`
- `product_category_name`는 unique/not_null 이어야 함

3. Mart Contract
- `fct_orders`: 주문 단위 핵심 지표
- `dim_customers`: 고객 속성 + 주문 집계
- `dim_products`: 상품 속성 + 판매 집계

### 2.3 Failure Isolation Strategy

1. Transform Failure
- 원인: 파싱/캐스팅/변환 로직 오류
- 처리: `rejected/failure_stage=transform`로 격리

2. Data Quality Failure
- 원인: null/범위/형식 등 품질 규칙 위반
- 처리: `rejected/failure_stage=dq`로 격리

3. Warehouse/Model Failure
- 원인: BigQuery 적재 누락, source 테이블 부재, SQL 오류
- 처리: Airflow/dbt 로그에서 단계별 즉시 식별 가능

### 2.4 Execution Boundaries

1. Ingestion Boundary
- 입력: local/external CSV
- 출력: GCS raw 객체

2. Processing Boundary
- 입력: GCS raw CSV
- 출력: GCS processed parquet + rejected artifacts

3. Modeling Boundary
- 입력: BigQuery source/raw + seed
- 출력: dbt staging/intermediate/marts

### 2.5 Operational Checklist

1. Airflow 실행 전
- GCP 인증/권한 확인
- 버킷 경로 및 dataset 변수 확인

2. dbt 실행 전
- source 테이블 존재 여부 확인 (`bq ls`)
- `dbt seed` 선행

3. 배포/운영 시
- 실패 경로(`rejected`) 모니터링
- marts row count/핵심 KPI 증감 모니터링

## 4. Repository Structure

```text
ecommerce-pipeline/
├── airflow/      # DAG, orchestration, ingestion/transform Python code
├── spark/        # Spark jobs, test code, development guide
├── dbt/          # dbt workspace + project(ecommerce_pipeline)
├── terraform/    # GCP IaC
├── data/         # local raw CSV, EDA notebook, ERD
└── docs/         # runbook, testing guide, pipeline standards
```

컴포넌트별 README:
- `dbt/README.md`
- `dbt/ecommerce_pipeline/README.md`
- `spark/README.md`
- `terraform/README.md`
- `data/README.md`
- `docs/README.md`

## 5. Tech Stack

- Cloud: GCP (GCS, BigQuery)
- Orchestration: Apache Airflow
- Processing: Apache Spark
- Transformation: dbt (BigQuery adapter)
- IaC: Terraform
- Packaging/Env: `uv`, Python virtual environments

## 6. Data Layers and Modeling

dbt 모델링은 다음 3계층으로 구성됩니다.

1. `staging`
- source 테이블 표준화
- 컬럼명 정리, 타입 캐스팅
- seed 조인용 기본 키 정합성 확보

2. `intermediate`
- 비즈니스 집계/조인 로직 분리
- marts에서 재사용할 중간 메트릭 계산

3. `marts`
- 최종 분석 테이블
- 예: `fct_orders`, `dim_customers`, `dim_products`

## 7. End-to-End Run Order

아래 순서를 기준으로 실행합니다.

```bash
# 0) 의존성 설치 (루트에서)
uv sync

# 1) raw 데이터 적재 (Airflow/Spark 경로 사용)
#    - Local CSV -> GCS raw
#    - Transform + DQ -> GCS processed/rejected
#    - BigQuery source table 생성/적재

# 2) dbt 실행
cd dbt/ecommerce_pipeline
dbt seed
dbt build
```

레이어별 개별 실행:

```bash
dbt build --select staging
dbt build --select intermediate
dbt build --select marts
```

## 8. Local Development Quick Commands

```bash
# 전체 변경 상태 확인
git status

# dbt 노드 확인
cd dbt/ecommerce_pipeline
dbt ls --select staging
dbt ls --select intermediate
dbt ls --select marts
```

Airflow/Spark 상세 명령은 각각의 모듈 README와 `docs/` 가이드를 참고하세요.

## 9. Configuration and Secrets

- 환경 파일: `.env.dev`, `.env.prod`, `.env.example`
- 민감정보: `cred/` (Git ignore 대상)
- GCP 인증: 서비스 계정 키 또는 ADC(Application Default Credentials)

주의:
- 자격증명 파일, 개인 키, 로컬 설정 파일은 커밋하지 않습니다.
- `.gitignore` 정책을 변경할 때 민감 정보 패턴이 유지되는지 확인하세요.

## 10. Common Failure Cases

1. `dbt build`에서 `source table not found`
- 원인: BigQuery에 raw/source 테이블이 아직 없음
- 조치: Airflow/Spark 적재 단계 선행 후 재실행

2. 파이프라인은 성공했는데 marts 값이 비정상
- 원인: intermediate 집계 로직 또는 source 타입 불일치
- 조치: `staging` 모델 결과와 `intermediate` 메트릭을 단계별 검증

3. Airflow DAG import 실패
- 원인: 의존성/경로 문제 또는 모듈 import 오류
- 조치: `docs/` 테스트 가이드 기준으로 DAG import test부터 실행

## 11. Current Status Reference

현재 dbt 프로젝트는 다음을 포함합니다.

- Source 정의 (`models/staging/sources.yml`)
- Seed 정의 (`seeds/product_category_name_translation.csv`)
- Staging 모델 5개
- Intermediate 모델 3개
- Mart 모델(일별 KPI/카테고리 매출/결제유형/배송 SLA/주문상태 퍼널 포함)
- 모델/시드 테스트(`schema.yml`)

## 12. Next Recommended Steps

1. BigQuery source 테이블 자동 생성/적재를 DAG 태스크로 고정
2. `tests/` singular test 추가(핵심 비즈니스 규칙 검증)
3. marts 기반 KPI 리포트 쿼리/뷰 템플릿 추가
