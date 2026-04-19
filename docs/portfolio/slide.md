# E-commerce Data Pipeline 포트폴리오 슬라이드 구성안 (17장)

## Slide 1. 프로젝트 한 줄 소개 + 핵심 문제
- 핵심 메시지: 이 프로젝트는 ETL 자동화보다 장애 대응 속도를 높이는 데 초점을 맞췄다.
- 본문:
  - 프로젝트명: E-commerce Data Pipeline
  - 대상 데이터: Olist 이커머스 CSV
  - 핵심 과제: 실패 원인 식별 지연
  - 목표: 신뢰 가능한 데이터마트 자동 생성
- 시각 요소: Before/After 비교 카드

## Slide 2. 문제 정의 (운영 영향)
- 핵심 메시지: 실패는 발생했지만 실패 위치를 빠르게 특정하기 어려웠다.
- 본문:
  - transform 실패와 DQ 실패 혼재
  - 재실행 시 수작업 의존
  - 장애 복구 리드타임 증가
  - 운영 담당자 컨텍스트 전파 비용 증가
- 시각 요소: 문제-운영영향 매핑 표

## Slide 3. 문제 정의 (비즈니스 영향)
- 핵심 메시지: 운영 지연은 분석 지연으로 직결되며 의사결정 타이밍을 늦춘다.
- 본문:
  - 최신 리포트 제공 지연
  - 지표 신뢰도 저하
  - 재처리 우선순위 혼선
  - 데이터팀 커뮤니케이션 오버헤드 증가
- 시각 요소: 장애 발생부터 보고 지연까지 타임라인

## Slide 4. 의사결정 기준과 트레이드오프
- 핵심 메시지: 복잡도를 일부 수용하더라도 실패 가시성을 높이는 설계를 선택했다.
- 본문:
  - 원칙: raw 보존, temp 분리, processed 승격, rejected 격리
  - failure_stage를 `transform`/`dq`로 강제
  - 실패 메타는 `reason.json`으로 표준화
  - 트레이드오프: 저장 경로/태스크 증가 vs 복구 속도 개선
- 시각 요소: 의사결정 트리

## Slide 5. 아키텍처 개요 (E2E)
- 핵심 메시지: ingestion부터 marts까지 단일 표준 경로를 구성했다.
- 본문:
  - Airflow: orchestration/retry/history
  - Spark(Dataproc): CSV->Parquet 변환
  - GCS: raw/temp/processed/rejected 레이어
  - BigQuery + dbt: 분석 모델 계층화
- 시각 요소: 아키텍처 다이어그램

## Slide 6. 실패 중심 데이터 흐름
- 핵심 메시지: 성공 경로뿐 아니라 실패 경로를 설계의 중심으로 뒀다.
- 본문:
  - 입력: `gs://<bucket>/raw/<dataset>.csv`
  - 중간: `temp/<dataset>/run_id=<run_id_safe>/`
  - 성공: `processed/<dataset>/year=YYYY/month=MM/*.parquet`
  - 실패: `rejected/.../failure_stage=transform|dq/`
  - 모니터링: `monitoring/ge/<dataset>/run_id=.../`
- 시각 요소: 성공/실패 분기 플로우

## Slide 7. Airflow DAG 설계
- 핵심 메시지: 태스크를 실행 순서가 아니라 장애 분석 단위로 분리했다.
- 본문:
  - DAG: `gcs_to_parquet_to_gcs`
  - 태스크: `check_raw -> transform_to_temp -> dq_check -> promote`
  - 실행 모드: `full_load/backfill/incremental`
  - 운영 파라미터: Airflow Variable 기반
- 시각 요소: DAG 그래프와 실패 지점 강조

## Slide 8. Spark 변환 + DQ 게이트
- 핵심 메시지: 변환 성공과 품질 통과를 분리해 잘못된 데이터 승격을 차단했다.
- 본문:
  - Dataproc Batch transform
  - 타입 캐스팅/컬럼 표준화
  - GE 기반 필수값/유니크/허용값 검증
  - DQ 실패 시 processed 승격 금지
- 시각 요소: transform->dq->promote 게이트

## Slide 9. 인사이트 1: reason.json 표준
- 핵심 메시지: 로그보다 구조화된 실패 메타가 복구 속도를 좌우했다.
- 본문:
  - 핵심 필드: stage/type/task_id/run_id/message/row_count
  - 실패 유형별 대응 매뉴얼 연결 용이
  - Slack 알림에 reason 경로 포함
  - 재처리 우선순위 판단 근거 확보
- 시각 요소: reason.json 샘플

## Slide 10. 인사이트 2: BigQuery + dbt 계층
- 핵심 메시지: 모델 계층 분리가 변경 영향 반경을 줄였다.
- 본문:
  - Source: `dev_commerce_dataset`
  - 계층: `staging -> intermediate -> marts`
  - 산출: `fct_orders`, `dim_customers`, `dim_products`
  - seed(`product_category_name_translation`)로 표준 조인
- 시각 요소: dbt lineage + marts PNG 4종
  - `docs/assets/mart_daily_order_kpi.png`
  - `docs/assets/mart_order_status_funnel_daily.png`
  - `docs/assets/mart_payment_type_daily.png`
  - `docs/assets/mart_category_sales_daily.png`

## Slide 11. 인사이트 3: 테스트/품질 게이트
- 핵심 메시지: 사후 장애 분석보다 사전 차단이 운영비용을 낮췄다.
- 본문:
  - DAG import smoke
  - Airflow/Spark unit/integration
  - dbt tests(unique/not_null/consistency)
  - 배포 전 회귀 리스크 차단
- 시각 요소: 테스트 피라미드

## Slide 12. 인사이트 4: 운영 알림
- 핵심 메시지: 알림에 컨텍스트를 넣어야 대응 시간이 단축된다.
- 본문:
  - Slack 성공 알림: raw/temp/processed 파일 수
  - Slack 실패 알림: 실패 태스크/에러/reason 경로
  - rejected 경로 상시 모니터링
  - SLA 위반 시 즉시 경고
- 시각 요소: 성공/실패 알림 메시지 예시

## Slide 13. 인사이트 5: 보안/권한 분리
- 핵심 메시지: dev/prod 권한 분리는 보안뿐 아니라 운영 안정성에도 직접 효과가 있다.
- 본문:
  - SA 분리: `airflow-dev-sa`, `airflow-prod-sa`
  - 버킷/데이터셋 분리
  - 최소 권한 모델 적용
  - 실수 영향 범위 축소
- 시각 요소: 권한 매트릭스

## Slide 14. Looker Studio 대시보드 구조 (KPI + 퍼널)
- 핵심 메시지: 파이프라인 성과는 운영자가 즉시 읽을 수 있는 대시보드 구조로 완성된다.
- 본문:
  - 1행: SLA/성공률/실패건수 KPI 카드
  - 2행: order status funnel 중심 운영 흐름
  - 운영자가 상단 지표와 상태 변화를 한 번에 파악
  - 하단에는 핵심 코멘트만 최소 텍스트로 배치
- 시각 요소: KPI + 퍼널 중심 2영역 레이아웃
  - 1행 KPI: `docs/assets/mart_daily_order_kpi.png`
  - 2행 퍼널: `docs/assets/mart_order_status_funnel_daily.png`

## Slide 15. Looker Studio 대시보드 구조 (결제/카테고리 + SLA)
- 핵심 메시지: 운영 해석을 위해 결제 패턴, 카테고리 매출, SLA를 분리해 보여준다.
- 본문:
  - 결제 타입 분포로 결제 성공 패턴 확인
  - 카테고리 매출로 성과 집중 구간 식별
  - Delivery SLA 지표로 운영 품질 상태 확인
  - Slide 14와 함께 쓰면 운영/비즈니스 관점을 동시 전달 가능
- 시각 요소: 3패널 레이아웃
  - 결제타입: `docs/assets/mart_payment_type_daily.png`
  - 카테고리 매출: `docs/assets/mart_category_sales_daily.png`
  - SLA: `docs/assets/mart_delivery_sla_daily.png`

## Slide 16. Looker Studio 레이아웃 일관화 (자동 정렬 대체)
- 핵심 메시지: 완전 자동 레이아웃은 없지만 규칙 기반 설계로 일관성을 확보할 수 있다.
- 본문:
  - `Theme and layout`에서 캔버스 고정
  - `Arrange` Align/Distribute 활용
  - 컴포넌트 복제로 간격 유지
  - Snap to grid + 동일 X/Y/W/H 수치 정렬
  - 템플릿 페이지 1개 재사용
- 시각 요소: 정렬 전/후 비교

## Slide 17. 최종 회고 + 다음 액션
- 핵심 메시지: 실패를 구조화하면 파이프라인은 운영 가능한 제품으로 전환된다.
- 본문:
  - 회고: failure_stage + reason.json 표준이 가장 큰 효과
  - 회고: 테스트/알림 체계가 재발 방지에 기여
  - 다음: Prometheus/Grafana 대시보드 고도화
  - 다음: 데이터셋 확장 및 비용 최적화
- 시각 요소: What worked / What next 보드
