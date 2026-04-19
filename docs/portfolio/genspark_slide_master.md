# GenSpark 통합 입력본 (Prompt + 상세 Slide)

아래 내용을 그대로 따라 한국어 포트폴리오 슬라이드를 생성해줘.

## 1) 역할/목표
- 너는 데이터 엔지니어 포트폴리오 발표 자료를 만드는 시니어 프레젠테이션 디자이너다.
- 목표는 기술 나열이 아니라 `문제 정의 -> 의사결정 -> 구현 -> 인사이트` 흐름으로 설득하는 것이다.
- 발표 대상은 데이터 엔지니어 면접관/기술 리드/비기술 이해관계자다.

## 2) 프로젝트 사실 (절대 변경 금지)
- 프로젝트명: `E-commerce Data Pipeline` (Olist 데이터 기반)
- 스택: Airflow, Spark(Dataproc Batch), GCS, BigQuery, dbt
- GCS 레이어: `raw / temp / processed / rejected`
- 실패 분리: `failure_stage=transform`, `failure_stage=dq`
- 실패 메타: `reason.json`
- dbt 계층: `staging -> intermediate -> marts`
- 최종 모델: `fct_orders`, `dim_customers`, `dim_products`
- 운영: Slack 성공/실패 알림, dev/prod 권한 분리
- 테스트: DAG import smoke + unit/integration + dbt tests
- 모니터링 확장: Prometheus + Grafana + Loki
- 사용 가능한 시각화 PNG 자산(반드시 활용):
  - `mart_daily_order_kpi.png`
  - `mart_order_status_funnel_daily.png`
  - `mart_payment_type_daily.png`
  - `mart_category_sales_daily.png`
  - `mart_delivery_sla_daily.png`
  - `architecture.png`

## 3) 전체 규칙
- 총 17장으로 생성 (축소 금지)
- 각 슬라이드에 반드시 포함:
  - 제목
  - 핵심 메시지 1문장
  - 본문 3~5개 불릿
  - 시각 요소 제안
- 비중:
  - 문제/영향/원인 최소 40%
  - 인사이트/회고 최소 30%
  - 기술 설명 30% 이내

## 4) 출력 형식
1. 17장 목차를 표로 먼저 출력
2. 이후 아래 템플릿으로 슬라이드별 상세 작성

```text
[Slide N] 제목
- 핵심 메시지:
- 상세 내용:
  - ...
  - ...
  - ...
- 시각 요소:
```

3. 마지막에 아래 2개 추가
- 발표 시 강조 포인트 Top 5
- 면접관 예상 질문 5개 + 답변 키포인트

## 5) 상세 슬라이드 콘텐츠 (고정)

[Slide 1] 프로젝트 한 줄 소개 + 핵심 문제
- 핵심 메시지: 이 프로젝트의 본질은 ETL 자동화가 아니라 장애 대응 속도 개선이다.
- 상세 내용:
  - 프로젝트는 Olist 원천 CSV를 분석 가능한 데이터마트까지 연결하는 End-to-End 파이프라인이다.
  - 기존에는 실패 원인 파악이 느려 운영 리스크가 반복되었다.
  - 설계 목표를 "정확한 처리"보다 "빠른 실패 식별과 복구"에 두었다.
  - 결과적으로 데이터 파이프라인을 배치 작업이 아니라 운영 가능한 제품으로 정의했다.
- 시각 요소: Before/After 비교 (기존 수작업 vs 표준 파이프라인)

[Slide 2] 문제 정의 (운영 영향)
- 핵심 메시지: 가장 큰 문제는 실패의 위치와 원인을 빨리 설명할 수 없었다는 점이다.
- 상세 내용:
  - transform 오류와 DQ 오류가 섞여 보여 1차 분류부터 시간이 소모됐다.
  - 재실행 전략이 표준화되지 않아 같은 실패가 반복되었다.
  - 장애 발생 시 담당자 간 컨텍스트 전달 비용이 컸다.
  - 장애 복구 리드타임이 늘면서 운영 신뢰도가 낮아졌다.
- 시각 요소: 문제-운영영향 매핑 표

[Slide 3] 문제 정의 (비즈니스 영향)
- 핵심 메시지: 운영 지연은 분석 지연으로 이어지고, 이는 의사결정 품질 저하로 연결된다.
- 상세 내용:
  - 최신 주문/고객/상품 지표 갱신 지연
  - 보고서 제공 지연으로 현업 의사결정 타이밍 손실
  - 데이터 신뢰도 저하로 재검증 요청 증가
  - 데이터팀의 반복 커뮤니케이션 비용 증가
- 시각 요소: 장애 발생 -> 리포트 지연 -> 의사결정 지연 타임라인

[Slide 4] 의사결정 기준과 트레이드오프
- 핵심 메시지: 복잡도를 일부 수용하더라도 실패 가시성을 높이는 설계를 선택했다.
- 상세 내용:
  - raw 보존: 재처리 기준점 확보
  - temp 분리: 변환 성공/품질 통과 분리
  - rejected 분리: 실패 유형별 격리
  - reason.json 표준화: 실패 설명 방식 통일
  - 트레이드오프: 경로/태스크 증가 vs 복구 속도 향상
- 시각 요소: 의사결정 트리

[Slide 5] 아키텍처 개요 (E2E)
- 핵심 메시지: ingestion부터 marts까지 계층별 책임을 명확히 나눴다.
- 상세 내용:
  - Airflow: 스케줄, 의존성, 재시도, 이력 관리
  - Spark/Dataproc: CSV->Parquet 변환, 스키마/타입 정리
  - GCS: raw/temp/processed/rejected 저장소 역할 분리
  - BigQuery: 분석 엔진 및 테이블 소비 계층
  - dbt: `staging -> intermediate -> marts` 모델 계층화
- 시각 요소: E2E 아키텍처 다이어그램

[Slide 6] 실패 중심 데이터 흐름
- 핵심 메시지: 성공 경로보다 실패 경로를 먼저 설계해 운영 대응 속도를 높였다.
- 상세 내용:
  - 입력: `gs://<bucket>/raw/<dataset>.csv`
  - 중간: `temp/<dataset>/run_id=<run_id_safe>/`
  - 성공: `processed/<dataset>/year=YYYY/month=MM/*.parquet`
  - 실패: `rejected/.../failure_stage=transform|dq/`
  - 모니터링 결과: `monitoring/ge/<dataset>/run_id=.../`
- 시각 요소: 성공/실패 분기 플로우 + GCS 트리

[Slide 7] Airflow DAG 설계
- 핵심 메시지: DAG는 작업 순서가 아니라 장애 분석 단위로 설계했다.
- 상세 내용:
  - 핵심 DAG: `gcs_to_parquet_to_gcs`
  - 태스크: `check_raw -> transform_to_temp -> dq_check -> promote`
  - 실행 모드: `full_load`, `backfill`, `incremental`
  - 재시도/지연 정책으로 일시 오류 대응
  - Variable 기반으로 환경/룰 변경을 코드 수정 없이 처리
- 시각 요소: DAG 그래프 + 실패 중단 지점

[Slide 8] Spark 변환 + DQ 게이트
- 핵심 메시지: 변환 성공과 품질 통과를 분리해 잘못된 데이터 승격을 방지했다.
- 상세 내용:
  - Dataproc Batch에서 변환 수행
  - 타입 캐스팅/컬럼 정규화 수행
  - GE로 필수값/유니크/허용값 검사
  - DQ 실패 시 processed 승격 차단
  - idempotency(`fail/skip/overwrite`)로 재실행 통제
- 시각 요소: transform -> dq -> promote 게이트

[Slide 9] 인사이트 1: reason.json 표준화
- 핵심 메시지: 로그보다 구조화된 실패 메타가 복구 속도를 좌우했다.
- 상세 내용:
  - 공통 필드: stage/type/task_id/run_id/message/row_count
  - 실패 케이스를 같은 형식으로 저장해 분석 속도 향상
  - Slack 메시지에 reason 경로 포함으로 즉시 추적 가능
  - 재처리 우선순위 판단 근거로 활용 가능
- 시각 요소: reason.json 샘플 + 장애 대응 흐름

[Slide 10] 인사이트 2: BigQuery + dbt 계층
- 핵심 메시지: 모델 계층 분리는 변경 충격을 줄이고 유지보수성을 높였다.
- 상세 내용:
  - Source: `dev_commerce_dataset` raw 테이블
  - Staging: 표준화/정합성 기반 정리
  - Intermediate: 조인/메트릭 중간 계산
  - Marts: `fct_orders`, `dim_customers`, `dim_products`
  - seed 조인으로 상품 카테고리 표준명 관리
- 시각 요소: dbt lineage + 아래 PNG 4개를 한 장에 배치
  - `mart_daily_order_kpi.png`
  - `mart_order_status_funnel_daily.png`
  - `mart_payment_type_daily.png`
  - `mart_category_sales_daily.png`

[Slide 11] 인사이트 3: 테스트/품질 게이트
- 핵심 메시지: 사후 디버깅보다 사전 차단이 운영 비용을 더 크게 줄였다.
- 상세 내용:
  - DAG import smoke로 배포 전 구조 오류 차단
  - Airflow/Spark unit/integration 테스트로 회귀 방지
  - dbt tests로 모델 계약 검증
  - 운영 전 체크리스트 기반 실행으로 휴먼에러 감소
- 시각 요소: 테스트 피라미드 + 릴리즈 게이트

[Slide 12] 인사이트 4: 운영 알림과 장애 대응
- 핵심 메시지: 알림의 핵심은 "발생 사실"이 아니라 "즉시 행동 가능한 정보"다.
- 상세 내용:
  - 성공 알림: raw/temp/processed 파일 수 제공
  - 실패 알림: failed task, error message, reason path 제공
  - rejected 경로 모니터링으로 반복 실패 패턴 추적
  - SLA 위반 시 경고 체계 연동 가능
- 시각 요소: 성공/실패 알림 카드

[Slide 13] 인사이트 5: 보안/권한 분리
- 핵심 메시지: dev/prod 분리는 보안뿐 아니라 운영 안정성을 높이는 핵심 장치다.
- 상세 내용:
  - SA 분리: `airflow-dev-sa`, `airflow-prod-sa`
  - 버킷/데이터셋 분리로 환경 간 영향 차단
  - 최소 권한 원칙으로 오작동 범위 축소
  - 장애 시 영향 반경이 작아 복구 부담 감소
- 시각 요소: 권한 매트릭스 표

[Slide 14] Looker Studio 대시보드 구조
- 핵심 메시지: 운영 데이터는 대시보드 소비 구조까지 설계해야 의미가 완성된다.
- 상세 내용:
  - 상단 KPI: 성공률, 실패건수, SLA 준수율
  - 중단 차트: order status funnel 중심 흐름
  - 한 장에서 KPI와 상태 전이를 동시에 전달
  - 텍스트는 최소화하고 차트 중심으로 구성
- 시각 요소: KPI + 퍼널 2영역 레이아웃
  - KPI 영역: `mart_daily_order_kpi.png`
  - 상태 퍼널 영역: `mart_order_status_funnel_daily.png`

[Slide 15] Looker Studio 대시보드 구조 (결제/카테고리 + SLA)
- 핵심 메시지: 결제/상품성과/SLA를 별도 장으로 분리해 시각적 과밀을 해소한다.
- 상세 내용:
  - 결제 타입 분포로 결제 패턴 확인
  - 카테고리 매출로 성과 집중 구간 파악
  - SLA 차트로 운영 품질 상태 확인
  - Slide 14와 함께 보면 운영+비즈니스 관점을 동시에 해석 가능
- 시각 요소: 3패널 레이아웃
  - 결제 유형 영역: `mart_payment_type_daily.png`
  - 카테고리 매출 영역: `mart_category_sales_daily.png`
  - SLA 영역: `mart_delivery_sla_daily.png`

[Slide 16] Looker Studio 레이아웃 일관화 (자동 정렬 대체)
- 핵심 메시지: 완전 자동 레이아웃은 제한적이며, 규칙 기반 정렬이 실무 해법이다.
- 상세 내용:
  - `Theme and layout`에서 캔버스 크기 먼저 고정
  - `Arrange` Align/Distribute로 간격/정렬 통일
  - 컴포넌트 복제로 간격 규칙 재사용
  - Snap to grid + 동일 X/Y/W/H 수치 입력
  - 템플릿 페이지 1개를 복제해 페이지 일관성 유지
- 시각 요소: 정렬 전/후 비교

[Slide 17] 최종 회고 + 다음 액션
- 핵심 메시지: 가장 큰 학습은 실패를 구조화하면 파이프라인이 운영 가능한 제품이 된다는 점이다.
- 상세 내용:
  - 실패 단계 표준화가 장애 대응 품질을 결정
  - reason.json 계약이 커뮤니케이션 비용 절감
  - 다음 단계: Prometheus/Grafana 기반 대시보드 고도화
  - 다음 단계: 데이터셋 확장, 비용/성능 최적화
- 시각 요소: What Worked / What Next 보드

## 6) 금지사항
- 프로젝트에 없는 기술 임의 추가 금지
- 측정되지 않은 수치를 확정 성과처럼 표현 금지
- 추상 문장만 나열 금지 (경로, DAG, 모델명, failure_stage 명시)
- 기술 소개 슬라이드 반복 금지
- 위에 제공한 PNG 자산을 무시하고 임의 이미지로 대체 금지
