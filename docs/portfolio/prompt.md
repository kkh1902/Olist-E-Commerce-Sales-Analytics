# GenSpark 프롬프트 (그대로 복붙)

아래 요구사항을 정확히 지켜서 한국어 발표용 슬라이드를 만들어줘.

## 역할
- 너는 데이터 엔지니어 포트폴리오 발표 자료를 만드는 시니어 프레젠테이션 디자이너다.
- 목적은 기술 나열이 아니라 `문제 정의 -> 의사결정 -> 구현 -> 인사이트` 흐름으로 설득하는 것이다.

## 프로젝트 사실 (절대 변경 금지)
- 프로젝트명: `E-commerce Data Pipeline` (Olist 데이터 기반)
- 스택: Airflow, Spark(Dataproc Batch), GCS, BigQuery, dbt
- GCS 레이어: `raw / temp / processed / rejected`
- 실패 분리 키: `failure_stage=transform`, `failure_stage=dq`
- 실패 메타: `reason.json` 표준화
- 모델 계층: dbt `staging -> intermediate -> marts`
- 최종 모델 예시: `fct_orders`, `dim_customers`, `dim_products`
- 운영: Slack 성공/실패 알림, dev/prod 권한 분리
- 테스트: DAG import smoke + unit/integration + dbt tests
- 모니터링 확장: Prometheus + Grafana + Loki

## 가장 중요한 메시지
- 이 프로젝트의 본질은 ETL 자동화가 아니라 실패 대응 속도 개선이다.
- 기술 선택은 문제 정의 이후에 이루어졌다.
- 가장 큰 학습은 실패를 로그가 아닌 구조(경로/메타/계약)로 관리해야 한다는 점이다.

## 슬라이드 수와 구성
- 총 `17장`으로 만들어라. (더 적게 만들지 말 것)
- 각 슬라이드는 반드시 아래 4개를 포함:
  - 제목
  - 핵심 메시지 1문장
  - 본문 3~5개 불릿
  - 시각 요소 제안 1개

## 슬라이드 순서 (고정)
1. 프로젝트 한 줄 소개 + 핵심 문제
2. 문제 정의(운영 영향)
3. 문제 정의(비즈니스 영향)
4. 의사결정 기준과 트레이드오프
5. 아키텍처 개요(E2E)
6. 실패 중심 데이터 흐름(raw->temp->processed/rejected)
7. Airflow DAG 설계 및 실행 모드
8. Spark 변환 + DQ 게이트
9. reason.json 표준화 인사이트
10. BigQuery + dbt 모델 계층 인사이트
11. 테스트/품질 게이트 인사이트
12. 운영 알림/장애 대응 인사이트
13. 보안/권한 분리 인사이트
14. Looker Studio 대시보드 구조 (KPI + 퍼널)
15. Looker Studio 대시보드 구조 (결제/카테고리 + SLA)
16. Looker Studio 레이아웃 일관화 방법(자동 정렬 대체)
17. 최종 회고 + 다음 액션

## Looker Studio 슬라이드 필수 반영 내용 (14~16장)
- Looker Studio에는 전체 자동 레이아웃 기능이 제한적이라는 점 명시
- 실무 대안 포함:
  - `Theme and layout`에서 캔버스 크기 고정
  - `Arrange`의 Align/Distribute 활용
  - 컴포넌트 복제로 간격 일관화
  - Snap to grid + 동일 X/Y/W/H 수치 정렬
  - 템플릿 페이지 1개를 기준으로 재사용

## 비중 규칙
- 전체 내용의 최소 40%: 문제/원인/영향
- 전체 내용의 최소 30%: 인사이트/회고/재사용 원칙
- 기술 설명은 30% 이내로 제한

## 출력 형식 (엄격)
1. 먼저 17장 목차를 표로 출력
2. 그 다음 슬라이드별 상세를 아래 템플릿으로 반복

```text
[Slide N] 제목
- 핵심 메시지:
- 본문:
  - ...
  - ...
  - ...
- 시각 요소:
```

3. 마지막에 아래 2개 섹션 추가
- 발표 시 강조 포인트 Top 5
- 면접관 예상 질문 5개 + 답변 키포인트

## 금지사항
- 프로젝트에 없는 기술/성과를 임의 추가 금지
- 측정되지 않은 수치를 확정 성과처럼 표현 금지
- 추상 문장만 나열 금지 (경로, DAG, 모델명, failure_stage 등 구현 요소 명시)
- 기술 소개형 슬라이드만 반복 금지
