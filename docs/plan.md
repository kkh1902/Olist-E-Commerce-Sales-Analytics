# 프로젝트 실행 계획

## Phase 1: 환경 설정
- [ ] GCP 프로젝트 생성 및 서비스 계정 설정
- [ ] 로컬 개발 환경 구성 (Python, Spark, Terraform 설치)
- [ ] GCP CLI 인증 설정

## Phase 2: 인프라 구축 (Terraform)
- [ ] GCS 버킷 생성 (raw, processed, analytics)
- [ ] BigQuery 데이터셋 생성
- [ ] 서비스 계정 및 IAM 권한 설정
- [ ] Terraform 상태 관리 설정

## Phase 3: 데이터 수집 (Airflow)
- [ ] Airflow 환경 설정 (Docker Compose)
- [ ] Olist 데이터셋 다운로드 DAG 작성
- [ ] GCS 업로드 DAG 작성
- [ ] 스케줄링 설정

## Phase 4: 데이터 처리 (Spark)
- [ ] Spark 세션 설정
- [ ] 원시 데이터 정제 스크립트 작성
- [ ] 데이터 조인 및 변환 로직 구현
- [ ] Parquet 형식으로 GCS 저장

## Phase 5: 데이터 모델링 (dbt)
- [ ] dbt 프로젝트 초기화
- [ ] staging 모델 작성
- [ ] mart 모델 작성 (고객, 주문, 상품 분석)
- [ ] 데이터 품질 테스트 작성
- [ ] 문서화

## Phase 6: 데이터 웨어하우스 (BigQuery)
- [ ] 테이블 파티셔닝 설정
- [ ] 클러스터링 설정
- [ ] 분석 쿼리 작성

## Phase 7: 시각화 (Looker Studio)
- [ ] BigQuery 연결
- [ ] 대시보드 설계
- [ ] 주요 KPI 시각화
  - 일별/월별 매출 추이
  - 카테고리별 판매 현황
  - 고객 세그먼트 분석
  - 지역별 주문 분포

## Phase 8: 마무리
- [ ] 문서화 완료
- [ ] 파이프라인 테스트
- [ ] README 업데이트
