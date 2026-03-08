# E-commerce Data Pipeline 발표 대본 (17장)

## Slide 1
이 프로젝트의 핵심은 ETL 자동화가 아니라 장애 대응 속도를 높이는 것입니다.  
실패했을 때 어디서 왜 실패했는지 빠르게 설명 가능한 구조를 만드는 데 집중했습니다.

## Slide 2
운영에서 가장 큰 문제는 transform 실패와 DQ 실패가 섞여 보였다는 점입니다.  
실패 원인 식별이 늦어지고 재처리가 반복적으로 비효율적이었습니다.

## Slide 3
이 운영 문제는 비즈니스 지연으로 바로 이어졌습니다.  
리포트 신뢰도와 업데이트 타이밍이 흔들리면 의사결정도 늦어집니다.

## Slide 4
그래서 설계의 기준을 기술 스택이 아닌 실패 처리 원칙에 뒀습니다.  
raw/temp/processed/rejected 분리와 failure_stage 강제, reason.json 표준이 핵심입니다.

## Slide 5
아키텍처는 Airflow, Spark, GCS, BigQuery, dbt로 구성했습니다.  
핵심은 각 컴포넌트가 동일한 실패 분리 규칙을 따르도록 맞춘 점입니다.

## Slide 6
데이터 흐름은 raw에서 temp를 거쳐, DQ 통과 시에만 processed로 승격됩니다.  
실패 데이터는 rejected로 격리해 원인 파악과 재처리 판단을 빠르게 합니다.

## Slide 7
Airflow DAG `gcs_to_parquet_to_gcs`는 장애 분석 단위로 태스크를 분리했습니다.  
또한 full_load/backfill/incremental 모드로 운영 상황에 맞춘 실행을 지원합니다.

## Slide 8
Spark는 Dataproc Batch로 변환을 수행하고, GE로 품질 게이트를 적용합니다.  
즉 변환 성공과 품질 통과를 분리해 잘못된 데이터 승격을 차단했습니다.

## Slide 9
첫 번째 인사이트는 reason.json 같은 구조화된 실패 메타의 힘입니다.  
장애 커뮤니케이션과 재처리 우선순위 결정 속도가 크게 빨라졌습니다.

## Slide 10
두 번째 인사이트는 dbt 계층 분리의 효과입니다.  
staging/intermediate/marts를 나누면서 변경 영향 범위를 작게 유지할 수 있었습니다.

## Slide 11
세 번째 인사이트는 사전 차단 체계입니다.  
DAG import smoke, unit/integration, dbt tests로 배포 전에 대부분의 리스크를 제거했습니다.

## Slide 12
네 번째 인사이트는 알림 메시지의 품질입니다.  
실패 태스크와 reason 경로를 함께 보내면 조사 시작 시간이 짧아집니다.

## Slide 13
다섯 번째 인사이트는 dev/prod 권한 분리입니다.  
보안뿐 아니라 실수의 영향 범위를 제한해 운영 안정성 자체를 높입니다.

## Slide 14
Looker Studio 장은 과밀을 피하기 위해 두 장으로 분리했습니다.  
14장은 KPI와 order status funnel만 배치해 핵심 운영 흐름을 선명하게 보여줍니다.

## Slide 15
15장에서는 결제 유형, 카테고리 매출, delivery SLA를 분리해 보여줍니다.  
이렇게 나누면 운영 지표와 비즈니스 지표를 각각 설명하기 쉬워집니다.

## Slide 16
Looker Studio는 완전 자동 레이아웃 기능이 제한적이라 규칙 기반 정렬이 필요합니다.  
캔버스 고정, Align/Distribute, 컴포넌트 복제, Snap to grid, 템플릿 재사용을 적용합니다.

## Slide 17
최종 회고는 단순합니다. 실패를 구조화하면 파이프라인은 운영 가능한 제품이 됩니다.  
다음 단계는 Prometheus/Grafana 기반 가시성 고도화와 데이터셋 확장입니다.
