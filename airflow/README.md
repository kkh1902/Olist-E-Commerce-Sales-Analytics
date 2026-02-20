# Airflow - E-commerce Data Pipeline Orchestration

## 아키텍처 (참조: Kestra 패턴)

```
┌─────────────────────────────────────────────────────────────────────┐
│                     Airflow (Orchestration - ELT)                   │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────┐      ┌──────────────────┐      ┌─────────────────┐
│  Local Data     │      │   GCS Raw        │      │  GCS Processed  │
│  /data/         │─────▶│   gs://bucket/   │─────▶│   gs://bucket/  │
│  *.csv          │      │   raw/*.csv      │      │   processed/    │
└─────────────────┘      └──────────────────┘      │   *.parquet     │
                                                    └─────────────────┘
     DAG 01: Data Ingestion                               │
     - LocalFilesystemToGCS                              │
     - CSV 검증 & 업로드                                  │
                                                           ▼
                                              ┌─────────────────────┐
                                              │   Local Spark       │
                                              │   (Docker)          │
                                              │   - Data Cleaning   │
                                              │   - CSV → Parquet   │
                                              └─────────────────────┘
                                              DAG 02: Spark Processing
                                               - DockerOperator
                                               - Spark Submit
                                                           │
                                                           ▼
                                              ┌─────────────────────┐
                                              │  BigQuery Staging   │
                                              │  staging.*          │
                                              │  (Temp Table)       │
                                              └─────────────────────┘
                                              DAG 03: Load to Staging
                                               - GCSToBigQuery
                                               - WRITE_TRUNCATE
┌─────────────────────────────────────────────────────────────────────┐
│                        dbt (Transformation - T)                     │
└─────────────────────────────────────────────────────────────────────┘
                                                           │
                                                           ▼
                                              ┌─────────────────────┐
                                              │ BigQuery Production │
                                              │  prod.*             │
                                              │  - Partitioned      │
                                              │  - Deduplicated     │
                                              └─────────────────────┘
                                              DAG 04: dbt Transform
                                               - BashOperator
                                               - Incremental MERGE
                                                           │
                                                           ▼
                                              ┌─────────────────────┐
                                              │   Data Marts        │
                                              │ - customer_orders   │
                                              │ - product_analysis  │
                                              │ - seller_performance│
                                              └─────────────────────┘
                                                           │
                                                           ▼
                                              ┌─────────────────────┐
                                              │   Looker Studio     │
                                              │   - Dashboards      │
                                              └─────────────────────┘
```

## ELT 패턴 설명

본 프로젝트는 **ELT (Extract-Load-Transform)** 패턴을 사용합니다:

### E (Extract)
- **DAG 01**: 로컬 CSV 파일을 GCS Raw 영역에 업로드
- 9개의 Olist 데이터셋 처리

### L (Load)
- **DAG 02**: Spark로 데이터 정제 및 Parquet 변환
- **DAG 03**: Parquet 파일을 BigQuery Staging 테이블에 로드

### T (Transform)
- **DAG 04**: dbt를 사용한 데이터 변환
- Staging → Production (MERGE)
- 데이터 마트 생성

## 데이터 플로우 세부 사항

### 1. 데이터 레이어 구조

```
GCS Bucket 구조:
├── raw/                          # Raw CSV 파일 (불변)
│   ├── customers/
│   ├── orders/
│   └── ...
└── processed/                    # 정제된 Parquet 파일
    ├── customers/
    ├── orders/
    └── ...

BigQuery 구조:
├── staging.*                     # Staging 테이블 (임시, TRUNCATE)
│   ├── staging.customers
│   ├── staging.orders
│   └── ...
├── prod.*                        # Production 테이블 (영구, MERGE)
│   ├── prod.customers
│   ├── prod.orders
│   └── ...
└── mart.*                        # 데이터 마트 (분석용)
    ├── mart.customer_orders
    ├── mart.product_analysis
    └── mart.seller_performance
```

### 2. 처리 대상 데이터셋

| 파일명 | 테이블명 | 주요 컬럼 | 용도 |
|--------|---------|----------|------|
| olist_customers_dataset.csv | customers | customer_id, zip_code, city, state | 고객 정보 |
| olist_orders_dataset.csv | orders | order_id, customer_id, order_status, purchase_timestamp | 주문 정보 |
| olist_order_items_dataset.csv | order_items | order_id, product_id, seller_id, price | 주문 상세 |
| olist_order_payments_dataset.csv | order_payments | order_id, payment_type, payment_value | 결제 정보 |
| olist_order_reviews_dataset.csv | order_reviews | review_id, order_id, review_score | 리뷰 정보 |
| olist_products_dataset.csv | products | product_id, category_name, weight_g | 상품 정보 |
| olist_sellers_dataset.csv | sellers | seller_id, zip_code, city, state | 판매자 정보 |
| olist_geolocation_dataset.csv | geolocation | zip_code, lat, lng | 위치 정보 |
| product_category_name_translation.csv | category_translation | category_name, category_name_english | 카테고리 번역 |


## 디렉토리 구조

```
airflow/
├── dags/
│   ├── 01_data_ingestion.py           # CSV → GCS Raw
│   ├── 02_spark_processing.py         # Spark 정제
│   ├── 03_load_to_bigquery.py         # GCS → BQ Staging
│   └── 04_dbt_transform.py            # dbt 변환
├── config/
│   └── airflow.cfg
├── cred/
│   └── ecommerce-sa.json              # GCP 서비스 계정
├── logs/
├── docker-compose.yaml
├── (root) ../.env.dev              # 기본 환경 변수 파일
├── (root) ../.env.prod             # 운영 환경 변수 파일
└── README.md
```

## 다음 단계

1. [ ] DAG 01: CSV Ingestion 구현
2. [ ] DAG 02: Spark Processing 구현
3. [ ] DAG 03: BigQuery Load 구현
4. [ ] DAG 04: dbt Transform 구현
5. [ ] 데이터 품질 테스트 추가
6. [ ] 알림 시스템 구축 (Slack/Email)
7. [ ] Looker Studio 대시보드 연결

## 참고 자료

- [Apache Airflow 공식 문서](https://airflow.apache.org/docs/)
- [GCP Airflow Operators](https://airflow.apache.org/docs/apache-airflow-providers-google/)
- [BigQuery 베스트 프랙티스](https://cloud.google.com/bigquery/docs/best-practices)
- [dbt 공식 문서](https://docs.getdbt.com/)
- [Spark on Docker](https://hub.docker.com/r/bitnami/spark/)
