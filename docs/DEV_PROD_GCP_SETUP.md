# Dev/Prod GCP 권한 분리 최종 정리

## 1) 목표
- `dev`/`prod` 환경을 서비스 계정, 버킷, 데이터셋 권한으로 분리
- 같은 프로젝트(`olist-ecommerce-pipeline`) 내에서 최소 권한 원칙 적용

## 2) 사용 값
```bash
PROJECT_ID=olist-ecommerce-pipeline

DEV_BUCKET=dev_olist_ecommerce_data
PROD_BUCKET=prod_olist_ecommerce_data

DEV_DATASET=dev_commerce_dataset
PROD_DATASET=prod_commerce_dataset

DEV_SA_NAME=airflow-dev-sa
PROD_SA_NAME=airflow-prod-sa

DEV_SA_EMAIL=airflow-dev-sa@olist-ecommerce-pipeline.iam.gserviceaccount.com
PROD_SA_EMAIL=airflow-prod-sa@olist-ecommerce-pipeline.iam.gserviceaccount.com
```

## 3) 수행한 작업

### 3.1 인증/프로젝트 설정
```bash
gcloud auth login
gcloud config set project "${PROJECT_ID}"
gcloud services enable iam.googleapis.com
```

### 3.2 서비스 계정 생성
```bash
gcloud iam service-accounts create "${DEV_SA_NAME}" \
  --project "${PROJECT_ID}" \
  --display-name "Airflow Dev Service Account"

gcloud iam service-accounts create "${PROD_SA_NAME}" \
  --project "${PROJECT_ID}" \
  --display-name "Airflow Prod Service Account"
```

### 3.3 BigQuery job 실행 권한(프로젝트 단위)
```bash
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${DEV_SA_EMAIL}" \
  --role="roles/bigquery.jobUser"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${PROD_SA_EMAIL}" \
  --role="roles/bigquery.jobUser"
```

### 3.4 BigQuery 데이터셋 생성
```bash
bq mk --dataset --location=US "${PROJECT_ID}:${DEV_DATASET}" || true
bq mk --dataset --location=US "${PROJECT_ID}:${PROD_DATASET}" || true
```

### 3.5 BigQuery 데이터 접근 권한(데이터셋 단위 분리)
```bash
bq query --use_legacy_sql=false \
"GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.${DEV_DATASET}\` TO 'serviceAccount:${DEV_SA_EMAIL}'"

bq query --use_legacy_sql=false \
"GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.${PROD_DATASET}\` TO 'serviceAccount:${PROD_SA_EMAIL}'"
```

### 3.6 GCS 버킷 권한 분리
```bash
gcloud storage buckets add-iam-policy-binding "gs://${DEV_BUCKET}" \
  --member="serviceAccount:${DEV_SA_EMAIL}" \
  --role="roles/storage.objectAdmin"

gcloud storage buckets add-iam-policy-binding "gs://${PROD_BUCKET}" \
  --member="serviceAccount:${PROD_SA_EMAIL}" \
  --role="roles/storage.objectAdmin"
```

### 3.7 서비스 계정 키(JSON) 발급
```bash
mkdir -p cred

gcloud iam service-accounts keys create "cred/dev-sa.json" \
  --iam-account "${DEV_SA_EMAIL}" \
  --project "${PROJECT_ID}"

gcloud iam service-accounts keys create "cred/prod-sa.json" \
  --iam-account "${PROD_SA_EMAIL}" \
  --project "${PROJECT_ID}"
```

## 4) 현재 권한 모델
- `airflow-dev-sa`
  - 프로젝트: `roles/bigquery.jobUser`
  - 데이터셋: `dev_commerce_dataset`에 `roles/bigquery.dataEditor`
  - 버킷: `dev_olist_ecommerce_data`에 `roles/storage.objectAdmin`
- `airflow-prod-sa`
  - 프로젝트: `roles/bigquery.jobUser`
  - 데이터셋: `prod_commerce_dataset`에 `roles/bigquery.dataEditor`
  - 버킷: `prod_olist_ecommerce_data`에 `roles/storage.objectAdmin`

## 5) 확인 명령
```bash
ls -l cred/dev-sa.json cred/prod-sa.json

bq show --format=prettyjson "${PROJECT_ID}:${DEV_DATASET}"
bq show --format=prettyjson "${PROJECT_ID}:${PROD_DATASET}"

gcloud storage buckets get-iam-policy "gs://${DEV_BUCKET}"
gcloud storage buckets get-iam-policy "gs://${PROD_BUCKET}"
```

## 6) 다음 권장 작업
- Airflow Connection 분리
  - `google_cloud_dev` -> `cred/dev-sa.json`
  - `google_cloud_prod` -> `cred/prod-sa.json`
- DAG에서 `gcp_conn_id`를 환경별로 분기
- `cred/*.json`이 Git에 커밋되지 않도록 `.gitignore` 재확인
