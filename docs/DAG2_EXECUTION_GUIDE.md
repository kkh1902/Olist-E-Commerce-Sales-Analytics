# DAG2 실행 가이드: CSV to Parquet (Local Spark + GCS)

## 📋 개요

이 문서는 **로컬 컨테이너에서 Spark를 실행하면서 GCS를 직접 사용**하는 DAG의 실행 가이드입니다.

### 아키텍처

```
┌─────────────┐
│ GCS raw/    │
│ *.csv       │
└──────┬──────┘
       │ Read
       ▼
┌─────────────────────┐
│ Local Spark         │
│ (Docker Container)  │
│ - Transform         │
│ - Type Casting      │
│ - Partitioning      │
└──────┬──────────────┘
       │ Write
       ▼
┌─────────────┐
│ GCS temp/   │
│ *.parquet   │
└──────┬──────┘
       │ Validate
       ▼
┌─────────────────────┐
│ Great Expectations  │
│ (Docker Container)  │
└──────┬──────────────┘
       │
       ├─ Success → gs://bucket/processed/
       └─ Failure → Alert
```

---

## 🛠️ 사전 준비

### 1. GCS 버킷 구조 확인

```bash
gsutil ls gs://olist-ecommerce-pipeline-ecommerce-data/

# 필요한 디렉터리:
# gs://olist-ecommerce-pipeline-ecommerce-data/raw/
# gs://olist-ecommerce-pipeline-ecommerce-data/temp/
# gs://olist-ecommerce-pipeline-ecommerce-data/processed/
# gs://olist-ecommerce-pipeline-ecommerce-data/monitoring/
```

### 2. 원본 CSV 업로드 확인

```bash
gsutil ls gs://olist-ecommerce-pipeline-ecommerce-data/raw/olist_orders_dataset.csv
```

없다면 업로드:
```bash
gsutil cp /path/to/olist_orders_dataset.csv gs://olist-ecommerce-pipeline-ecommerce-data/raw/
```

### 3. Service Account Key 확인

```bash
ls -la /home/pc/dev/fin/ecommerce-pipeline/cred/service-account.json
```

권한 확인:
- Storage Object Viewer (읽기)
- Storage Object Creator (쓰기)

### 4. Docker 설정 확인

Airflow worker가 Docker 소켓에 접근할 수 있어야 합니다.

```bash
# docker.sock 권한 확인
ls -la /var/run/docker.sock

# 필요시 권한 부여
sudo chmod 666 /var/run/docker.sock
```

또는 Airflow user를 docker 그룹에 추가:
```bash
sudo usermod -aG docker $USER
```

---

## 🚀 실행 방법

### 1. Airflow 재시작

docker-compose.yaml을 수정했으므로 재시작이 필요합니다.

```bash
cd /home/pc/dev/fin/ecommerce-pipeline/airflow/

# 기존 컨테이너 종료
docker-compose down

# 새로 시작
docker-compose up -d

# 로그 확인
docker-compose logs -f airflow-scheduler
```

### 2. Airflow UI 접속

```
http://localhost:8080

Username: airflow
Password: airflow
```

### 3. DAG 활성화

1. DAG 목록에서 `csv_to_parquet_local_spark_gcs` 찾기
2. Toggle 스위치를 켜서 활성화
3. "Trigger DAG" 버튼 클릭

### 4. 실행 모니터링

**Graph View:**
- 각 Task의 상태 확인
- 녹색: 성공
- 빨간색: 실패
- 노란색: 실행 중

**Log View:**
- Task 클릭 → Logs 탭
- 실시간 로그 확인

---

## 📊 결과 확인

### 1. Parquet 파일 확인

```bash
# temp 디렉터리 (검증 전)
gsutil ls -r gs://olist-ecommerce-pipeline-ecommerce-data/temp/orders/

# processed 디렉터리 (검증 후)
gsutil ls -r gs://olist-ecommerce-pipeline-ecommerce-data/processed/orders/
```

예상 구조:
```
processed/orders/
├── year=2016/
│   ├── month=09/
│   │   └── part-00000.parquet
│   └── month=10/
│       └── part-00000.parquet
├── year=2017/
│   ├── month=01/
│   │   └── part-00000.parquet
│   └── ...
└── year=2018/
    └── ...
```

### 2. Great Expectations 리포트 확인

브라우저에서 다음 URL 열기:
```
https://storage.googleapis.com/olist-ecommerce-pipeline-ecommerce-data/monitoring/data-docs/index.html
```

또는 로컬에 다운로드:
```bash
gsutil -m cp -r gs://olist-ecommerce-pipeline-ecommerce-data/monitoring/data-docs/ ./local-docs/
open ./local-docs/index.html
```

### 3. Validation 결과 확인

```bash
# 최근 검증 결과
gsutil ls -l gs://olist-ecommerce-pipeline-ecommerce-data/monitoring/validations/

# 특정 날짜 결과 다운로드
gsutil cp gs://olist-ecommerce-pipeline-ecommerce-data/monitoring/validations/2024-02-06/orders_validation_*.json ./
cat orders_validation_*.json | jq '.success'
```

---

## 🐛 트러블슈팅

### 문제 1: "Permission denied: /var/run/docker.sock"

**원인:** Airflow worker가 Docker 소켓에 접근할 수 없음

**해결:**
```bash
sudo chmod 666 /var/run/docker.sock
# 또는
sudo usermod -aG docker $(id -u -n)
docker-compose restart
```

### 문제 2: "GCS connector JAR not found"

**원인:** GCS connector가 Spark 컨테이너에 없음

**해결:**
- DAG의 DockerOperator가 자동으로 다운로드합니다
- 네트워크 문제일 수 있으니 재시도

수동 확인:
```bash
docker run --rm bitnami/spark:3.5 ls /opt/bitnami/spark/jars/
```

### 문제 3: "Service account key not found"

**원인:** 볼륨 마운트 실패

**확인:**
```bash
# 파일 존재 확인
ls -la /home/pc/dev/fin/ecommerce-pipeline/cred/service-account.json

# Airflow 컨테이너 안에서 확인
docker exec -it airflow_airflow-worker_1 ls -la /opt/airflow/cred/
```

### 문제 4: Validation 실패

**원인:** 데이터 품질 이슈

**확인:**
1. GE 리포트 확인 (위 URL)
2. 실패한 expectation 확인
3. temp/ 디렉터리의 Parquet 파일 직접 확인:

```bash
# Parquet 파일 샘플 확인 (Python)
python3 << EOF
import pandas as pd

# GCS에서 직접 읽기
df = pd.read_parquet('gs://olist-ecommerce-pipeline-ecommerce-data/temp/orders/')
print(df.head())
print(df.info())
print(df['order_status'].value_counts())
EOF
```

### 문제 5: Docker 이미지 pull 실패

**원인:** 네트워크 또는 Docker Hub 문제

**해결:**
```bash
# 수동으로 이미지 pull
docker pull bitnami/spark:3.5
docker pull python:3.10-slim
```

---

## 🔧 로컬 테스트 (선택)

Airflow 없이 로컬에서 직접 테스트:

### 1. Spark Transform 테스트

```bash
cd /home/pc/dev/fin/ecommerce-pipeline/spark/jobs/

docker run --rm \
  -v $(pwd):/opt/spark-jobs \
  -v /home/pc/dev/fin/ecommerce-pipeline/cred:/cred \
  -e GOOGLE_APPLICATION_CREDENTIALS=/cred/service-account.json \
  bitnami/spark:3.5 \
  spark-submit \
    --master local[*] \
    --conf spark.driver.memory=4g \
    /opt/spark-jobs/transform_orders.py
```

### 2. Validation 테스트

```bash
docker run --rm \
  -v $(pwd):/opt/spark-jobs \
  -v /home/pc/dev/fin/ecommerce-pipeline/cred:/cred \
  -e GOOGLE_APPLICATION_CREDENTIALS=/cred/service-account.json \
  python:3.10-slim \
  bash -c "
    apt-get update && apt-get install -y default-jre wget &&
    pip install great_expectations pyspark google-cloud-storage &&
    mkdir -p /opt/spark/jars &&
    wget -q -O /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
      https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar &&
    python /opt/spark-jobs/validate_parquet.py
  "
```

---

## 📈 성능 최적화

### 메모리 설정 조정

DAG 파일에서:
```python
'--conf', 'spark.driver.memory=4g',
'--conf', 'spark.executor.memory=4g',
```

시스템 리소스에 맞게 조정하세요.

### 병렬 처리

```python
'--master', 'local[*]',  # 모든 CPU 사용
# 또는
'--master', 'local[4]',  # 4개 코어만 사용
```

---

## 🔄 다음 단계: 다른 테이블 추가

`orders` 테이블이 성공적으로 처리되면, 다른 테이블도 추가하세요:

### 1. 새로운 Spark Job 작성

`spark/jobs/transform_customers.py`:
```python
# transform_orders.py를 복사해서 수정
INPUT_PATH = f"gs://{GCS_BUCKET}/raw/olist_customers_dataset.csv"
OUTPUT_PATH = f"gs://{GCS_BUCKET}/temp/customers/"
# 파티셔닝: snapshot_date (SCD Type 1)
```

### 2. Validation 추가

`spark/jobs/validate_customers.py`:
```python
# validate_parquet.py를 복사해서 수정
# customers에 맞는 expectations 정의
```

### 3. DAG에 Task 추가

```python
spark_transform_customers = DockerOperator(...)
validate_customers = DockerOperator(...)

spark_transform_customers >> validate_customers
```

---

## 📝 체크리스트

실행 전:
- [ ] GCS 버킷 구조 확인
- [ ] 원본 CSV 업로드 확인
- [ ] Service account key 확인
- [ ] Docker 소켓 권한 확인
- [ ] Airflow 재시작

실행 후:
- [ ] DAG 실행 성공 확인
- [ ] Parquet 파일 생성 확인 (processed/)
- [ ] GE 리포트 확인
- [ ] 데이터 row count 확인

---

## 🎯 이해해야 할 핵심 개념

### 1. 왜 temp/와 processed/를 나누는가?

- **temp/**: 검증 전 임시 저장
- **processed/**: 검증 완료 후 최종 데이터

장점:
- 검증 실패 시 temp/에서 디버깅 가능
- processed/는 항상 clean한 데이터 보장

### 2. 왜 로컬 컨테이너를 사용하는가?

- 개발 단계에서 비용 절감 (Dataproc 불필요)
- 로컬 디버깅 용이
- **중요**: 코드는 Dataproc 전환 시 그대로 사용 가능 (gs:// 경로 동일)

### 3. GCS Connector가 하는 일

- Spark가 `gs://` 프로토콜을 이해하게 해줌
- HDFS처럼 GCS를 사용할 수 있게 함
- Service account key로 인증

---

## 📚 참고 자료

- [Great Expectations Docs](https://docs.greatexpectations.io/)
- [Spark on GCS](https://cloud.google.com/dataproc/docs/tutorials/gcs-connector-spark-tutorial)
- [Airflow DockerOperator](https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/operators.html)

---

**다음 단계**: 이 DAG가 성공적으로 실행되면, BigQuery로 데이터를 로드하는 DAG3를 구현하세요.
