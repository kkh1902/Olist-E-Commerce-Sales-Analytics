"""
Spark Job: Transform Orders CSV to Parquet
============================================

이 스크립트는 GCS의 원본 CSV를 읽어서 Parquet으로 변환합니다.

주요 기능:
1. GCS에서 직접 CSV 읽기 (gs://bucket/raw/...)
2. 타입 캐스팅 (timestamp 변환)
3. 파티셔닝 (year, month)
4. GCS temp/에 Parquet 저장

GCS Connector 설정이 필요합니다.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import year, month, col, to_timestamp
import sys
import os
import logging

# 로깅 설정
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# GCS 경로 설정
GCS_BUCKET = "olist-ecommerce-pipeline-ecommerce-data"
INPUT_PATH = f"gs://{GCS_BUCKET}/raw/olist_orders_dataset.csv"
OUTPUT_PATH = f"gs://{GCS_BUCKET}/temp/orders/"

def create_spark_session():
    """GCS 연동 Spark Session 생성"""
    logger.info("Creating Spark session with GCS connector...")

    # Get credentials path from environment variable
    cred_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS', '/cred/ecommerse-sa.json')
    logger.info(f"Using credentials from: {cred_path}")

    return SparkSession.builder \
        .appName("Transform Orders to Parquet") \
        .config("spark.jars", "/opt/spark/jars/gcs-connector-hadoop3-latest.jar") \
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem") \
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS") \
        .config("spark.hadoop.google.cloud.auth.service.account.enable", "true") \
        .config("spark.hadoop.google.cloud.auth.service.account.json.keyfile", cred_path) \
        .getOrCreate()

def transform_orders(spark):
    """Orders 데이터 변환"""

    # 1. Read CSV from GCS
    logger.info(f"Reading CSV from: {INPUT_PATH}")
    df = spark.read.csv(
        INPUT_PATH,
        header=True,
        inferSchema=False  # 명시적 타입 캐스팅을 위해 False
    )

    initial_count = df.count()
    logger.info(f"Rows read: {initial_count}")

    # 2. Type Casting
    logger.info("Applying type casting...")
    df = df \
        .withColumn("order_purchase_timestamp",
                   to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("order_approved_at",
                   to_timestamp(col("order_approved_at"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("order_delivered_carrier_date",
                   to_timestamp(col("order_delivered_carrier_date"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("order_delivered_customer_date",
                   to_timestamp(col("order_delivered_customer_date"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("order_estimated_delivery_date",
                   to_timestamp(col("order_estimated_delivery_date"), "yyyy-MM-dd HH:mm:ss"))

    # 3. Add partition columns
    logger.info("Adding partition columns (year, month)...")
    df = df \
        .withColumn("year", year(col("order_purchase_timestamp"))) \
        .withColumn("month", month(col("order_purchase_timestamp")))

    # 4. Write to GCS temp/ (Partitioned Parquet)
    logger.info(f"Writing Parquet to: {OUTPUT_PATH}")
    df.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(OUTPUT_PATH)

    logger.info("✅ Orders transformation completed successfully")

    # 5. 결과 검증
    result_df = spark.read.parquet(OUTPUT_PATH)
    result_count = result_df.count()
    logger.info(f"Final row count: {result_count}")

    if result_count != initial_count:
        logger.warning(f"Row count mismatch! Initial: {initial_count}, Final: {result_count}")

    return result_count

def main():
    """메인 실행 함수"""
    logger.info("=" * 60)
    logger.info("Starting Orders Transformation Job")
    logger.info("=" * 60)

    spark = None
    try:
        # Spark Session 생성
        spark = create_spark_session()

        # 변환 실행
        row_count = transform_orders(spark)

        logger.info("=" * 60)
        logger.info(f"✅ Job completed successfully! Rows processed: {row_count}")
        logger.info("=" * 60)
        sys.exit(0)

    except Exception as e:
        logger.error("=" * 60)
        logger.error(f"❌ Job failed with error: {str(e)}")
        logger.error("=" * 60)
        import traceback
        traceback.print_exc()
        sys.exit(1)

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")

if __name__ == "__main__":
    main()
