"""
Great Expectations Validation: Orders Parquet
==============================================

이 스크립트는 temp/에 저장된 Parquet 파일을 검증합니다.

주요 검증 항목:
1. 컬럼 존재 여부
2. Primary Key 중복 체크
3. Not Null 제약 조건
4. Row count 검증
5. Order Status 값 검증

검증 결과는 GCS의 monitoring/ 디렉터리에 저장됩니다.
"""

import json
import sys
import os
import subprocess
from datetime import datetime
import logging
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# GCS 경로 설정
GCS_BUCKET = "olist-ecommerce-pipeline-ecommerce-data"
TEMP_PATH = f"gs://{GCS_BUCKET}/temp/orders/"
MONITORING_PATH = f"gs://{GCS_BUCKET}/monitoring/"

# 로컬 임시 디렉터리
LOCAL_RESULT_FILE = "/tmp/validation_result.json"

def initialize_spark():
    """Spark Session 초기화"""
    logger.info("Initializing Spark session with GCS support...")

    cred_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS', '/cred/ecommerse-sa.json')
    logger.info(f"Using credentials from: {cred_path}")

    spark = SparkSession.builder \
        .appName("OrdersValidation") \
        .config("spark.jars", "/opt/spark/jars/gcs-connector-hadoop3-latest.jar") \
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem") \
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS") \
        .config("spark.hadoop.google.cloud.auth.service.account.enable", "true") \
        .config("spark.hadoop.google.cloud.auth.service.account.json.keyfile", cred_path) \
        .getOrCreate()

    logger.info("✅ Spark session initialized")
    return spark

def validate_with_spark(spark):
    """Spark를 사용한 데이터 검증"""
    logger.info("=" * 60)
    logger.info("Starting validation with Spark...")
    logger.info("=" * 60)

    results = {
        "validation_time": datetime.now().isoformat(),
        "source_path": TEMP_PATH,
        "validations": [],
        "success": True
    }

    try:
        # 데이터 로드
        logger.info(f"Reading parquet from: {TEMP_PATH}")
        df = spark.read.parquet(TEMP_PATH)

        # 1. 컬럼 존재 확인
        logger.info("1. Checking column existence...")
        expected_columns = [
            "order_id", "customer_id", "order_status",
            "order_purchase_timestamp", "order_approved_at",
            "order_delivered_carrier_date", "order_delivered_customer_date",
            "order_estimated_delivery_date", "year", "month"
        ]
        actual_columns = df.columns

        missing_columns = set(expected_columns) - set(actual_columns)
        extra_columns = set(actual_columns) - set(expected_columns)

        column_check_success = len(missing_columns) == 0
        results["validations"].append({
            "check": "column_existence",
            "success": column_check_success,
            "expected": expected_columns,
            "actual": actual_columns,
            "missing": list(missing_columns),
            "extra": list(extra_columns)
        })

        if not column_check_success:
            logger.error(f"❌ Missing columns: {missing_columns}")
            results["success"] = False
        else:
            logger.info("✅ All expected columns present")

        # 2. Row count 검증
        logger.info("2. Checking row count...")
        row_count = df.count()
        row_count_success = 90000 <= row_count <= 105000

        results["validations"].append({
            "check": "row_count",
            "success": row_count_success,
            "min_expected": 90000,
            "max_expected": 105000,
            "actual": row_count
        })

        if not row_count_success:
            logger.error(f"❌ Row count {row_count} outside expected range [90000, 105000]")
            results["success"] = False
        else:
            logger.info(f"✅ Row count {row_count} within expected range")

        # 3. Primary Key 중복 체크
        logger.info("3. Checking for duplicate order_id...")
        total_rows = df.count()
        distinct_order_ids = df.select("order_id").distinct().count()
        duplicate_count = total_rows - distinct_order_ids
        pk_check_success = duplicate_count == 0

        results["validations"].append({
            "check": "primary_key_uniqueness",
            "success": pk_check_success,
            "column": "order_id",
            "total_rows": total_rows,
            "distinct_values": distinct_order_ids,
            "duplicates": duplicate_count
        })

        if not pk_check_success:
            logger.error(f"❌ Found {duplicate_count} duplicate order_id values")
            results["success"] = False
        else:
            logger.info("✅ No duplicate order_id values")

        # 4. Not Null 제약 조건 (Critical columns)
        logger.info("4. Checking NOT NULL constraints...")
        critical_columns = ["order_id", "customer_id", "order_status"]

        for col in critical_columns:
            null_count = df.filter(df[col].isNull()).count()
            null_check_success = null_count == 0

            results["validations"].append({
                "check": f"not_null_{col}",
                "success": null_check_success,
                "column": col,
                "null_count": null_count,
                "total_rows": total_rows
            })

            if not null_check_success:
                logger.error(f"❌ Column '{col}' has {null_count} null values")
                results["success"] = False
            else:
                logger.info(f"✅ Column '{col}' has no null values")

        # 5. Order Status 값 검증
        logger.info("5. Checking order_status values...")
        valid_statuses = ["delivered", "shipped", "canceled", "unavailable",
                         "invoiced", "processing", "created", "approved"]

        status_counts = df.groupBy("order_status").count().collect()
        actual_statuses = [row["order_status"] for row in status_counts]
        invalid_statuses = set(actual_statuses) - set(valid_statuses)

        status_check_success = len(invalid_statuses) == 0

        results["validations"].append({
            "check": "order_status_values",
            "success": status_check_success,
            "valid_values": valid_statuses,
            "actual_values": actual_statuses,
            "invalid_values": list(invalid_statuses)
        })

        if not status_check_success:
            logger.error(f"❌ Invalid order_status values: {invalid_statuses}")
            results["success"] = False
        else:
            logger.info("✅ All order_status values are valid")

        # 6. Year 값 검증 (2016-2018 범위)
        logger.info("6. Checking year values...")
        from pyspark.sql.functions import min as spark_min, max as spark_max

        year_stats = df.agg(
            spark_min("year").alias("min_year"),
            spark_max("year").alias("max_year")
        ).collect()[0]

        min_year = year_stats["min_year"]
        max_year = year_stats["max_year"]

        year_check_success = min_year >= 2016 and max_year <= 2018

        results["validations"].append({
            "check": "year_range",
            "success": year_check_success,
            "min_expected": 2016,
            "max_expected": 2018,
            "min_actual": min_year,
            "max_actual": max_year
        })

        if not year_check_success:
            logger.error(f"❌ Year range [{min_year}, {max_year}] outside expected [2016, 2018]")
            results["success"] = False
        else:
            logger.info(f"✅ Year range [{min_year}, {max_year}] within expected range")

    except Exception as e:
        logger.error(f"❌ Validation failed with error: {str(e)}")
        import traceback
        traceback.print_exc()
        results["success"] = False
        results["error"] = str(e)

    logger.info("=" * 60)
    logger.info("Validation completed!")
    logger.info("=" * 60)

    return results


def upload_results_to_gcs(results):
    """검증 결과를 GCS에 업로드"""
    logger.info("Uploading validation results to GCS...")

    validation_date = datetime.now().strftime("%Y-%m-%d")
    validation_time = datetime.now().strftime("%H-%M-%S")
    gcs_blob_path = f"monitoring/validations/{validation_date}/orders_validation_{validation_time}.json"

    # 결과를 JSON 파일로 저장
    with open(LOCAL_RESULT_FILE, "w") as f:
        json.dump(results, f, indent=2, default=str)

    # GCS에 업로드
    try:
        from google.cloud import storage

        # GCS 클라이언트 초기화
        storage_client = storage.Client()
        bucket = storage_client.bucket(GCS_BUCKET)
        blob = bucket.blob(gcs_blob_path)

        # 파일 업로드
        blob.upload_from_filename(LOCAL_RESULT_FILE)

        logger.info(f"✅ Results uploaded to: gs://{GCS_BUCKET}/{gcs_blob_path}")
    except Exception as e:
        logger.error(f"❌ Failed to upload results: {e}")
        raise

def validate_orders():
    """Orders 데이터 검증 메인 함수"""
    logger.info("=" * 60)
    logger.info("Starting Orders Validation with Spark")
    logger.info("=" * 60)

    try:
        # 1. Spark 초기화
        spark = initialize_spark()

        # 2. 검증 실행
        results = validate_with_spark(spark)

        # 3. 결과 업로드
        upload_results_to_gcs(results)

        # 4. Spark 세션 종료
        spark.stop()

        # 5. 결과 반환
        success = results["success"]
        logger.info("=" * 60)
        if success:
            logger.info("✅ All validations passed!")
            logger.info("=" * 60)
            return 0
        else:
            logger.error("❌ Some validations failed!")
            logger.error("=" * 60)
            # 실패한 validations 출력
            for validation in results["validations"]:
                if not validation["success"]:
                    logger.error(f"Failed: {validation['check']}")
            return 1

    except Exception as e:
        logger.error("=" * 60)
        logger.error(f"❌ Validation failed with error: {str(e)}")
        logger.error("=" * 60)
        import traceback
        traceback.print_exc()
        return 1

if __name__ == "__main__":
    exit_code = validate_orders()
    sys.exit(exit_code)
