"""
Unit Tests for transform_orders.py
====================================

GCS 없이 로직만 빠르게 테스트합니다.

실행:
    cd /home/pc/dev/fin/ecommerce-pipeline
    poetry run pytest spark/tests/test_transform_orders_unit.py -v
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from datetime import datetime


@pytest.fixture(scope="module")
def spark():
    """로컬 Spark 세션 (GCS 없음)"""
    spark = SparkSession.builder \
        .appName("UnitTest") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()

    yield spark

    spark.stop()


@pytest.fixture
def sample_orders_data():
    """테스트용 샘플 orders 데이터"""
    return [
        (
            "order_1",
            "customer_1",
            "delivered",
            "2018-01-01 00:00:00",
            "2018-01-02 00:00:00",
            "2018-01-03 00:00:00",
            "2018-01-04 00:00:00",
            "2018-01-05 00:00:00"
        ),
        (
            "order_2",
            "customer_2",
            "shipped",
            "2018-02-01 00:00:00",
            "2018-02-02 00:00:00",
            "2018-02-03 00:00:00",
            None,  # 배송 중
            "2018-02-10 00:00:00"
        ),
    ]


class TestTransformOrders:
    """Transform orders 로직 테스트"""

    def test_type_casting(self, spark, sample_orders_data):
        """타임스탬프 변환 테스트"""
        from pyspark.sql.functions import to_timestamp, col

        # 샘플 데이터 생성
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", StringType(), True),
            StructField("order_approved_at", StringType(), True),
            StructField("order_delivered_carrier_date", StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ])

        df = spark.createDataFrame(sample_orders_data, schema)

        # 타입 캐스팅 로직 (transform_orders.py와 동일)
        df_typed = df \
            .withColumn("order_purchase_timestamp",
                       to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss")) \
            .withColumn("order_approved_at",
                       to_timestamp(col("order_approved_at"), "yyyy-MM-dd HH:mm:ss"))

        # 검증
        result = df_typed.collect()

        # 첫 번째 row의 timestamp 확인
        assert result[0]['order_purchase_timestamp'] == datetime(2018, 1, 1, 0, 0, 0)
        assert result[0]['order_approved_at'] == datetime(2018, 1, 2, 0, 0, 0)

        print("✅ Type casting test passed")

    def test_partition_columns(self, spark, sample_orders_data):
        """파티션 컬럼 추가 테스트"""
        from pyspark.sql.functions import to_timestamp, year, month, col

        # 샘플 데이터 생성
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", StringType(), True),
            StructField("order_approved_at", StringType(), True),
            StructField("order_delivered_carrier_date", StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ])

        df = spark.createDataFrame(sample_orders_data, schema)

        # 타입 캐스팅 + 파티션 컬럼 추가
        df_partitioned = df \
            .withColumn("order_purchase_timestamp",
                       to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss")) \
            .withColumn("year", year(col("order_purchase_timestamp"))) \
            .withColumn("month", month(col("order_purchase_timestamp")))

        # 검증
        result = df_partitioned.collect()

        # 첫 번째 row: 2018-01-01
        assert result[0]['year'] == 2018
        assert result[0]['month'] == 1

        # 두 번째 row: 2018-02-01
        assert result[1]['year'] == 2018
        assert result[1]['month'] == 2

        print("✅ Partition columns test passed")

    def test_null_handling(self, spark, sample_orders_data):
        """NULL 값 처리 테스트"""
        from pyspark.sql.functions import to_timestamp, col

        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", StringType(), True),
            StructField("order_approved_at", StringType(), True),
            StructField("order_delivered_carrier_date", StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ])

        df = spark.createDataFrame(sample_orders_data, schema)

        df_typed = df \
            .withColumn("order_delivered_customer_date",
                       to_timestamp(col("order_delivered_customer_date"), "yyyy-MM-dd HH:mm:ss"))

        result = df_typed.collect()

        # 첫 번째 row는 값 있음
        assert result[0]['order_delivered_customer_date'] is not None

        # 두 번째 row는 NULL
        assert result[1]['order_delivered_customer_date'] is None

        print("✅ NULL handling test passed")

    def test_row_count_preservation(self, spark, sample_orders_data):
        """Row 수 보존 테스트"""
        from pyspark.sql.functions import to_timestamp, year, month, col

        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("order_purchase_timestamp", StringType(), True),
            StructField("order_approved_at", StringType(), True),
            StructField("order_delivered_carrier_date", StringType(), True),
            StructField("order_delivered_customer_date", StringType(), True),
            StructField("order_estimated_delivery_date", StringType(), True),
        ])

        df = spark.createDataFrame(sample_orders_data, schema)
        initial_count = df.count()

        # 전체 변환 로직
        df_transformed = df \
            .withColumn("order_purchase_timestamp",
                       to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss")) \
            .withColumn("year", year(col("order_purchase_timestamp"))) \
            .withColumn("month", month(col("order_purchase_timestamp")))

        final_count = df_transformed.count()

        # Row 수가 보존되어야 함
        assert initial_count == final_count == len(sample_orders_data)

        print("✅ Row count preservation test passed")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
