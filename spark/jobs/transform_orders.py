"""Dataproc transform job: raw CSV -> temp Parquet."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, to_timestamp, year
from pyspark.sql.utils import AnalysisException

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform CSV in GCS to parquet in temp path")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--raw-prefix", required=True)
    parser.add_argument("--temp-prefix", required=True)
    parser.add_argument("--run-id-safe", required=True)
    parser.add_argument("--mode", default="full_load")
    parser.add_argument("--start-month", default="")
    parser.add_argument("--end-month", default="")
    return parser.parse_args()


def build_paths(args: argparse.Namespace) -> tuple[list[str], str]:
    # raw 경로는 dataset 하위 우선, 그 다음 dataset 키워드가 포함된 파일로 제한한다.
    # 전체 raw/*.csv를 읽으면 다른 스키마가 섞여 DQ가 실패할 수 있다.
    raw_prefix = args.raw_prefix.strip("/")
    dataset = args.dataset.strip("/")
    input_candidates = [
        f"gs://{args.bucket}/{raw_prefix}/{dataset}/*.csv",
        f"gs://{args.bucket}/{raw_prefix}/*{dataset}*.csv",
    ]
    output_path = (
        f"gs://{args.bucket}/{args.temp_prefix.strip('/')}/"
        f"{dataset}/run_id={args.run_id_safe}/"
    )
    return input_candidates, output_path


def create_spark_session() -> SparkSession:
    # Dataproc Serverless는 기본적으로 GCS connector가 포함되어 있어 추가 jar 설정이 불필요하다.
    return SparkSession.builder.appName("TransformOrdersToParquet").getOrCreate()


def _cast_timestamp_columns(df):
    # 존재하는 timestamp 컬럼만 선택적으로 캐스팅한다.
    timestamp_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for name in timestamp_columns:
        if name in df.columns:
            df = df.withColumn(name, to_timestamp(col(name), "yyyy-MM-dd HH:mm:ss"))
    return df


def _parse_month_text(value: str) -> tuple[int, int]:
    parsed = datetime.strptime(value, "%Y-%m")
    return parsed.year, parsed.month


def _apply_month_filter(df, args: argparse.Namespace):
    mode = args.mode.strip().lower()
    if mode not in {"full_load", "backfill", "incremental"}:
        raise ValueError("Unsupported mode. Expected one of: full_load, backfill, incremental")

    if mode == "backfill":
        if not args.start_month or not args.end_month:
            raise ValueError("backfill mode requires --start-month and --end-month (YYYY-MM)")
        start_year, start_month = _parse_month_text(args.start_month)
        end_year, end_month = _parse_month_text(args.end_month)
        start_key = start_year * 100 + start_month
        end_key = end_year * 100 + end_month
        if end_key < start_key:
            raise ValueError("end-month must be greater than or equal to start-month")
        month_key = (year(col("order_purchase_timestamp")) * 100) + month(col("order_purchase_timestamp"))
        return df.filter((month_key >= start_key) & (month_key <= end_key))

    if mode == "incremental":
        # incremental 기본값은 최근 1개월 데이터다.
        now = datetime.utcnow()
        month_key = (year(col("order_purchase_timestamp")) * 100) + month(col("order_purchase_timestamp"))
        return df.filter(month_key >= (now.year * 100 + now.month))

    return df


def _read_csv_with_fallback(spark: SparkSession, input_candidates: list[str]):
    last_error: Exception | None = None
    for path in input_candidates:
        try:
            logger.info("Reading CSV from: %s", path)
            return spark.read.csv(path, header=True, inferSchema=False)
        except AnalysisException as exc:
            last_error = exc
            logger.warning("Input path not found or unreadable: %s", path)
    if last_error is not None:
        raise last_error
    raise RuntimeError("No input candidate path is available")


def run_transform(args: argparse.Namespace) -> int:
    input_candidates, output_path = build_paths(args)
    spark = create_spark_session()
    try:
        df = _read_csv_with_fallback(spark, input_candidates)
        # 대용량에서 count()는 불필요한 전체 스캔/메모리 사용을 유발하므로 생략한다.
        logger.info("CSV read completed")

        df = _cast_timestamp_columns(df)
        df = _apply_month_filter(df, args)
        df = df.withColumn("year", year(col("order_purchase_timestamp")))
        df = df.withColumn("month", month(col("order_purchase_timestamp")))
        logger.info("Writing Parquet to: %s", output_path)
        df.write.mode("overwrite").partitionBy("year", "month").parquet(output_path)
        logger.info("Parquet write completed")
        return 0
    finally:
        spark.stop()
        logger.info("Spark session stopped")


def main() -> None:
    try:
        exit_code = run_transform(parse_args())
        sys.exit(exit_code)
    except Exception as exc:  # pragma: no cover - runtime logging path
        logger.exception("Transform failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
