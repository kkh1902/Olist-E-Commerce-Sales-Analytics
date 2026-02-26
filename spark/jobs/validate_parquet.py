"""Dataproc DQ job: temp parquet validation -> monitoring result json."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from typing import Any

from google.cloud import storage
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count as spark_count

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate parquet files in GCS")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--temp-prefix", required=True)
    parser.add_argument("--run-id-safe", required=True)
    parser.add_argument("--required-columns", default="")
    parser.add_argument("--unique-key", default="")
    parser.add_argument("--allowed-values-json", default="")
    parser.add_argument("--dq-result-object", required=True)
    return parser.parse_args()


def create_spark_session() -> SparkSession:
    # Dataproc Serverless 기본 이미지의 Spark 설정을 사용한다.
    return SparkSession.builder.appName("ValidateParquetDQ").getOrCreate()


def _parse_required_columns(raw: str) -> list[str]:
    return [v.strip() for v in raw.split(",") if v.strip()]


def _parse_allowed_values(raw: str) -> dict[str, set[Any]]:
    if not raw:
        return {}
    payload = json.loads(raw)
    return {k: set(v) for k, v in payload.items()}


def _write_result(bucket: str, object_name: str, result: dict[str, Any]) -> None:
    client = storage.Client()
    blob = client.bucket(bucket).blob(object_name)
    blob.upload_from_string(
        json.dumps(result, ensure_ascii=False, indent=2, default=str),
        content_type="application/json",
    )
    logger.info("DQ result written: gs://%s/%s", bucket, object_name)


def run_dq(args: argparse.Namespace) -> int:
    temp_path = (
        f"gs://{args.bucket}/{args.temp_prefix.strip('/')}/"
        f"{args.dataset.strip('/')}/run_id={args.run_id_safe}/"
    )
    required_columns = _parse_required_columns(args.required_columns)
    unique_key = args.unique_key.strip() or None
    allowed_values = _parse_allowed_values(args.allowed_values_json)

    failed_rules: list[str] = []
    metrics: dict[str, Any] = {}

    spark = create_spark_session()
    try:
        logger.info("Reading temp parquet: %s", temp_path)
        df = spark.read.parquet(temp_path)

        row_count = df.count()
        metrics["row_count"] = row_count

        for name in required_columns:
            if name not in df.columns:
                failed_rules.append(f"missing_required_column:{name}")
                continue
            null_count = df.filter(col(name).isNull()).count()
            metrics[f"null_count__{name}"] = null_count
            if null_count > 0:
                failed_rules.append(f"required_column_has_null:{name}")

        if unique_key:
            if unique_key not in df.columns:
                failed_rules.append(f"missing_unique_key:{unique_key}")
            else:
                total_rows = row_count
                distinct_rows = df.select(unique_key).distinct().count()
                duplicate_count = total_rows - distinct_rows
                metrics["unique_key_total_rows"] = total_rows
                metrics["unique_key_distinct_rows"] = distinct_rows
                metrics["unique_key_duplicate_count"] = duplicate_count
                if duplicate_count > 0:
                    failed_rules.append(f"duplicate_unique_key:{unique_key}")

        for column_name, allowed_set in allowed_values.items():
            if column_name not in df.columns:
                failed_rules.append(f"missing_allowed_values_column:{column_name}")
                continue
            invalid_count = (
                df.filter(col(column_name).isNotNull() & (~col(column_name).isin(list(allowed_set))))
                .agg(spark_count("*").alias("cnt"))
                .collect()[0]["cnt"]
            )
            metrics[f"invalid_count__{column_name}"] = invalid_count
            if invalid_count > 0:
                failed_rules.append(f"invalid_allowed_values:{column_name}")
    finally:
        spark.stop()
        logger.info("Spark session stopped")

    result = {
        "passed": len(failed_rules) == 0,
        "failed_rules": failed_rules,
        "metrics": metrics,
        "engine": "dataproc",
    }
    _write_result(args.bucket, args.dq_result_object, result)
    return 0


def main() -> None:
    try:
        sys.exit(run_dq(parse_args()))
    except Exception as exc:  # pragma: no cover - runtime logging path
        logger.exception("DQ job failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
