from __future__ import annotations

import re
from datetime import datetime

from airflow.providers.google.cloud.hooks.gcs import GCSHook

from .config import build_processed_object_name
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)

# Spark partitionBy는 month를 1~12(패딩 없음)로 만들 수 있어 1~2자리를 모두 허용한다.
_PARTITION_PATTERN = re.compile(r"year=(\d{4})/month=(\d{1,2})/")


def _extract_partition(temp_object: str) -> tuple[int, int] | None:
    match = _PARTITION_PATTERN.search(temp_object)
    if not match:
        return None
    return int(match.group(1)), int(match.group(2))


def _replace_processed_partition(
    hook: GCSHook,
    *,
    bucket_name: str,
    processed_prefix: str,
    dataset: str,
    year: int,
    month: int,
) -> None:
    # backfill/full_load에서는 대상 월 파티션을 먼저 지우고 재적재해 멱등성을 보장한다.
    partition_prefix = f"{processed_prefix.strip('/')}/{dataset}/year={year:04d}/month={month:02d}/"
    existing = hook.list(bucket_name=bucket_name, prefix=partition_prefix) or []
    for obj in existing:
        hook.delete(bucket_name=bucket_name, object_name=obj)
    if existing:
        logger.info("Deleted existing processed partition: gs://%s/%s (%d objects)", bucket_name, partition_prefix, len(existing))


# DQ 통과한 temp 파일을 processed 경로로 승격(copy)한다.
def promote_temp_to_processed(
    hook: GCSHook,
    bucket_name: str,
    dataset: str,
    processed_prefix: str,
    temp_objects: list[str],
    partition_ts: datetime,
    mode: str = "full_load",
) -> list[str]:
    normalized_mode = mode.strip().lower()
    if normalized_mode not in {"full_load", "backfill", "incremental"}:
        raise ValueError("Unsupported mode. Expected one of: full_load, backfill, incremental")

    replace_partition_mode = normalized_mode in {"full_load", "backfill"}
    processed_objects: list[str] = []
    replaced_partitions: set[tuple[int, int]] = set()

    for temp_obj in temp_objects:
        # 데이터 파일(parquet)만 승격 대상으로 삼는다.
        if not temp_obj.lower().endswith(".parquet"):
            continue

        partition = _extract_partition(temp_obj)
        if partition is not None:
            year, month = partition
            if replace_partition_mode and partition not in replaced_partitions:
                _replace_processed_partition(
                    hook=hook,
                    bucket_name=bucket_name,
                    processed_prefix=processed_prefix,
                    dataset=dataset,
                    year=year,
                    month=month,
                )
                replaced_partitions.add(partition)

            # temp의 partition 경로(year/month)를 유지해 processed로 승격한다.
            relative_path = temp_obj.split(f"{dataset}/run_id=", 1)[-1]
            relative_path = relative_path.split("/", 1)[-1]
            processed_obj = f"{processed_prefix.strip('/')}/{dataset}/{relative_path}"
        else:
            # 파티션 정보가 없는 파일은 기존 방식(실행시각 파티션)으로 fallback한다.
            base_name = temp_obj.rsplit("/", 1)[-1].rsplit(".", 1)[0]
            processed_obj = build_processed_object_name(
                processed_prefix=processed_prefix,
                dataset=dataset,
                ts=partition_ts,
                base_name=base_name,
            )

        hook.copy(
            source_bucket=bucket_name,
            source_object=temp_obj,
            destination_bucket=bucket_name,
            destination_object=processed_obj,
        )
        processed_objects.append(processed_obj)
        logger.info("Promoted parquet: gs://%s/%s", bucket_name, processed_obj)

    return processed_objects
