from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
import os
from pathlib import Path
from typing import Any

import pandas as pd
from pandas.api.types import is_string_dtype
from google.cloud import storage

from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


def _ensure_gcp_credentials_env() -> None:
    # Airflow 컨테이너에서 ADC가 비어 있으면 GCP_KEY_PATH를 기본 자격증명 경로로 사용한다.
    if os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
        return
    key_path = os.getenv("GCP_KEY_PATH", "").strip()
    if key_path:
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_path


# 변환 대상에서 제외할 기본 파일 목록
DEFAULT_EXCLUDE_FILES = {
    "olist_orders_dataset.csv",
    "product_category_name_translation.csv",
}

# 파일명 -> dataset 경로명 매핑 규칙
DEFAULT_DATASET_MAP = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
}


# Airflow run_id를 GCS 경로에 안전하게 쓰기 위한 치환 함수
def to_run_id_safe(run_id: str) -> str:
    return run_id.replace(":", "_")


# 로컬/노트북 실행 시 사용할 수동 run_id 생성
def build_manual_run_id() -> str:
    return f"manual__{datetime.now(timezone.utc).isoformat()}"


# 공통 타입 캐스팅:
# - *_date/*_timestamp/*_at: datetime
# - 그 외 object: 숫자 변환 가능하면 변환, 아니면 유지
def infer_and_cast(df: pd.DataFrame) -> pd.DataFrame:
    casted = df.copy()
    for col in casted.columns:
        # pandas 3에서는 문자열 컬럼이 object가 아닌 StringDtype일 수 있다.
        if not (casted[col].dtype == "object" or is_string_dtype(casted[col])):
            continue

        col_lower = col.lower()
        if col_lower.endswith("_date") or col_lower.endswith("_timestamp") or col_lower.endswith("_at"):
            casted[col] = pd.to_datetime(casted[col], errors="coerce")
        else:
            # pandas 3에서는 errors='ignore'가 제거되어,
            # 숫자 변환 가능한 컬럼만 변환하고 아니면 원본을 유지한다.
            numeric_candidate = pd.to_numeric(casted[col], errors="coerce")
            original_non_null = casted[col].notna()
            converted_non_null = numeric_candidate.notna()
            # 원본 값이 있는데 변환 후 NaN이 생기면 숫자 컬럼이 아니므로 유지
            if (original_non_null & ~converted_non_null).any():
                continue
            casted[col] = numeric_candidate
    return casted


# raw/ 아래 CSV 목록에서
# 1) csv 파일만
# 2) 제외 파일 제외
# 3) 매핑 가능한 파일만
# 필터링하여 반환
def list_target_csv_objects(
    client: storage.Client,
    bucket_name: str,
    raw_prefix: str,
    dataset_map: dict[str, str],
    exclude_files: set[str] | None = None,
) -> list[str]:
    excluded = exclude_files or set()
    bucket = client.bucket(bucket_name)
    objects = bucket.list_blobs(prefix=raw_prefix)

    targets: list[str] = []
    for obj in objects:
        object_name = obj.name
        if not object_name.endswith(".csv"):
            continue

        filename = Path(object_name).name
        if filename in excluded:
            continue
        if filename not in dataset_map:
            continue
        targets.append(object_name)

    return sorted(targets)


# 단일 CSV 파일 처리:
# - 다운로드 -> DataFrame 로드
# - 타입 캐스팅
# - parquet 직렬화
# - temp/<dataset>/run_id=... 경로로 업로드
# - 처리 메타 반환
def process_one_csv(
    client: storage.Client,
    bucket_name: str,
    object_name: str,
    run_id_safe: str,
    temp_prefix: str,
    dataset_map: dict[str, str],
) -> dict[str, Any]:
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(object_name)
    raw_bytes = blob.download_as_bytes()

    input_df = pd.read_csv(BytesIO(raw_bytes))
    row_count_in = int(len(input_df))
    output_df = infer_and_cast(input_df)
    row_count_out = int(len(output_df))

    filename = Path(object_name).name
    dataset = dataset_map[filename]
    base_name = filename.removesuffix(".csv")
    output_object = f"{temp_prefix.strip('/')}/{dataset}/run_id={run_id_safe}/{base_name}.parquet"

    parquet_buf = BytesIO()
    output_df.to_parquet(parquet_buf, index=False)
    parquet_buf.seek(0)
    bucket.blob(output_object).upload_from_file(parquet_buf, content_type="application/octet-stream")

    return {
        "input_object": object_name,
        "output_object": output_object,
        "dataset": dataset,
        "row_count_in": row_count_in,
        "row_count_out": row_count_out,
    }


# 배치 실행 진입점:
# - 대상 파일 목록 조회
# - 파일별 처리 반복
# - 처리 결과 리스트 반환
def run_csv_to_parquet(
    bucket_name: str,
    raw_prefix: str = "raw/",
    temp_prefix: str = "temp",
    run_id: str | None = None,
    dataset_map: dict[str, str] | None = None,
    exclude_files: set[str] | None = None,
) -> list[dict[str, Any]]:
    mapping = dataset_map or DEFAULT_DATASET_MAP
    excluded = exclude_files or DEFAULT_EXCLUDE_FILES

    _ensure_gcp_credentials_env()
    client = storage.Client()
    run_id_safe = to_run_id_safe(run_id or build_manual_run_id())
    targets = list_target_csv_objects(
        client=client,
        bucket_name=bucket_name,
        raw_prefix=raw_prefix,
        dataset_map=mapping,
        exclude_files=excluded,
    )
    if not targets:
        raise ValueError("No target CSV files found in raw prefix.")

    results: list[dict[str, Any]] = []
    for obj in targets:
        result = process_one_csv(
            client=client,
            bucket_name=bucket_name,
            object_name=obj,
            run_id_safe=run_id_safe,
            temp_prefix=temp_prefix,
            dataset_map=mapping,
        )
        results.append(result)
        logger.info(
            # 파일 단위 처리 성공 로그
            "CSV->Parquet OK input=%s output=%s rows=%d",
            result["input_object"],
            result["output_object"],
            result["row_count_out"],
        )

    return results
