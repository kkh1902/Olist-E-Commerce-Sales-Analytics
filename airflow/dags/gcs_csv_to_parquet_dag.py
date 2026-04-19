from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.models import Variable
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import get_current_context, task

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.gcs_csv_to_gcs.csv_to_parquet import (
    DEFAULT_DATASET_MAP,
    DEFAULT_EXCLUDE_FILES,
    run_csv_to_parquet,
)
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


def _var(name: str, default: str) -> str:
    return Variable.get(name, default_var=default).strip()


with DAG(
    dag_id="gcs_csv_to_parquet",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["gcs", "csv", "parquet"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="transform_csv_to_parquet")
    def transform_csv_to_parquet_task() -> dict[str, Any]:
        context = get_current_context()
        run_id = str(context["run_id"])

        bucket_name = _var("GCS_BUCKET", "dev_olist_ecommerce_data")
        raw_prefix = _var("GCS_RAW_PREFIX", "raw/")
        temp_prefix = _var("GCS_TEMP_PREFIX", "temp")

        # orders/seed 파일은 기본 제외 대상으로 둔다.
        results = run_csv_to_parquet(
            bucket_name=bucket_name,
            raw_prefix=raw_prefix,
            temp_prefix=temp_prefix,
            run_id=run_id,
            dataset_map=DEFAULT_DATASET_MAP,
            exclude_files=DEFAULT_EXCLUDE_FILES,
        )

        total_rows_in = sum(int(r["row_count_in"]) for r in results)
        total_rows_out = sum(int(r["row_count_out"]) for r in results)
        logger.info(
            "gcs_csv_to_parquet completed files=%d rows_in=%d rows_out=%d",
            len(results),
            total_rows_in,
            total_rows_out,
        )

        return {
            "files": len(results),
            "rows_in": total_rows_in,
            "rows_out": total_rows_out,
        }

    end = EmptyOperator(task_id="end")

    start >> transform_csv_to_parquet_task() >> end
