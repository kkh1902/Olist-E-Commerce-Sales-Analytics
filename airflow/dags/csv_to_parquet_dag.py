from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.models import Variable
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import get_current_context, task

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.gcs_to_parquet_to_gcs.config import DataprocConfig, PipelineConfig
from src.gcs_to_parquet_to_gcs.transform import list_raw_csv_objects, run_transform_with_dataproc
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


def _required_var(name: str) -> str:
    value = Variable.get(name, default_var="").strip()
    if not value:
        raise ValueError(f"Missing required Airflow Variable: {name}")
    return value


def _build_pipeline_config(context: dict[str, Any], dataset: str) -> PipelineConfig:
    return PipelineConfig(
        bucket_name=_required_var("GCS_BUCKET"),
        dataset=dataset,
        run_id=str(context["run_id"]),
        raw_prefix=Variable.get("GCS_RAW_PREFIX", default_var="raw"),
        temp_prefix=Variable.get("GCS_TEMP_PREFIX", default_var="temp"),
        processed_prefix=Variable.get("GCS_PROCESSED_PREFIX", default_var="processed"),
        rejected_prefix=Variable.get("GCS_REJECTED_PREFIX", default_var="rejected"),
    )


def _build_dataproc_config() -> DataprocConfig:
    return DataprocConfig(
        project_id=_required_var("DATAPROC_PROJECT_ID"),
        region=_required_var("DATAPROC_REGION"),
        transform_main_python_file_uri=_required_var("DATAPROC_TRANSFORM_MAIN_PY"),
        dq_main_python_file_uri=Variable.get("DATAPROC_DQ_MAIN_PY", default_var="gs://dummy/dq.py"),
        monitoring_prefix=Variable.get("GCS_MONITORING_PREFIX", default_var="monitoring/ge"),
        cluster_name=Variable.get("DATAPROC_CLUSTER_NAME", default_var="").strip() or None,
        subnet_uri=Variable.get("DATAPROC_SUBNET_URI", default_var="").strip() or None,
        service_account=Variable.get("DATAPROC_SERVICE_ACCOUNT", default_var="").strip() or None,
        temp_bucket=Variable.get("DATAPROC_STAGING_BUCKET", default_var="").strip() or None,
    )


def _build_run_options(context: dict[str, Any]) -> dict[str, str]:
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    mode = str(conf.get("mode", "full_load")).strip().lower()
    if mode not in {"full_load", "backfill", "incremental"}:
        raise ValueError("Invalid mode. Expected one of: full_load, backfill, incremental")

    return {
        "mode": mode,
        "start_month": str(conf.get("start_month", "")).strip(),
        "end_month": str(conf.get("end_month", "")).strip(),
    }


with DAG(
    dag_id="csv_to_parquet",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["gcs", "csv", "parquet", "dataproc"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="check_raw")
    def check_raw_task() -> dict[str, Any]:
        context = get_current_context()
        dataset = Variable.get("DATASET_NAME", default_var="orders")
        gcp_conn_id = Variable.get("GCP_CONN_ID", default_var="gcp_connections")
        config = _build_pipeline_config(context, dataset)
        hook = GCSHook(gcp_conn_id=gcp_conn_id)
        raw_objects = list_raw_csv_objects(
            hook=hook,
            bucket_name=config.bucket_name,
            raw_prefix=config.raw_prefix,
            dataset=config.dataset,
        )
        if not raw_objects:
            raise ValueError(f"No raw CSV found: gs://{config.bucket_name}/{config.raw_prefix}/{config.dataset}/")

        run_options = _build_run_options(context)
        logger.info("Raw check passed: dataset=%s file_count=%d", config.dataset, len(raw_objects))
        return {
            "dataset": config.dataset,
            "raw_file_count": len(raw_objects),
            "mode": run_options["mode"],
            "start_month": run_options["start_month"],
            "end_month": run_options["end_month"],
        }

    @task(task_id="transform_csv_to_parquet")
    def transform_task(raw_info: dict[str, Any]) -> dict[str, Any]:
        context = get_current_context()
        gcp_conn_id = Variable.get("GCP_CONN_ID", default_var="gcp_connections")
        config = _build_pipeline_config(context, str(raw_info["dataset"]))
        dataproc = _build_dataproc_config()

        result = run_transform_with_dataproc(
            config=config,
            dataproc=dataproc,
            gcp_conn_id=gcp_conn_id,
            mode=str(raw_info.get("mode", "full_load")),
            start_month=str(raw_info.get("start_month", "")).strip() or None,
            end_month=str(raw_info.get("end_month", "")).strip() or None,
        )

        logger.info(
            "Transform complete: dataset=%s raw_files=%d temp_objects=%d rows=%d",
            config.dataset,
            int(raw_info["raw_file_count"]),
            len(result.temp_objects),
            int(result.row_count_out),
        )

        return {
            "dataset": config.dataset,
            "raw_file_count": int(raw_info["raw_file_count"]),
            "temp_object_count": len(result.temp_objects),
            "row_count_in": int(result.row_count_in),
            "row_count_out": int(result.row_count_out),
        }

    end = EmptyOperator(task_id="end")

    raw_info = check_raw_task()
    transformed = transform_task(raw_info)
    start >> raw_info >> transformed >> end
