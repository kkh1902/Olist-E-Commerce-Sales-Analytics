from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.models import Variable
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import get_current_context, task
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.gcs_to_parquet_to_gcs.config import DataprocConfig, PipelineConfig
from src.gcs_to_parquet_to_gcs.dq_ge import run_dq_with_dataproc
from src.gcs_to_parquet_to_gcs.promote import promote_temp_to_processed
from src.gcs_to_parquet_to_gcs.reject import write_rejection
from src.gcs_to_parquet_to_gcs.transform import list_raw_csv_objects, run_transform_with_dataproc
from src.utils.logging_utils import get_logger
from src.utils.slack_alerts import send_pipeline_failure_alert, send_pipeline_success_alert

logger = get_logger(__name__)


def _required_var(name: str) -> str:
    # 필수 Variable 누락 시 DAG 실행 초기에 즉시 실패시켜 원인 파악 시간을 줄인다.
    value = Variable.get(name, default_var="").strip()
    if not value:
        raise ValueError(f"Missing required Airflow Variable: {name}")
    return value


def _build_pipeline_config(context: dict[str, Any], dataset: str) -> PipelineConfig:
    # run_id를 포함한 공통 경로 설정을 매 태스크에서 동일 규칙으로 생성한다.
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
    # Dataproc 클러스터/서버리스 공용 설정을 한곳에서 구성한다.
    return DataprocConfig(
        project_id=_required_var("DATAPROC_PROJECT_ID"),
        region=_required_var("DATAPROC_REGION"),
        transform_main_python_file_uri=_required_var("DATAPROC_TRANSFORM_MAIN_PY"),
        dq_main_python_file_uri=_required_var("DATAPROC_DQ_MAIN_PY"),
        monitoring_prefix=Variable.get("GCS_MONITORING_PREFIX", default_var="monitoring/ge"),
        cluster_name=Variable.get("DATAPROC_CLUSTER_NAME", default_var="").strip() or None,
        subnet_uri=Variable.get("DATAPROC_SUBNET_URI", default_var="").strip() or None,
        service_account=Variable.get("DATAPROC_SERVICE_ACCOUNT", default_var="").strip() or None,
        temp_bucket=Variable.get("DATAPROC_STAGING_BUCKET", default_var="").strip() or None,
    )


def _build_allowed_values() -> dict[str, set[object]]:
    # 허용 order_status 목록은 Variable로 운영 중 변경할 수 있게 유지한다.
    allowed_statuses = Variable.get(
        "ORDER_STATUS_ALLOWED",
        default_var="created,approved,invoiced,processing,shipped,delivered,canceled,unavailable",
    )
    return {"order_status": {v.strip() for v in allowed_statuses.split(",") if v.strip()}}


def _build_run_options(context: dict[str, Any]) -> dict[str, str]:
    # dag_run.conf로 실행 모드를 제어한다.
    # - full_load: 전체 적재
    # - backfill: start_month~end_month 범위 적재
    # - incremental: 최근분 증분 적재
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run and dag_run.conf else {}
    mode = str(conf.get("mode", "full_load")).strip().lower()
    if mode not in {"full_load", "backfill", "incremental"}:
        raise ValueError("Invalid mode. Expected one of: full_load, backfill, incremental")
    start_month = str(conf.get("start_month", "")).strip()
    end_month = str(conf.get("end_month", "")).strip()
    return {
        "mode": mode,
        "start_month": start_month,
        "end_month": end_month,
    }


def _build_failure_reason(
    *,
    config: PipelineConfig,
    failure_stage: str,
    failure_type: str,
    task_id: str,
    message: str,
    row_count_in: int,
    row_count_out: int,
    dq_rule: str | None = None,
) -> dict[str, object]:
    # reason.json 필수 스키마를 공통 빌더로 맞춘다.
    payload: dict[str, object] = {
        "version": "1.0",
        "dataset": config.dataset,
        "failure_stage": failure_stage,
        "failure_type": failure_type,
        "dag_id": "gcs_to_parquet_to_gcs",
        "task_id": task_id,
        "run_id": config.run_id_safe,
        "message": message,
        "row_count_in": row_count_in,
        "row_count_out": row_count_out,
    }
    if dq_rule:
        payload["dq_rule"] = dq_rule
    return payload


def _is_true(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


with DAG(
    dag_id="gcs_to_parquet_to_gcs",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["gcs", "parquet", "dataproc", "dataplex"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task(task_id="check_raw")
    def check_raw_task() -> dict[str, Any]:
        # 변환 시작 전에 raw 파일 존재를 확인해 불필요한 Dataproc 잡 실행을 막는다.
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
        # 일부 적재는 raw/<dataset>/ 대신 raw/ 루트에 파일이 들어오므로
        # transform 잡의 fallback 규칙과 동일하게 dataset 키워드 파일도 허용한다.
        if not raw_objects:
            raw_prefix = config.raw_prefix.strip("/")
            root_objects = hook.list(bucket_name=config.bucket_name, prefix=f"{raw_prefix}/") or []
            raw_objects = sorted(
                [
                    obj
                    for obj in root_objects
                    if obj.lower().endswith(".csv") and config.dataset.lower() in Path(obj).name.lower()
                ]
            )
        if not raw_objects:
            # 실패 알림에서 활용할 수 있도록 원인 메시지를 XCom에 남긴다.
            context["ti"].xcom_push(key="failure_message", value="No raw CSV files found")
            context["ti"].xcom_push(key="failure_stage", value="check_raw")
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

    @task(task_id="transform_to_temp")
    def transform_to_temp_task(raw_info: dict[str, Any]) -> dict[str, Any]:
        # transform 실패 시 rejected/transform/meta/reason.json을 기록하고 실패시킨다.
        context = get_current_context()
        dataset = str(raw_info["dataset"])
        gcp_conn_id = Variable.get("GCP_CONN_ID", default_var="gcp_connections")
        config = _build_pipeline_config(context, dataset)
        dataproc = _build_dataproc_config()
        hook = GCSHook(gcp_conn_id=gcp_conn_id)
        try:
            result = run_transform_with_dataproc(
                config=config,
                dataproc=dataproc,
                gcp_conn_id=gcp_conn_id,
                mode=str(raw_info.get("mode", "full_load")),
                start_month=str(raw_info.get("start_month", "")).strip() or None,
                end_month=str(raw_info.get("end_month", "")).strip() or None,
            )
        except Exception as exc:
            reason = _build_failure_reason(
                config=config,
                failure_stage="transform",
                failure_type=exc.__class__.__name__,
                task_id="transform_to_temp",
                message=str(exc),
                row_count_in=0,
                row_count_out=0,
            )
            reject_result = write_rejection(
                hook=hook,
                bucket_name=config.bucket_name,
                dataset=config.dataset,
                rejected_prefix=config.rejected_prefix,
                run_id_safe=config.run_id_safe,
                failure_stage="transform",
                reason=reason,
                temp_objects=None,
            )
            # 실패 알림에서 사용할 메시지/메타를 XCom으로 전달한다.
            context["ti"].xcom_push(key="failure_message", value=str(exc))
            context["ti"].xcom_push(key="failure_stage", value="transform")
            context["ti"].xcom_push(key="reason_object", value=str(reject_result["reason_object"]))
            raise

        return {
            "dataset": config.dataset,
            "temp_objects": result.temp_objects,
            "row_count_in": result.row_count_in,
            "row_count_out": result.row_count_out,
            "raw_file_count": int(raw_info["raw_file_count"]),
            "mode": str(raw_info.get("mode", "full_load")),
            "start_month": str(raw_info.get("start_month", "")),
            "end_month": str(raw_info.get("end_month", "")),
        }

    @task(task_id="dq_check")
    def dq_check_task(transform_info: dict[str, Any]) -> dict[str, Any]:
        # DQ 실패 시 temp 데이터를 rejected/dq/data로 복사하고 reason.json을 남긴다.
        context = get_current_context()
        dataset = str(transform_info["dataset"])
        gcp_conn_id = Variable.get("GCP_CONN_ID", default_var="gcp_connections")
        config = _build_pipeline_config(context, dataset)
        dataproc = _build_dataproc_config()
        hook = GCSHook(gcp_conn_id=gcp_conn_id)
        temp_objects = list(transform_info["temp_objects"])
        try:
            dq_result = run_dq_with_dataproc(
                config=config,
                dataproc=dataproc,
                gcp_conn_id=gcp_conn_id,
                required_columns=["order_id", "order_status"],
                unique_key="order_id",
                allowed_values=_build_allowed_values(),
            )
        except Exception as exc:
            reason = _build_failure_reason(
                config=config,
                failure_stage="dq",
                failure_type=exc.__class__.__name__,
                task_id="dq_check",
                message=str(exc),
                row_count_in=int(transform_info["row_count_in"]),
                row_count_out=int(transform_info["row_count_out"]),
            )
            reject_result = write_rejection(
                hook=hook,
                bucket_name=config.bucket_name,
                dataset=config.dataset,
                rejected_prefix=config.rejected_prefix,
                run_id_safe=config.run_id_safe,
                failure_stage="dq",
                reason=reason,
                temp_objects=temp_objects,
            )
            context["ti"].xcom_push(key="failure_message", value=str(exc))
            context["ti"].xcom_push(key="failure_stage", value="dq")
            context["ti"].xcom_push(key="reason_object", value=str(reject_result["reason_object"]))
            raise

        if not dq_result.passed:
            reason = _build_failure_reason(
                config=config,
                failure_stage="dq",
                failure_type="expectation_failed",
                task_id="dq_check",
                message=";".join(dq_result.failed_rules),
                row_count_in=int(transform_info["row_count_in"]),
                row_count_out=int(transform_info["row_count_out"]),
                dq_rule=",".join(dq_result.failed_rules),
            )
            reject_result = write_rejection(
                hook=hook,
                bucket_name=config.bucket_name,
                dataset=config.dataset,
                rejected_prefix=config.rejected_prefix,
                run_id_safe=config.run_id_safe,
                failure_stage="dq",
                reason=reason,
                temp_objects=temp_objects,
            )
            context["ti"].xcom_push(key="failure_message", value=";".join(dq_result.failed_rules))
            context["ti"].xcom_push(key="failure_stage", value="dq")
            context["ti"].xcom_push(key="reason_object", value=str(reject_result["reason_object"]))
            raise ValueError("DQ check failed")

        return transform_info

    @task(task_id="promote_to_processed")
    def promote_to_processed_task(dq_info: dict[str, Any]) -> dict[str, Any]:
        # DQ 통과한 temp 파일만 processed로 승격한다.
        context = get_current_context()
        dataset = str(dq_info["dataset"])
        gcp_conn_id = Variable.get("GCP_CONN_ID", default_var="gcp_connections")
        config = _build_pipeline_config(context, dataset)
        hook = GCSHook(gcp_conn_id=gcp_conn_id)
        processed_objects = promote_temp_to_processed(
            hook=hook,
            bucket_name=config.bucket_name,
            dataset=config.dataset,
            processed_prefix=config.processed_prefix,
            temp_objects=list(dq_info["temp_objects"]),
            partition_ts=datetime.now(timezone.utc),
            mode=str(dq_info.get("mode", "full_load")),
        )
        return {
            "dataset": dataset,
            "raw_file_count": int(dq_info["raw_file_count"]),
            "temp_file_count": len(dq_info["temp_objects"]),
            "processed_file_count": len(processed_objects),
            "mode": str(dq_info.get("mode", "full_load")),
        }

    @task(task_id="run_dataplex_dq_scan")
    def run_dataplex_dq_scan_task(summary: dict[str, Any]) -> dict[str, Any]:
        """
        Dataplex Data Quality Scan을 선택적으로 실행한다.

        Airflow Variable:
        - DATAPLEX_DQ_ENABLED: true/false (기본 false)
        - DATAPLEX_PROJECT_ID: Dataplex 프로젝트 ID
        - DATAPLEX_REGION: Dataplex 리전
        - DATAPLEX_DATA_QUALITY_SCAN_ID: 실행할 Data Quality Scan ID
        - DATAPLEX_DQ_RESULT_TIMEOUT: 결과 대기 초 (기본 900)
        """
        context = get_current_context()
        enabled = _is_true(Variable.get("DATAPLEX_DQ_ENABLED", default_var="false"))
        if not enabled:
            logger.info("Dataplex DQ scan is disabled (DATAPLEX_DQ_ENABLED=false).")
            return summary

        from airflow.providers.google.cloud.operators.dataplex import DataplexRunDataQualityScanOperator

        gcp_conn_id = Variable.get("GCP_CONN_ID", default_var="gcp_connections")
        result_timeout = int(Variable.get("DATAPLEX_DQ_RESULT_TIMEOUT", default_var="900"))
        project_id = _required_var("DATAPLEX_PROJECT_ID")
        region = _required_var("DATAPLEX_REGION")
        data_scan_id = _required_var("DATAPLEX_DATA_QUALITY_SCAN_ID")

        try:
            # 실패 시 이 태스크를 실패 처리해 notify_failure가 상세 원인을 전송하도록 한다.
            operator = DataplexRunDataQualityScanOperator(
                task_id="__run_dataplex_dq_scan_inner",
                project_id=project_id,
                region=region,
                data_scan_id=data_scan_id,
                gcp_conn_id=gcp_conn_id,
                asynchronous=False,
                fail_on_dq_failure=True,
                result_timeout=float(result_timeout),
                deferrable=False,
            )
            scan_result = operator.execute(context=context)
            logger.info(
                "Dataplex DQ scan completed: project=%s region=%s scan_id=%s result=%s",
                project_id,
                region,
                data_scan_id,
                scan_result,
            )
            return summary
        except Exception as exc:
            context["ti"].xcom_push(key="failure_message", value=f"Dataplex DQ scan failed: {exc}")
            context["ti"].xcom_push(key="failure_stage", value="dataplex_dq_scan")
            raise

    @task(task_id="notify_success", trigger_rule=TriggerRule.ALL_SUCCESS)
    def notify_success_task(summary: dict[str, Any]) -> None:
        # 전체 성공 시 Slack 성공 알림을 보낸다.
        context = get_current_context()
        send_pipeline_success_alert(
            webhook_url=Variable.get("SLACK_WEBHOOK_URL", default_var=""),
            dag_id=context["dag"].dag_id,
            run_id=str(context["run_id"]),
            dataset=str(summary["dataset"]),
            raw_files=int(summary["raw_file_count"]),
            temp_files=int(summary["temp_file_count"]),
            processed_files=int(summary["processed_file_count"]),
        )

    @task(task_id="notify_failure", trigger_rule=TriggerRule.ONE_FAILED)
    def notify_failure_task() -> None:
        # upstream 중 하나라도 실패하면 Slack 실패 알림을 전송한다.
        context = get_current_context()
        dag_run = context["dag_run"]
        task_instances = dag_run.get_task_instances()
        failed_tasks = sorted(
            [ti.task_id for ti in task_instances if ti.state in {"failed", "upstream_failed"} and ti.task_id != "notify_failure"]
        )

        # 실패 메시지는 check_raw/transform_to_temp/dq_check 태스크에서 xcom_push한 값을 우선 사용한다.
        ti = context["ti"]
        failure_message = None
        reason_object = None
        for upstream_task in ["run_dataplex_dq_scan", "dq_check", "transform_to_temp", "check_raw"]:
            message = ti.xcom_pull(task_ids=upstream_task, key="failure_message")
            reason = ti.xcom_pull(task_ids=upstream_task, key="reason_object")
            if message and not failure_message:
                failure_message = str(message)
            if reason and not reason_object:
                reason_object = str(reason)

        dataset = Variable.get("DATASET_NAME", default_var="orders")
        send_pipeline_failure_alert(
            webhook_url=Variable.get("SLACK_WEBHOOK_URL", default_var=""),
            dag_id=context["dag"].dag_id,
            run_id=str(context["run_id"]),
            dataset=dataset,
            failed_tasks=failed_tasks,
            failure_message=failure_message,
            reason_object=reason_object,
            bucket_name=Variable.get("GCS_BUCKET", default_var=""),
        )

    # end는 성공/실패 알림 중 하나 이상 성공했을 때 마무리되도록 설정한다.
    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    checked = check_raw_task()
    transformed = transform_to_temp_task(checked)
    dq_checked = dq_check_task(transformed)
    promoted = promote_to_processed_task(dq_checked)
    dataplex_scanned = run_dataplex_dq_scan_task(promoted)
    success_notified = notify_success_task(dataplex_scanned)
    failure_notified = notify_failure_task()

    start >> checked
    checked >> transformed >> dq_checked >> promoted >> dataplex_scanned >> success_notified >> end
    [checked, transformed, dq_checked, promoted, dataplex_scanned] >> failure_notified >> end
