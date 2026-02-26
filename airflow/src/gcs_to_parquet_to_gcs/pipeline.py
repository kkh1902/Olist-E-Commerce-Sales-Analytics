from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from airflow.providers.google.cloud.hooks.gcs import GCSHook

from .config import DataprocConfig, PipelineConfig
from .dq_ge import DQResult, run_dq_with_dataproc, validate_temp_objects_with_ge_fallback
from .promote import promote_temp_to_processed
from .reject import write_rejection
from .transform import TransformResult, run_transform_with_dataproc, transform_raw_to_temp
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class PipelineResult:
    # 파이프라인 최종 상태 요약
    status: str
    temp_objects: list[str]
    processed_objects: list[str]
    rejected_reason_object: str | None
    dq_result: DQResult | None
    row_count_in: int
    row_count_out: int


def _build_temp_run_prefix(config: PipelineConfig) -> str:
    return f"{config.temp_prefix.strip('/')}/{config.dataset}/run_id={config.run_id_safe}/"


def _resolve_idempotency(
    hook: GCSHook,
    config: PipelineConfig,
    mode: str,
) -> tuple[str, list[str]]:
    temp_run_prefix = _build_temp_run_prefix(config)
    existing_temp_objects = hook.list(bucket_name=config.bucket_name, prefix=temp_run_prefix) or []

    if not existing_temp_objects:
        return "continue", []

    if mode == "fail":
        raise FileExistsError(
            f"Existing objects found for run_id={config.run_id_safe}: "
            f"gs://{config.bucket_name}/{temp_run_prefix}"
        )

    if mode == "skip":
        logger.warning("Skipping run due to existing run_id data: %s", config.run_id_safe)
        return "skip", existing_temp_objects

    if mode == "overwrite":
        for obj in existing_temp_objects:
            hook.delete(bucket_name=config.bucket_name, object_name=obj)
        logger.info("Deleted %d existing temp object(s) for overwrite mode", len(existing_temp_objects))
        return "continue", []

    raise ValueError(f"Unsupported idempotency_mode: {mode}. Expected one of: fail, skip, overwrite")


def run_pipeline(
    config: PipelineConfig,
    gcp_conn_id: str = "gcp_connections",
    partition_ts: datetime | None = None,
    required_columns: list[str] | None = None,
    unique_key: str | None = "order_id",
    allowed_values: dict[str, set[object]] | None = None,
    idempotency_mode: str = "fail",
    execution_backend: str = "local",
    dataproc_config: DataprocConfig | None = None,
) -> PipelineResult:
    # Airflow Connection 기반 GCS Hook 생성
    hook = GCSHook(gcp_conn_id=gcp_conn_id)
    partition_ts = partition_ts or datetime.now(timezone.utc)
    required_columns = required_columns or []
    allowed_values = allowed_values or {}
    idempotency_mode = idempotency_mode.strip().lower()
    execution_backend = execution_backend.strip().lower()

    # 같은 run_id 재실행 정책(fail/skip/overwrite)을 먼저 적용한다.
    idempotency_action, existing_objects = _resolve_idempotency(
        hook=hook,
        config=config,
        mode=idempotency_mode,
    )
    if idempotency_action == "skip":
        return PipelineResult(
            status="skipped",
            temp_objects=existing_objects,
            processed_objects=[],
            rejected_reason_object=None,
            dq_result=None,
            row_count_in=0,
            row_count_out=0,
        )

    try:
        # 1) raw -> temp 변환
        if execution_backend == "dataproc":
            if dataproc_config is None:
                raise ValueError("dataproc_config is required when execution_backend='dataproc'")
            # Dataproc Batch로 transform 실행
            transform_result = run_transform_with_dataproc(
                config=config,
                dataproc=dataproc_config,
                gcp_conn_id=gcp_conn_id,
            )
        elif execution_backend == "local":
            transform_result = transform_raw_to_temp(
                hook=hook,
                bucket_name=config.bucket_name,
                dataset=config.dataset,
                raw_prefix=config.raw_prefix,
                temp_prefix=config.temp_prefix,
                run_id_safe=config.run_id_safe,
            )
        else:
            raise ValueError("Unsupported execution_backend. Expected one of: local, dataproc")
    except Exception as exc:
        # transform 실패는 rejected/meta 기록 후 즉시 실패 처리
        reason_meta = {
            "version": "1.0",
            "dataset": config.dataset,
            "failure_stage": "transform",
            "failure_type": exc.__class__.__name__,
            "dag_id": "gcs_to_parquet_to_gcs",
            "task_id": "transform_to_temp",
            "run_id": config.run_id_safe,
            "message": str(exc),
            "row_count_in": 0,
            "row_count_out": 0,
        }
        reject_result = write_rejection(
            hook=hook,
            bucket_name=config.bucket_name,
            dataset=config.dataset,
            rejected_prefix=config.rejected_prefix,
            run_id_safe=config.run_id_safe,
            failure_stage="transform",
            reason=reason_meta,
            temp_objects=None,
        )
        raise RuntimeError(reject_result["reason_object"]) from exc

    # 2) temp 데이터에 대해 DQ 검사 수행
    if execution_backend == "dataproc":
        if dataproc_config is None:
            raise ValueError("dataproc_config is required when execution_backend='dataproc'")
        # Dataproc Batch로 DQ를 실행하고 monitoring 결과를 읽는다.
        dq_result = run_dq_with_dataproc(
            config=config,
            dataproc=dataproc_config,
            gcp_conn_id=gcp_conn_id,
            required_columns=required_columns,
            unique_key=unique_key,
            allowed_values=allowed_values,
        )
    else:
        dq_result = validate_temp_objects_with_ge_fallback(
            hook=hook,
            bucket_name=config.bucket_name,
            temp_objects=transform_result.temp_objects,
            required_columns=required_columns,
            unique_key=unique_key,
            allowed_values=allowed_values,
        )

    if not dq_result.passed:
        # DQ 실패는 temp 데이터를 rejected/data로 보존하고 메타를 남긴다.
        reason_meta = {
            "version": "1.0",
            "dataset": config.dataset,
            "failure_stage": "dq",
            "failure_type": "expectation_failed",
            "dag_id": "gcs_to_parquet_to_gcs",
            "task_id": "dq_ge_check",
            "run_id": config.run_id_safe,
            "message": ";".join(dq_result.failed_rules),
            "row_count_in": transform_result.row_count_in,
            "row_count_out": transform_result.row_count_out,
            "dq_rule": ",".join(dq_result.failed_rules),
        }
        reject_result = write_rejection(
            hook=hook,
            bucket_name=config.bucket_name,
            dataset=config.dataset,
            rejected_prefix=config.rejected_prefix,
            run_id_safe=config.run_id_safe,
            failure_stage="dq",
            reason=reason_meta,
            temp_objects=transform_result.temp_objects,
        )
        raise ValueError(reject_result["reason_object"])

    # 3) DQ 통과 시 processed로 승격
    processed_objects = promote_temp_to_processed(
        hook=hook,
        bucket_name=config.bucket_name,
        dataset=config.dataset,
        processed_prefix=config.processed_prefix,
        temp_objects=transform_result.temp_objects,
        partition_ts=partition_ts,
    )

    # 최종 성공 로그
    logger.info(
        "Pipeline completed: dataset=%s run_id=%s temp_files=%d processed_files=%d",
        config.dataset,
        config.run_id_safe,
        len(transform_result.temp_objects),
        len(processed_objects),
    )
    return PipelineResult(
        status="success",
        temp_objects=transform_result.temp_objects,
        processed_objects=processed_objects,
        rejected_reason_object=None,
        dq_result=dq_result,
        row_count_in=transform_result.row_count_in,
        row_count_out=transform_result.row_count_out,
    )
