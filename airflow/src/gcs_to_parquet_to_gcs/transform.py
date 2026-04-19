from __future__ import annotations

import io
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable

from airflow.providers.google.cloud.hooks.gcs import GCSHook

from .config import DataprocConfig, PipelineConfig, build_temp_object_name
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class TransformResult:
    # transform 단계 산출물/건수 요약
    temp_objects: list[str]
    row_count_in: int
    row_count_out: int


# raw/<dataset>/ 아래 CSV 객체만 수집한다.
def list_raw_csv_objects(hook: GCSHook, bucket_name: str, raw_prefix: str, dataset: str) -> list[str]:
    normalized_raw_prefix = raw_prefix.strip("/")
    dataset_prefix = f"{normalized_raw_prefix}/{dataset}/"
    objects = hook.list(bucket_name=bucket_name, prefix=dataset_prefix) or []
    csv_objects = sorted([obj for obj in objects if obj.lower().endswith(".csv")])
    if csv_objects:
        return csv_objects

    # raw/<dataset>/ 구조가 없을 때, raw/ 아래에서 dataset 키워드가 포함된 CSV를 보조 탐색한다.
    fallback_objects = hook.list(bucket_name=bucket_name, prefix=f"{normalized_raw_prefix}/") or []
    dataset_key = dataset.lower()
    return sorted(
        [
            obj
            for obj in fallback_objects
            if obj.lower().endswith(".csv") and dataset_key in Path(obj).name.lower()
        ]
    )


# CSV 바이트를 Parquet 바이트로 변환하고 row 수를 함께 반환한다.
def _convert_csv_bytes_to_parquet_bytes(csv_bytes: bytes) -> tuple[bytes, int]:
    try:
        import pandas as pd  # type: ignore
    except ImportError as exc:
        raise ImportError("pandas and parquet engine are required for csv->parquet conversion") from exc

    df = pd.read_csv(io.BytesIO(csv_bytes))
    out = io.BytesIO()
    df.to_parquet(out, index=False)
    return out.getvalue(), int(len(df))


# GCSHook.upload의 filename 인터페이스를 사용하기 위해 /tmp 임시파일로 업로드한다.
def _upload_bytes(hook: GCSHook, bucket_name: str, object_name: str, payload: bytes) -> None:
    with io.BytesIO(payload) as data:
        # object_name을 파일명에 반영해 충돌 가능성을 줄인다.
        tmp_path = Path("/tmp") / f"tmp_{object_name.replace('/', '_')}"
        tmp_path.write_bytes(data.read())
    try:
        hook.upload(bucket_name=bucket_name, object_name=object_name, filename=str(tmp_path), mime_type="application/octet-stream")
    finally:
        # 임시 파일은 성공/실패와 관계없이 정리한다.
        if tmp_path.exists():
            tmp_path.unlink()


# raw CSV를 temp Parquet으로 변환해 저장한다.
def transform_raw_to_temp(
    hook: GCSHook,
    bucket_name: str,
    dataset: str,
    raw_prefix: str,
    temp_prefix: str,
    run_id_safe: str,
    raw_objects: Iterable[str] | None = None,
) -> TransformResult:
    # 테스트 시에는 raw_objects를 주입하고, 운영에서는 GCS에서 자동 탐색한다.
    input_objects = list(raw_objects) if raw_objects is not None else list_raw_csv_objects(hook, bucket_name, raw_prefix, dataset)
    if not input_objects:
        raise ValueError(f"No raw CSV files found: gs://{bucket_name}/{raw_prefix.strip('/')}/{dataset}/")

    temp_objects: list[str] = []
    row_count = 0
    for raw_obj in input_objects:
        # 파일 단위로 변환/저장을 수행한다.
        logger.info("Transforming raw CSV: gs://%s/%s", bucket_name, raw_obj)
        csv_bytes = hook.download(bucket_name=bucket_name, object_name=raw_obj)
        if isinstance(csv_bytes, str):
            csv_bytes = csv_bytes.encode("utf-8")
        parquet_bytes, rows = _convert_csv_bytes_to_parquet_bytes(csv_bytes)
        base_name = Path(raw_obj).stem
        temp_obj = build_temp_object_name(
            temp_prefix=temp_prefix,
            dataset=dataset,
            run_id_safe=run_id_safe,
            base_name=base_name,
        )
        _upload_bytes(hook=hook, bucket_name=bucket_name, object_name=temp_obj, payload=parquet_bytes)
        temp_objects.append(temp_obj)
        row_count += rows
        logger.info("Wrote temp parquet: gs://%s/%s", bucket_name, temp_obj)

    return TransformResult(temp_objects=temp_objects, row_count_in=row_count, row_count_out=row_count)


def _build_batch_id(stage: str, dataset: str, run_id_safe: str) -> str:
    # Dataproc batch_id 제약([a-z0-9-], 길이 4~63)에 맞게 정규화한다.
    raw = f"{stage}-{dataset}-{run_id_safe}".lower()
    normalized = re.sub(r"[^a-z0-9-]", "-", raw)
    normalized = re.sub(r"-{2,}", "-", normalized).strip("-")
    if len(normalized) < 4:
        normalized = f"{stage}-{dataset}-run"
    normalized = normalized[:63].rstrip("-")
    if not normalized:
        normalized = "batch-run"
    return normalized


# Dataproc transform 잡에서 사용할 batch payload를 생성한다.
def build_dataproc_transform_batch(
    config: PipelineConfig,
    dataproc: DataprocConfig,
    mode: str = "full_load",
    start_month: str | None = None,
    end_month: str | None = None,
) -> tuple[str, dict[str, Any]]:
    batch_id = _build_batch_id("transform", config.dataset, config.run_id_safe)
    args = [
        "--bucket",
        config.bucket_name,
        "--dataset",
        config.dataset,
        "--raw-prefix",
        config.raw_prefix,
        "--temp-prefix",
        config.temp_prefix,
        "--run-id-safe",
        config.run_id_safe,
        "--mode",
        mode,
    ]
    if start_month:
        args.extend(["--start-month", start_month])
    if end_month:
        args.extend(["--end-month", end_month])
    batch: dict[str, Any] = {
        "pyspark_batch": {
            "main_python_file_uri": dataproc.transform_main_python_file_uri,
            "args": args,
        },
        "runtime_config": {
            # 로컬/개발 프로젝트의 낮은 CPU 쿼터(예: 4 vCPU)에서도 실행되도록 최소 스펙으로 고정
            "properties": {
                "dataproc.tier": "standard",
                "spark.dynamicAllocation.enabled": "false",
                # executor는 최소 2개가 필요하다.
                "spark.executor.instances": "2",
                "spark.executor.cores": "1",
                "spark.executor.memory": "2g",
                "spark.driver.cores": "1",
                "spark.driver.memory": "2g",
                "spark.dataproc.driver.disk.size": "250g",
                "spark.dataproc.executor.disk.size": "250g",
            }
        },
        "labels": {
            "pipeline": "gcs-to-parquet-to-gcs",
            "stage": "transform",
            "dataset": config.dataset,
        },
    }
    env_config: dict[str, Any] = {}
    execution_config: dict[str, Any] = {}
    if dataproc.subnet_uri:
        # 필요 시 특정 서브넷 고정
        execution_config["subnetwork_uri"] = dataproc.subnet_uri
    if dataproc.service_account:
        # 배치 실행 서비스계정 지정
        execution_config["service_account"] = dataproc.service_account
    if dataproc.temp_bucket:
        # Dataproc 임시 스테이징 버킷 지정
        execution_config["staging_bucket"] = dataproc.temp_bucket
    if execution_config:
        env_config["execution_config"] = execution_config
    if env_config:
        batch["environment_config"] = env_config
    return batch_id, batch


def build_dataproc_transform_job(
    config: PipelineConfig,
    dataproc: DataprocConfig,
    mode: str = "full_load",
    start_month: str | None = None,
    end_month: str | None = None,
) -> tuple[str, dict[str, Any]]:
    if not dataproc.cluster_name:
        raise ValueError("cluster_name is required for Dataproc cluster job mode")
    job_id = _build_batch_id("transform", config.dataset, config.run_id_safe)
    args = [
        "--bucket",
        config.bucket_name,
        "--dataset",
        config.dataset,
        "--raw-prefix",
        config.raw_prefix,
        "--temp-prefix",
        config.temp_prefix,
        "--run-id-safe",
        config.run_id_safe,
        "--mode",
        mode,
    ]
    if start_month:
        args.extend(["--start-month", start_month])
    if end_month:
        args.extend(["--end-month", end_month])
    job: dict[str, Any] = {
        "reference": {"job_id": job_id},
        "placement": {"cluster_name": dataproc.cluster_name},
        "pyspark_job": {
            "main_python_file_uri": dataproc.transform_main_python_file_uri,
            "args": args,
            # 클러스터 기본값 의존을 줄이고 OOM 재발을 막기 위해 최소 리소스를 명시한다.
            "properties": {
                "spark.executor.instances": "2",
                "spark.executor.cores": "2",
                "spark.executor.memory": "2g",
                "spark.driver.cores": "1",
                "spark.driver.memory": "2g",
                "spark.driver.maxResultSize": "512m",
                "spark.sql.shuffle.partitions": "32",
                "spark.dynamicAllocation.enabled": "false",
            },
        },
        "labels": {
            "pipeline": "gcs-to-parquet-to-gcs",
            "stage": "transform",
            "dataset": config.dataset,
        },
    }
    return job_id, job


# Dataproc transform 배치를 제출하고 생성된 temp 객체 목록을 반환한다.
def run_transform_with_dataproc(
    config: PipelineConfig,
    dataproc: DataprocConfig,
    gcp_conn_id: str = "gcp_connections",
    submitter: Callable[[str, dict[str, Any]], Any] | None = None,
    mode: str = "full_load",
    start_month: str | None = None,
    end_month: str | None = None,
    wait_check_interval: int = 10,
    wait_timeout: float | None = 1800,
) -> TransformResult:
    batch_id, batch = build_dataproc_transform_batch(
        config=config,
        dataproc=dataproc,
        mode=mode,
        start_month=start_month,
        end_month=end_month,
    )

    if submitter:
        # 테스트에서는 외부 submitter를 주입해 실제 API 호출을 대체한다.
        submitter(batch_id, batch)
    else:
        from airflow.providers.google.cloud.hooks.dataproc import DataprocHook

        hook = DataprocHook(gcp_conn_id=gcp_conn_id)
        if dataproc.cluster_name:
            job_id, job = build_dataproc_transform_job(
                config=config,
                dataproc=dataproc,
                mode=mode,
                start_month=start_month,
                end_month=end_month,
            )
            hook.submit_job(
                project_id=dataproc.project_id,
                region=dataproc.region,
                job=job,
            )
            hook.wait_for_job(
                job_id=job_id,
                project_id=dataproc.project_id,
                region=dataproc.region,
                wait_time=wait_check_interval,
                timeout=int(wait_timeout) if wait_timeout is not None else None,
            )
            job_result = hook.get_job(
                job_id=job_id,
                project_id=dataproc.project_id,
                region=dataproc.region,
            )
            state = getattr(getattr(job_result, "status", None), "state", None)
            state_name = type(job_result.status).State(state).name if state is not None else "UNKNOWN"
            if state_name != "DONE":
                details = getattr(getattr(job_result, "status", None), "details", "")
                raise RuntimeError(
                    f"Dataproc transform job failed: job_id={job_id}, state={state_name}, details={details}"
                )
        else:
            hook.create_batch(
                project_id=dataproc.project_id,
                region=dataproc.region,
                batch=batch,
                batch_id=batch_id,
            )
            # 배치가 완료될 때까지 대기하고, 실패 상태면 즉시 예외를 올린다.
            batch_result = hook.wait_for_batch(
                batch_id=batch_id,
                region=dataproc.region,
                project_id=dataproc.project_id,
                wait_check_interval=wait_check_interval,
                timeout=wait_timeout,
            )
            if getattr(batch_result, "state", None) != 5:
                state_name = type(batch_result).State(batch_result.state).name
                message = getattr(batch_result, "state_message", "")
                raise RuntimeError(
                    f"Dataproc transform batch failed: batch_id={batch_id}, state={state_name}, message={message}"
                )

    gcs_hook = GCSHook(gcp_conn_id=gcp_conn_id)
    temp_prefix = f"{config.temp_prefix.strip('/')}/{config.dataset}/run_id={config.run_id_safe}/"
    temp_objects: list[str] = []
    # 배치 완료 직후 목록 반영 지연을 고려해 짧게 재시도한다.
    for _ in range(max(1, int(wait_check_interval)) * 3):
        temp_objects = gcs_hook.list(bucket_name=config.bucket_name, prefix=temp_prefix) or []
        if temp_objects:
            break
        time.sleep(1)
    logger.info("Dataproc transform submitted: batch_id=%s temp_files=%d", batch_id, len(temp_objects))
    return TransformResult(temp_objects=sorted(temp_objects), row_count_in=0, row_count_out=0)
