from __future__ import annotations

import io
import json
import re
import time
from dataclasses import dataclass
from typing import Any

from airflow.providers.google.cloud.hooks.gcs import GCSHook

from .config import DataprocConfig, PipelineConfig, build_dq_result_object_name
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class DQResult:
    # DQ 검증 결과 표준 형태
    passed: bool
    failed_rules: list[str]
    metrics: dict[str, Any]
    engine: str


# pandas 결측치(NaN/NaT)까지 포함해 null 여부를 판단한다.
def _is_null(value: Any) -> bool:
    if value is None:
        return True
    try:
        import pandas as pd  # type: ignore

        return bool(pd.isna(value))
    except ImportError:
        return False


# temp parquet 객체 목록을 읽어서 DQ 검증용 레코드로 펼친다.
def _load_records_from_temp_objects(
    hook: GCSHook,
    bucket_name: str,
    temp_objects: list[str],
) -> list[dict[str, Any]]:
    try:
        import pandas as pd  # type: ignore
    except ImportError as exc:
        raise ImportError("pandas and parquet engine are required for temp parquet DQ validation") from exc

    frames = []
    for obj in temp_objects:
        parquet_bytes = hook.download(bucket_name=bucket_name, object_name=obj)
        if isinstance(parquet_bytes, str):
            parquet_bytes = parquet_bytes.encode("utf-8")
        frames.append(pd.read_parquet(io.BytesIO(parquet_bytes)))

    if not frames:
        return []

    merged = pd.concat(frames, ignore_index=True)
    return merged.to_dict(orient="records")


# GE 연동 전 단계에서 사용할 경량 검증기(fallback).
def validate_records_with_ge_fallback(
    records: list[dict[str, Any]],
    required_columns: list[str],
    unique_key: str | None = None,
    allowed_values: dict[str, set[Any]] | None = None,
) -> DQResult:
    failed_rules: list[str] = []
    row_count = len(records)

    # 필수 컬럼 존재 여부 확인
    if required_columns:
        record_columns = set(records[0].keys()) if records else set()
        missing = sorted([col for col in required_columns if col not in record_columns])
        if missing:
            failed_rules.append(f"required_columns_missing:{','.join(missing)}")

    # unique_key 기준 not-null/중복 검사
    if unique_key:
        seen: set[Any] = set()
        duplicates = 0
        nulls = 0
        for rec in records:
            val = rec.get(unique_key)
            if _is_null(val):
                nulls += 1
                continue
            if val in seen:
                duplicates += 1
            seen.add(val)
        if nulls > 0:
            failed_rules.append(f"not_null_failed:{unique_key}")
        if duplicates > 0:
            failed_rules.append(f"unique_failed:{unique_key}")

    # 허용값 집합(enum) 검사
    if allowed_values:
        for col, allowed in allowed_values.items():
            invalid = 0
            for rec in records:
                value = rec.get(col)
                if _is_null(value):
                    continue
                if value not in allowed:
                    invalid += 1
            if invalid > 0:
                failed_rules.append(f"allowed_values_failed:{col}")

    # 실패 룰이 하나라도 있으면 실패로 판정한다.
    return DQResult(
        passed=len(failed_rules) == 0,
        failed_rules=failed_rules,
        metrics={"row_count": row_count, "failed_rule_count": len(failed_rules)},
        engine="fallback",
    )


# temp parquet를 직접 읽어서 DQ를 수행하는 파이프라인용 진입점.
def validate_temp_objects_with_ge_fallback(
    hook: GCSHook,
    bucket_name: str,
    temp_objects: list[str],
    required_columns: list[str],
    unique_key: str | None = None,
    allowed_values: dict[str, set[Any]] | None = None,
) -> DQResult:
    records = _load_records_from_temp_objects(hook=hook, bucket_name=bucket_name, temp_objects=temp_objects)
    return validate_records_with_ge_fallback(
        records=records,
        required_columns=required_columns,
        unique_key=unique_key,
        allowed_values=allowed_values,
    )


def _build_batch_id(stage: str, dataset: str, run_id_safe: str) -> str:
    # Dataproc batch_id 규칙에 맞지 않는 문자를 제거/치환한다.
    raw = f"{stage}-{dataset}-{run_id_safe}".lower()
    normalized = re.sub(r"[^a-z0-9-]", "-", raw)
    normalized = re.sub(r"-{2,}", "-", normalized).strip("-")
    if len(normalized) < 4:
        normalized = f"{stage}-{dataset}-run"
    normalized = normalized[:63].rstrip("-")
    if not normalized:
        normalized = "batch-run"
    return normalized


def _is_quota_error(exc: Exception) -> bool:
    message = str(exc)
    return "CPUS_ALL_REGIONS" in message or "exceeds CPU quota" in message


def _is_quota_message(message: str) -> bool:
    return "CPUS_ALL_REGIONS" in message or "exceeds CPU quota" in message


def _build_retry_batch_id(base_batch_id: str, attempt: int) -> str:
    if attempt <= 1:
        return base_batch_id
    suffix = f"-r{attempt}"
    trimmed = base_batch_id[: max(1, 63 - len(suffix))].rstrip("-")
    return f"{trimmed}{suffix}"


def _create_batch_with_retry(
    dataproc_hook,
    *,
    project_id: str,
    region: str,
    batch: dict[str, Any],
    batch_id: str,
    retry_count: int = 6,
    retry_wait_seconds: int = 20,
) -> None:
    # transform 직후에는 쿼터 반납이 지연될 수 있어 DQ 제출을 재시도한다.
    last_error: Exception | None = None
    for attempt in range(1, retry_count + 1):
        try:
            dataproc_hook.create_batch(
                project_id=project_id,
                region=region,
                batch=batch,
                batch_id=batch_id,
            )
            return
        except Exception as exc:  # pragma: no cover - 외부 API 런타임 의존
            last_error = exc
            if not _is_quota_error(exc) or attempt == retry_count:
                raise
            logger.warning(
                "DQ batch create retry due to quota: attempt=%d/%d wait=%ds",
                attempt,
                retry_count,
                retry_wait_seconds,
            )
            time.sleep(retry_wait_seconds)
    if last_error is not None:
        raise last_error


# Dataproc DQ 잡에서 사용할 batch payload를 생성한다.
def build_dataproc_dq_batch(
    config: PipelineConfig,
    dataproc: DataprocConfig,
    required_columns: list[str],
    unique_key: str | None,
    allowed_values: dict[str, set[Any]] | None,
) -> tuple[str, dict[str, Any], str]:
    batch_id = _build_batch_id("dq", config.dataset, config.run_id_safe)
    # DQ 결과 파일은 monitoring/ge 하위 고정 경로로 저장한다.
    dq_result_object = build_dq_result_object_name(
        monitoring_prefix=dataproc.monitoring_prefix,
        dataset=config.dataset,
        run_id_safe=config.run_id_safe,
    )
    args = [
        "--bucket",
        config.bucket_name,
        "--dataset",
        config.dataset,
        "--temp-prefix",
        config.temp_prefix,
        "--run-id-safe",
        config.run_id_safe,
        "--required-columns",
        ",".join(required_columns),
        "--dq-result-object",
        dq_result_object,
    ]
    if unique_key:
        args.extend(["--unique-key", unique_key])
    if allowed_values:
        # set 타입은 JSON 직렬화가 불가하므로 정렬된 list로 변환한다.
        allowed_values_json = json.dumps({k: sorted(list(v)) for k, v in allowed_values.items()}, ensure_ascii=False)
        args.extend(["--allowed-values-json", allowed_values_json])

    batch: dict[str, Any] = {
        "pyspark_batch": {
            "main_python_file_uri": dataproc.dq_main_python_file_uri,
            "args": args,
        },
        "runtime_config": {
            # DQ 단계는 transform보다 가볍게 실행되도록 더 작은 스펙 사용
            "properties": {
                "dataproc.tier": "standard",
                "spark.dynamicAllocation.enabled": "false",
                # Dataproc Serverless 제약: executor는 최소 2개 필요
                "spark.executor.instances": "2",
                # Dataproc Serverless 제약: cores는 4/8/16만 허용
                "spark.executor.cores": "4",
                # 코어당 최소 메모리 조건(>= 1024MB/core)을 만족하도록 3g 사용
                "spark.executor.memory": "3g",
                "spark.driver.cores": "4",
                "spark.driver.memory": "3g",
                # Dataproc Serverless 제약: 디스크는 최소 250GB
                "spark.dataproc.driver.disk.size": "250g",
                "spark.dataproc.executor.disk.size": "250g",
            }
        },
        "labels": {
            "pipeline": "gcs-to-parquet-to-gcs",
            "stage": "dq",
            "dataset": config.dataset,
        },
    }
    env_config: dict[str, Any] = {}
    execution_config: dict[str, Any] = {}
    if dataproc.subnet_uri:
        # 네트워크 정책이 있는 경우 서브넷 고정
        execution_config["subnetwork_uri"] = dataproc.subnet_uri
    if dataproc.service_account:
        # transform과 동일하게 DQ도 동일 SA로 실행
        execution_config["service_account"] = dataproc.service_account
    if dataproc.temp_bucket:
        # Dataproc 임시 스테이징 버킷
        execution_config["staging_bucket"] = dataproc.temp_bucket
    if execution_config:
        env_config["execution_config"] = execution_config
    if env_config:
        batch["environment_config"] = env_config
    return batch_id, batch, dq_result_object


def build_dataproc_dq_job(
    config: PipelineConfig,
    dataproc: DataprocConfig,
    required_columns: list[str],
    unique_key: str | None,
    allowed_values: dict[str, set[Any]] | None,
) -> tuple[str, dict[str, Any], str]:
    if not dataproc.cluster_name:
        raise ValueError("cluster_name is required for Dataproc cluster job mode")
    job_id = _build_batch_id("dq", config.dataset, config.run_id_safe)
    dq_result_object = build_dq_result_object_name(
        monitoring_prefix=dataproc.monitoring_prefix,
        dataset=config.dataset,
        run_id_safe=config.run_id_safe,
    )
    args = [
        "--bucket",
        config.bucket_name,
        "--dataset",
        config.dataset,
        "--temp-prefix",
        config.temp_prefix,
        "--run-id-safe",
        config.run_id_safe,
        "--required-columns",
        ",".join(required_columns),
        "--dq-result-object",
        dq_result_object,
    ]
    if unique_key:
        args.extend(["--unique-key", unique_key])
    if allowed_values:
        allowed_values_json = json.dumps({k: sorted(list(v)) for k, v in allowed_values.items()}, ensure_ascii=False)
        args.extend(["--allowed-values-json", allowed_values_json])

    job: dict[str, Any] = {
        "reference": {"job_id": job_id},
        "placement": {"cluster_name": dataproc.cluster_name},
        "pyspark_job": {
            "main_python_file_uri": dataproc.dq_main_python_file_uri,
            "args": args,
        },
        "labels": {
            "pipeline": "gcs-to-parquet-to-gcs",
            "stage": "dq",
            "dataset": config.dataset,
        },
    }
    return job_id, job, dq_result_object


# Dataproc DQ 배치를 제출하고, monitoring 경로의 결과 json을 읽어 DQResult로 변환한다.
def run_dq_with_dataproc(
    config: PipelineConfig,
    dataproc: DataprocConfig,
    gcp_conn_id: str,
    required_columns: list[str],
    unique_key: str | None,
    allowed_values: dict[str, set[Any]] | None,
    wait_check_interval: int = 10,
    wait_timeout: float | None = 1800,
) -> DQResult:
    from airflow.providers.google.cloud.hooks.dataproc import DataprocHook

    dataproc_hook = DataprocHook(gcp_conn_id=gcp_conn_id)
    if dataproc.cluster_name:
        job_id, job, dq_result_object = build_dataproc_dq_job(
            config=config,
            dataproc=dataproc,
            required_columns=required_columns,
            unique_key=unique_key,
            allowed_values=allowed_values,
        )
        dataproc_hook.submit_job(
            project_id=dataproc.project_id,
            region=dataproc.region,
            job=job,
        )
        dataproc_hook.wait_for_job(
            job_id=job_id,
            region=dataproc.region,
            project_id=dataproc.project_id,
            wait_time=wait_check_interval,
            timeout=int(wait_timeout) if wait_timeout is not None else None,
        )
        job_result = dataproc_hook.get_job(
            job_id=job_id,
            project_id=dataproc.project_id,
            region=dataproc.region,
        )
        state = getattr(getattr(job_result, "status", None), "state", None)
        state_name = type(job_result.status).State(state).name if state is not None else "UNKNOWN"
        if state_name != "DONE":
            details = getattr(getattr(job_result, "status", None), "details", "")
            raise RuntimeError(
                f"Dataproc DQ job failed: job_id={job_id}, state={state_name}, details={details}"
            )
    else:
        base_batch_id, batch, dq_result_object = build_dataproc_dq_batch(
            config=config,
            dataproc=dataproc,
            required_columns=required_columns,
            unique_key=unique_key,
            allowed_values=allowed_values,
        )
        # transform 직후 전역 CPU 쿼터 반납 지연으로 DQ가 실패하는 경우를 대비해
        # batch 자체를 새 ID로 재제출한다.
        last_error: Exception | None = None
        for attempt in range(1, 4):
            batch_id = _build_retry_batch_id(base_batch_id, attempt)
            _create_batch_with_retry(
                dataproc_hook,
                project_id=dataproc.project_id,
                region=dataproc.region,
                batch=batch,
                batch_id=batch_id,
            )
            batch_result = dataproc_hook.wait_for_batch(
                batch_id=batch_id,
                region=dataproc.region,
                project_id=dataproc.project_id,
                wait_check_interval=wait_check_interval,
                timeout=wait_timeout,
            )
            if getattr(batch_result, "state", None) == 5:
                break
            state_name = type(batch_result).State(batch_result.state).name
            message = getattr(batch_result, "state_message", "")
            error = RuntimeError(
                f"Dataproc DQ batch failed: batch_id={batch_id}, state={state_name}, message={message}"
            )
            last_error = error
            if attempt < 3 and _is_quota_message(message):
                wait_seconds = 30 * attempt
                logger.warning(
                    "DQ batch failed by quota, retry submit: attempt=%d/3 wait=%ds",
                    attempt,
                    wait_seconds,
                )
                time.sleep(wait_seconds)
                continue
            raise error
        else:
            if last_error is not None:
                raise last_error

    gcs_hook = GCSHook(gcp_conn_id=gcp_conn_id)
    max_attempts = max(3, int(wait_check_interval) * 3)
    # 결과 파일 생성 지연을 고려해 exists 체크를 재시도한다.
    for _ in range(max_attempts):
        if gcs_hook.exists(bucket_name=config.bucket_name, object_name=dq_result_object):
            break
        time.sleep(1)
    else:
        raise FileNotFoundError(
            f"DQ result file not found after waiting: gs://{config.bucket_name}/{dq_result_object}"
        )
    payload = gcs_hook.download(bucket_name=config.bucket_name, object_name=dq_result_object)
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")
    data = json.loads(payload)

    return DQResult(
        passed=bool(data.get("passed", False)),
        failed_rules=list(data.get("failed_rules", [])),
        metrics=dict(data.get("metrics", {})),
        engine=str(data.get("engine", "dataproc")),
    )
