from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


# Airflow run_id를 GCS 경로에 안전하게 쓰기 위해 `:`를 `_`로 치환한다.
def to_run_id_safe(run_id: str) -> str:
    return run_id.replace(":", "_")


@dataclass(frozen=True)
class PipelineConfig:
    # 파이프라인 실행에 필요한 핵심 경로/식별자 설정 묶음
    bucket_name: str
    dataset: str
    run_id: str
    raw_prefix: str = "raw"
    temp_prefix: str = "temp"
    processed_prefix: str = "processed"
    rejected_prefix: str = "rejected"

    @property
    def run_id_safe(self) -> str:
        # 문서 표준에 맞춘 run_id_safe를 매번 동일 규칙으로 제공한다.
        return to_run_id_safe(self.run_id)


@dataclass(frozen=True)
class DataprocConfig:
    # Dataproc 실행(서버리스/클러스터 공용)에 필요한 고정 설정
    project_id: str
    region: str
    transform_main_python_file_uri: str
    dq_main_python_file_uri: str
    monitoring_prefix: str = "monitoring/ge"
    cluster_name: str | None = None
    subnet_uri: str | None = None
    service_account: str | None = None
    temp_bucket: str | None = None


# temp 경로: temp/<dataset>/run_id=<run_id_safe>/<base>.parquet
def build_temp_object_name(temp_prefix: str, dataset: str, run_id_safe: str, base_name: str) -> str:
    prefix = temp_prefix.strip("/")
    return f"{prefix}/{dataset}/run_id={run_id_safe}/{base_name}.parquet"


# processed 경로: processed/<dataset>/year=YYYY/month=MM/<base>.parquet
def build_processed_object_name(processed_prefix: str, dataset: str, ts: datetime, base_name: str) -> str:
    prefix = processed_prefix.strip("/")
    return f"{prefix}/{dataset}/year={ts.year:04d}/month={ts.month:02d}/{base_name}.parquet"


# DQ 실패 데이터 저장 경로: rejected/.../failure_stage=<stage>/data/<base>.parquet
def build_rejected_data_object_name(
    rejected_prefix: str,
    dataset: str,
    run_id_safe: str,
    failure_stage: str,
    base_name: str,
) -> str:
    prefix = rejected_prefix.strip("/")
    return f"{prefix}/{dataset}/run_id={run_id_safe}/failure_stage={failure_stage}/data/{base_name}.parquet"


# 실패 사유 메타데이터 저장 경로: rejected/.../failure_stage=<stage>/meta/reason.json
def build_rejected_reason_object_name(
    rejected_prefix: str,
    dataset: str,
    run_id_safe: str,
    failure_stage: str,
) -> str:
    prefix = rejected_prefix.strip("/")
    return f"{prefix}/{dataset}/run_id={run_id_safe}/failure_stage={failure_stage}/meta/reason.json"


# Dataproc DQ 잡 결과 경로: monitoring/ge/<dataset>/run_id=<run_id_safe>/validation_result.json
def build_dq_result_object_name(monitoring_prefix: str, dataset: str, run_id_safe: str) -> str:
    prefix = monitoring_prefix.strip("/")
    return f"{prefix}/{dataset}/run_id={run_id_safe}/validation_result.json"
