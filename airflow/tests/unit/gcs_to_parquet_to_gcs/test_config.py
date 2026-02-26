from __future__ import annotations

from datetime import datetime

from src.gcs_to_parquet_to_gcs.config import (
    DataprocConfig,
    build_processed_object_name,
    build_dq_result_object_name,
    build_rejected_data_object_name,
    build_rejected_reason_object_name,
    build_temp_object_name,
    to_run_id_safe,
)


def test_to_run_id_safe_replaces_colon() -> None:
    # 문서 규칙대로 run_id의 ":"가 "_"로 치환되는지 확인
    raw = "manual__2026-02-19T10:00:00+00:00"
    assert to_run_id_safe(raw) == "manual__2026-02-19T10_00_00+00_00"


def test_build_object_names() -> None:
    # temp/processed/rejected 경로 포맷이 표준과 일치하는지 검증
    ts = datetime(2026, 2, 25, 10, 0, 0)
    assert (
        build_temp_object_name("temp", "orders", "manual__2026-02-25T10_00_00+00_00", "part-000")
        == "temp/orders/run_id=manual__2026-02-25T10_00_00+00_00/part-000.parquet"
    )
    assert (
        build_processed_object_name("processed", "orders", ts, "part-000")
        == "processed/orders/year=2026/month=02/part-000.parquet"
    )
    assert (
        build_rejected_data_object_name("rejected", "orders", "run_1", "dq", "part-000")
        == "rejected/orders/run_id=run_1/failure_stage=dq/data/part-000.parquet"
    )
    assert (
        build_rejected_reason_object_name("rejected", "orders", "run_1", "dq")
        == "rejected/orders/run_id=run_1/failure_stage=dq/meta/reason.json"
    )
    assert (
        build_dq_result_object_name("monitoring/ge", "orders", "run_1")
        == "monitoring/ge/orders/run_id=run_1/validation_result.json"
    )


def test_dataproc_config_defaults() -> None:
    # Dataproc 설정의 선택 필드 기본값이 의도대로 비어있는지 확인
    cfg = DataprocConfig(
        project_id="my-project",
        region="us-central1",
        transform_main_python_file_uri="gs://jobs/transform.py",
        dq_main_python_file_uri="gs://jobs/dq.py",
    )
    assert cfg.monitoring_prefix == "monitoring/ge"
    assert cfg.subnet_uri is None
    assert cfg.service_account is None
    assert cfg.temp_bucket is None
