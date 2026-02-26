from __future__ import annotations

from datetime import datetime

import pytest

from src.gcs_to_parquet_to_gcs.config import PipelineConfig
from src.gcs_to_parquet_to_gcs.dq_ge import DQResult
from src.gcs_to_parquet_to_gcs.pipeline import run_pipeline
from src.gcs_to_parquet_to_gcs.transform import TransformResult


class DummyHook:
    # 외부 GCS 호출을 막기 위한 테스트 더블
    def __init__(self, listed_objects: list[str] | None = None) -> None:
        self.listed_objects = listed_objects or []
        self.deleted_objects: list[str] = []

    def list(self, bucket_name: str, prefix: str) -> list[str]:
        return list(self.listed_objects)

    def delete(self, bucket_name: str, object_name: str) -> None:
        self.deleted_objects.append(object_name)


def test_run_pipeline_success(monkeypatch: pytest.MonkeyPatch) -> None:
    # transform/dq/promote가 모두 성공하는 정상 경로
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: DummyHook())
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.transform_raw_to_temp",
        lambda **kwargs: TransformResult(
            temp_objects=["temp/orders/run_id=run_1/part-000.parquet"],
            row_count_in=10,
            row_count_out=10,
        ),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.validate_temp_objects_with_ge_fallback",
        lambda **kwargs: DQResult(passed=True, failed_rules=[], metrics={"row_count": 10}, engine="fallback"),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.promote_temp_to_processed",
        lambda **kwargs: ["processed/orders/year=2026/month=02/part-000.parquet"],
    )

    cfg = PipelineConfig(bucket_name="bkt", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    result = run_pipeline(config=cfg, partition_ts=datetime(2026, 2, 25))
    assert result.status == "success"
    assert result.processed_objects == ["processed/orders/year=2026/month=02/part-000.parquet"]
    assert result.rejected_reason_object is None


def test_run_pipeline_dq_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    # DQ 실패 시 rejected 경로 기록 후 ValueError가 발생해야 한다.
    calls: dict[str, object] = {}
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: DummyHook())
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.transform_raw_to_temp",
        lambda **kwargs: TransformResult(
            temp_objects=["temp/orders/run_id=run_1/part-000.parquet"],
            row_count_in=10,
            row_count_out=10,
        ),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.validate_temp_objects_with_ge_fallback",
        lambda **kwargs: DQResult(
            passed=False,
            failed_rules=["not_null_failed:order_id"],
            metrics={"row_count": 10},
            engine="fallback",
        ),
    )

    def _reject(**kwargs):
        calls["failure_stage"] = kwargs["failure_stage"]
        return {"reason_object": "rejected/orders/run_id=run_1/failure_stage=dq/meta/reason.json"}

    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.write_rejection", _reject)

    cfg = PipelineConfig(bucket_name="bkt", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    with pytest.raises(ValueError):
        run_pipeline(config=cfg)
    assert calls["failure_stage"] == "dq"


def test_run_pipeline_transform_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    # transform 단계 실패 시 rejected(meta) 기록 후 RuntimeError가 발생해야 한다.
    calls: dict[str, object] = {}
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: DummyHook())

    def _raise_transform(**kwargs):
        raise FileNotFoundError("no raw files")

    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.transform_raw_to_temp", _raise_transform)

    def _reject(**kwargs):
        calls["failure_stage"] = kwargs["failure_stage"]
        return {"reason_object": "rejected/orders/run_id=run_1/failure_stage=transform/meta/reason.json"}

    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.write_rejection", _reject)

    cfg = PipelineConfig(bucket_name="bkt", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    with pytest.raises(RuntimeError):
        run_pipeline(config=cfg)
    assert calls["failure_stage"] == "transform"


def test_run_pipeline_idempotency_fail_when_existing_temp(monkeypatch: pytest.MonkeyPatch) -> None:
    # 기본 정책(fail)에서는 기존 run_id temp 데이터가 있으면 즉시 실패해야 한다.
    hook = DummyHook(listed_objects=["temp/orders/run_id=manual__2026-02-25T10_00_00+00_00/part-000.parquet"])
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: hook)

    cfg = PipelineConfig(bucket_name="bkt", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    with pytest.raises(FileExistsError):
        run_pipeline(config=cfg)


def test_run_pipeline_idempotency_overwrite_deletes_existing_temp(monkeypatch: pytest.MonkeyPatch) -> None:
    # overwrite 정책에서는 기존 temp 데이터를 삭제한 뒤 실행을 진행해야 한다.
    existing_obj = "temp/orders/run_id=manual__2026-02-25T10_00_00+00_00/part-000.parquet"
    hook = DummyHook(listed_objects=[existing_obj])
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: hook)
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.transform_raw_to_temp",
        lambda **kwargs: TransformResult(
            temp_objects=["temp/orders/run_id=manual__2026-02-25T10_00_00+00_00/part-001.parquet"],
            row_count_in=1,
            row_count_out=1,
        ),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.validate_temp_objects_with_ge_fallback",
        lambda **kwargs: DQResult(passed=True, failed_rules=[], metrics={"row_count": 1}, engine="fallback"),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.promote_temp_to_processed",
        lambda **kwargs: ["processed/orders/year=2026/month=02/part-001.parquet"],
    )

    cfg = PipelineConfig(bucket_name="bkt", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    result = run_pipeline(config=cfg, idempotency_mode="overwrite")
    assert existing_obj in hook.deleted_objects
    assert result.status == "success"


def test_run_pipeline_idempotency_skip_returns_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    # skip 정책에서는 기존 temp 객체 목록을 반환하고 파이프라인을 건너뛴다.
    existing_obj = "temp/orders/run_id=manual__2026-02-25T10_00_00+00_00/part-000.parquet"
    hook = DummyHook(listed_objects=[existing_obj])
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: hook)

    cfg = PipelineConfig(bucket_name="bkt", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    result = run_pipeline(config=cfg, idempotency_mode="skip")
    assert result.status == "skipped"
    assert result.temp_objects == [existing_obj]
