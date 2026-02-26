from __future__ import annotations

import io
import json

import pandas as pd
import pytest

from src.gcs_to_parquet_to_gcs.config import (
    PipelineConfig,
    build_rejected_data_object_name,
    build_rejected_reason_object_name,
)
from src.gcs_to_parquet_to_gcs.pipeline import run_pipeline
from src.gcs_to_parquet_to_gcs.transform import transform_raw_to_temp


class FakeGCSHook:
    # bucket/object를 메모리에 보관하는 GCSHook 테스트 더블
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def list(self, bucket_name: str, prefix: str) -> list[str]:
        return sorted([obj for (bucket, obj) in self.objects.keys() if bucket == bucket_name and obj.startswith(prefix)])

    def download(self, bucket_name: str, object_name: str) -> bytes:
        return self.objects[(bucket_name, object_name)]

    def upload(self, bucket_name: str, object_name: str, filename: str, mime_type: str) -> None:
        with open(filename, "rb") as f:
            self.objects[(bucket_name, object_name)] = f.read()

    def copy(
        self,
        source_bucket: str,
        source_object: str,
        destination_bucket: str,
        destination_object: str,
    ) -> None:
        self.objects[(destination_bucket, destination_object)] = self.objects[(source_bucket, source_object)]


def test_transform_raw_to_temp_roundtrip_with_fake_gcs() -> None:
    # raw CSV가 temp parquet으로 변환되고 row 수가 보존되는지 통합 검증
    hook = FakeGCSHook()
    bucket = "test-bucket"
    raw_obj = "raw/orders/orders_2026_02.csv"
    hook.objects[(bucket, raw_obj)] = b"order_id,order_status\nO1,delivered\nO2,shipped\n"

    result = transform_raw_to_temp(
        hook=hook,  # type: ignore[arg-type]
        bucket_name=bucket,
        dataset="orders",
        raw_prefix="raw",
        temp_prefix="temp",
        run_id_safe="manual__2026-02-25T10_00_00+00_00",
    )

    assert result.row_count_in == 2
    assert result.row_count_out == 2
    assert len(result.temp_objects) == 1

    temp_obj = result.temp_objects[0]
    parquet_bytes = hook.objects[(bucket, temp_obj)]
    df = pd.read_parquet(io.BytesIO(parquet_bytes))
    assert list(df.columns) == ["order_id", "order_status"]
    assert len(df) == 2


def test_pipeline_dq_fail_writes_rejected_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    # 파이프라인 DQ 실패 시 rejected/data + rejected/meta가 모두 기록되는지 검증
    hook = FakeGCSHook()
    bucket = "test-bucket"
    raw_obj = "raw/orders/orders.csv"
    hook.objects[(bucket, raw_obj)] = b"order_id,order_status\nO1,delivered\nO1,unknown\nO3,processing\n"

    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: hook)

    cfg = PipelineConfig(
        bucket_name=bucket,
        dataset="orders",
        run_id="manual__2026-02-25T10:00:00+00:00",
    )

    with pytest.raises(ValueError):
        run_pipeline(
            config=cfg,
            required_columns=["order_id", "order_status"],
            unique_key="order_id",
            allowed_values={"order_status": {"delivered", "shipped", "processing"}},
        )

    rejected_data_obj = build_rejected_data_object_name(
        rejected_prefix="rejected",
        dataset="orders",
        run_id_safe=cfg.run_id_safe,
        failure_stage="dq",
        base_name="orders",
    )
    rejected_reason_obj = build_rejected_reason_object_name(
        rejected_prefix="rejected",
        dataset="orders",
        run_id_safe=cfg.run_id_safe,
        failure_stage="dq",
    )

    assert (bucket, rejected_data_obj) in hook.objects
    assert (bucket, rejected_reason_obj) in hook.objects
    assert not any(obj.startswith("processed/orders/") for (bkt, obj) in hook.objects.keys() if bkt == bucket)

    reason_payload = json.loads(hook.objects[(bucket, rejected_reason_obj)].decode("utf-8"))
    assert reason_payload["failure_stage"] == "dq"
    assert reason_payload["dataset"] == "orders"
    assert reason_payload["run_id"] == cfg.run_id_safe
    assert "event_ts_utc" in reason_payload
