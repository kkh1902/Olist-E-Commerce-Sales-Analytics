from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.gcs_to_parquet_to_gcs.reject import write_rejection


class DummyHook:
    # 업로드/복사 호출을 메모리에 기록하는 테스트 더블
    def __init__(self) -> None:
        self.upload_calls: list[dict[str, str]] = []
        self.copy_calls: list[dict[str, str]] = []
        self.objects: dict[tuple[str, str], bytes] = {}

    def upload(self, bucket_name: str, object_name: str, filename: str, mime_type: str) -> None:
        self.upload_calls.append(
            {"bucket_name": bucket_name, "object_name": object_name, "filename": filename, "mime_type": mime_type}
        )
        self.objects[(bucket_name, object_name)] = Path(filename).read_bytes()

    def copy(
        self,
        source_bucket: str,
        source_object: str,
        destination_bucket: str,
        destination_object: str,
    ) -> None:
        self.copy_calls.append(
            {
                "source_bucket": source_bucket,
                "source_object": source_object,
                "destination_bucket": destination_bucket,
                "destination_object": destination_object,
            }
        )


def test_write_rejection_raises_when_required_field_missing() -> None:
    # reason 필수 필드가 누락되면 업로드 전에 예외가 발생해야 한다.
    hook = DummyHook()
    reason = {
        "version": "1.0",
        "dataset": "orders",
        "failure_stage": "dq",
        "failure_type": "expectation_failed",
        "dag_id": "gcs_to_parquet_to_gcs",
        "task_id": "dq_ge_check",
        # run_id 누락
        "message": "failed",
        "row_count_in": 10,
        "row_count_out": 10,
    }
    with pytest.raises(ValueError, match="required fields missing"):
        write_rejection(
            hook=hook,  # type: ignore[arg-type]
            bucket_name="bkt",
            dataset="orders",
            rejected_prefix="rejected",
            run_id_safe="run_1",
            failure_stage="dq",
            reason=reason,
            temp_objects=None,
        )
    assert hook.upload_calls == []


def test_write_rejection_writes_reason_when_required_fields_exist() -> None:
    # 필수 필드가 모두 있으면 reason.json이 저장되어야 한다.
    hook = DummyHook()
    reason = {
        "version": "1.0",
        "dataset": "orders",
        "failure_stage": "transform",
        "failure_type": "FileNotFoundError",
        "dag_id": "gcs_to_parquet_to_gcs",
        "task_id": "transform_to_temp",
        "run_id": "run_1",
        "message": "no files",
        "row_count_in": 0,
        "row_count_out": 0,
    }
    result = write_rejection(
        hook=hook,  # type: ignore[arg-type]
        bucket_name="bkt",
        dataset="orders",
        rejected_prefix="rejected",
        run_id_safe="run_1",
        failure_stage="transform",
        reason=reason,
        temp_objects=None,
    )
    assert result["reason_object"] == "rejected/orders/run_id=run_1/failure_stage=transform/meta/reason.json"
    payload = json.loads(hook.objects[("bkt", result["reason_object"])].decode("utf-8"))
    assert payload["run_id"] == "run_1"
    assert "event_ts_utc" in payload

