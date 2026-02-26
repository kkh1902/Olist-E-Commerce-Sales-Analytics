from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from airflow.providers.google.cloud.hooks.gcs import GCSHook

from .config import build_rejected_data_object_name, build_rejected_reason_object_name
from src.utils.logging_utils import get_logger

logger = get_logger(__name__)

REQUIRED_REASON_FIELDS = {
    "version",
    "dataset",
    "failure_stage",
    "failure_type",
    "dag_id",
    "task_id",
    "run_id",
    "event_ts_utc",
    "message",
    "row_count_in",
    "row_count_out",
}


# reason.json의 이벤트 시각을 UTC ISO8601로 생성한다.
def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


# reason.json 필수 필드 누락 여부를 검증한다.
def _validate_reason_payload(reason_payload: dict[str, object]) -> None:
    missing = sorted([field for field in REQUIRED_REASON_FIELDS if field not in reason_payload])
    if missing:
        raise ValueError(f"reason.json required fields missing: {missing}")


# 실패 단계(transform/dq)에 맞춰 rejected 데이터와 reason.json을 기록한다.
def write_rejection(
    hook: GCSHook,
    bucket_name: str,
    dataset: str,
    rejected_prefix: str,
    run_id_safe: str,
    failure_stage: str,
    reason: dict[str, object],
    temp_objects: list[str] | None = None,
) -> dict[str, object]:
    rejected_data_objects: list[str] = []
    if temp_objects:
        # DQ 실패의 경우 temp 데이터를 rejected/data로 복사해 보존한다.
        for temp_obj in temp_objects:
            base_name = Path(temp_obj).stem
            rejected_data_obj = build_rejected_data_object_name(
                rejected_prefix=rejected_prefix,
                dataset=dataset,
                run_id_safe=run_id_safe,
                failure_stage=failure_stage,
                base_name=base_name,
            )
            hook.copy(
                source_bucket=bucket_name,
                source_object=temp_obj,
                destination_bucket=bucket_name,
                destination_object=rejected_data_obj,
            )
            rejected_data_objects.append(rejected_data_obj)

    # reason payload에 공통 이벤트 시각을 추가한다.
    reason_payload = {"event_ts_utc": _utc_now_iso(), **reason}
    _validate_reason_payload(reason_payload)
    reason_obj = build_rejected_reason_object_name(
        rejected_prefix=rejected_prefix,
        dataset=dataset,
        run_id_safe=run_id_safe,
        failure_stage=failure_stage,
    )

    # reason.json은 임시 파일 생성 후 GCS로 업로드한다.
    tmp_reason = Path("/tmp") / f"reason_{dataset}_{run_id_safe}_{failure_stage}.json"
    tmp_reason.write_text(json.dumps(reason_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        hook.upload(
            bucket_name=bucket_name,
            object_name=reason_obj,
            filename=str(tmp_reason),
            mime_type="application/json",
        )
    finally:
        # 임시 메타 파일은 항상 삭제한다.
        if tmp_reason.exists():
            tmp_reason.unlink()

    logger.error("Rejected data recorded: gs://%s/%s", bucket_name, reason_obj)
    return {"reason_object": reason_obj, "rejected_data_objects": rejected_data_objects}
