from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest
from airflow.providers.google.cloud.hooks.gcs import GCSHook

from src.local_csv_to_gcs.cleanup_uploaded_gcs_files import cleanup_uploaded_gcs_files
from src.local_csv_to_gcs.src_csv_to_gcs import upload_local_csv_to_gcs


pytestmark = pytest.mark.skipif(
    # 실 GCS 연동 테스트는 환경변수로 명시적으로 활성화했을 때만 수행
    os.getenv("RUN_GCS_INTEGRATION_TESTS") != "1",
    reason="Set RUN_GCS_INTEGRATION_TESTS=1 to run real GCS integration tests.",
)


def test_upload_then_cleanup_gcs_file_roundtrip(tmp_path: Path) -> None:
    # 업로드 -> 존재 확인 -> 정리 삭제까지 실제 GCS 왕복 시나리오 검증
    bucket_name = os.environ["GCS_BUCKET"]
    gcp_conn_id = os.environ.get("GCP_CONN_ID", "gcp_connections")

    csv_file = tmp_path / "integration_test.csv"
    csv_file.write_text("id,name\n1,alice\n", encoding="utf-8")

    unique_prefix = f"itest/local_csv_to_gcs/{uuid.uuid4().hex}"
    uploaded = upload_local_csv_to_gcs(
        bucket_name=bucket_name,
        gcp_conn_id=gcp_conn_id,
        local_dir=str(tmp_path),
        gcs_prefix=unique_prefix,
        csv_filenames=[csv_file.name],
    )
    # 단일 CSV만 지정했으므로 업로드 결과는 1건이어야 함
    assert len(uploaded) == 1

    uploaded_uri = uploaded[0]["gcs_uri"]
    object_name = uploaded_uri.replace(f"gs://{bucket_name}/", "", 1)

    hook = GCSHook(gcp_conn_id=gcp_conn_id)
    # 업로드 직후 객체가 실제로 존재하는지 확인
    assert hook.exists(bucket_name=bucket_name, object_name=object_name)

    cleanup_result = cleanup_uploaded_gcs_files(
        uploaded_files=uploaded,
        gcp_conn_id=gcp_conn_id,
        missing_ok=False,
    )
    # 정리 작업 후에는 삭제 상태이며 객체가 더 이상 없어야 함
    assert cleanup_result[0]["status"] == "deleted"
    assert not hook.exists(bucket_name=bucket_name, object_name=object_name)
