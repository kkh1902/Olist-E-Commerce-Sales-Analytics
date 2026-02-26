from __future__ import annotations

from pathlib import Path

import pytest

from src.local_csv_to_gcs import src_csv_to_gcs as mod


class DummyGCSHook:
    # 업로드 호출만 기록하는 GCS Hook 테스트 더블
    def __init__(self, gcp_conn_id: str) -> None:
        self.gcp_conn_id = gcp_conn_id
        self.upload_calls: list[dict[str, str]] = []

    def upload(
        self,
        bucket_name: str,
        object_name: str,
        filename: str,
        mime_type: str,
    ) -> None:
        self.upload_calls.append(
            {
                "bucket_name": bucket_name,
                "object_name": object_name,
                "filename": filename,
                "mime_type": mime_type,
            }
        )


def test_to_gcs_object_name_strips_slash() -> None:
    # prefix 앞뒤 슬래시 유무와 관계없이 동일한 object 경로가 만들어져야 함
    local_file = Path("/tmp/a.csv")
    assert mod._to_gcs_object_name("raw/", local_file) == "raw/a.csv"
    assert mod._to_gcs_object_name("/raw", local_file) == "raw/a.csv"


def test_resolve_local_dir_fallback_to_project_data() -> None:
    # 기본 경로가 없을 때 프로젝트 data 디렉터리로 fallback 되는지 확인
    resolved = mod._resolve_local_dir("/opt/airflow/data")
    assert resolved.endswith("/data")
    assert Path(resolved).exists()


def test_upload_local_csv_to_gcs_uploads_csv_files_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # CSV만 업로드 대상이며 텍스트 파일은 제외되어야 함
    csv_file = tmp_path / "sample.csv"
    txt_file = tmp_path / "ignore.txt"
    csv_file.write_text("id,name\n1,a\n", encoding="utf-8")
    txt_file.write_text("hello", encoding="utf-8")

    dummy_hook = DummyGCSHook(gcp_conn_id="dummy")
    monkeypatch.setattr(mod, "GCSHook", lambda gcp_conn_id: dummy_hook)

    uploaded = mod.upload_local_csv_to_gcs(
        bucket_name="test-bucket",
        gcp_conn_id="dummy",
        local_dir=str(tmp_path),
        gcs_prefix="raw",
    )

    assert len(uploaded) == 1
    assert uploaded[0]["gcs_uri"] == "gs://test-bucket/raw/sample.csv"
    assert uploaded[0]["local_file"] == str(csv_file)
    assert uploaded[0]["size_bytes"] == csv_file.stat().st_size

    assert len(dummy_hook.upload_calls) == 1
    assert dummy_hook.upload_calls[0]["object_name"] == "raw/sample.csv"


def test_upload_local_csv_to_gcs_raises_for_empty_csv(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # 빈 CSV는 데이터 품질 보호를 위해 예외 처리되어야 함
    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("", encoding="utf-8")

    dummy_hook = DummyGCSHook(gcp_conn_id="dummy")
    monkeypatch.setattr(mod, "GCSHook", lambda gcp_conn_id: dummy_hook)

    with pytest.raises(ValueError, match="CSV file is empty"):
        mod.upload_local_csv_to_gcs(
            bucket_name="test-bucket",
            gcp_conn_id="dummy",
            local_dir=str(tmp_path),
        )
