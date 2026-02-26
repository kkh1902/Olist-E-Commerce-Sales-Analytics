from __future__ import annotations

import importlib

import pytest

mod = importlib.import_module("src.local_csv_to_gcs.cleanup_uploaded_gcs_files")


class DummyGCSHook:
    # 실제 GCS 대신 메모리 상태로 동작하는 테스트 더블
    def __init__(self, gcp_conn_id: str) -> None:
        self.gcp_conn_id = gcp_conn_id
        self.objects: set[tuple[str, str]] = set()
        self.deleted: list[tuple[str, str]] = []

    def exists(self, bucket_name: str, object_name: str) -> bool:
        return (bucket_name, object_name) in self.objects

    def delete(self, bucket_name: str, object_name: str) -> None:
        self.deleted.append((bucket_name, object_name))
        self.objects.discard((bucket_name, object_name))

    def list(self, bucket_name: str, prefix: str) -> list[str]:
        names = [obj for bkt, obj in self.objects if bkt == bucket_name and obj.startswith(prefix)]
        return sorted(names)


def test_parse_gcs_uri() -> None:
    # GCS URI 파싱이 bucket/object로 정확히 분리되는지 검증
    bucket, obj = mod._parse_gcs_uri("gs://my-bucket/raw/a.csv")
    assert bucket == "my-bucket"
    assert obj == "raw/a.csv"


def test_extract_target_from_dict_and_string() -> None:
    # 문자열/딕셔너리 입력 형태를 모두 지원하는지 확인
    assert mod._extract_target("raw/a.csv", "my-bucket") == ("my-bucket", "raw/a.csv")
    assert mod._extract_target({"gcs_uri": "gs://x/raw/b.csv"}, None) == ("x", "raw/b.csv")
    assert mod._extract_target({"object_name": "raw/c.csv"}, "y") == ("y", "raw/c.csv")


def test_cleanup_uploaded_gcs_files_deletes_existing(monkeypatch: pytest.MonkeyPatch) -> None:
    # 업로드된 객체가 존재하면 삭제 상태로 반환되어야 함
    hook = DummyGCSHook(gcp_conn_id="dummy")
    hook.objects.add(("my-bucket", "raw/a.csv"))
    monkeypatch.setattr(mod, "GCSHook", lambda gcp_conn_id: hook)

    result = mod.cleanup_uploaded_gcs_files(
        uploaded_files=["gs://my-bucket/raw/a.csv"],
        gcp_conn_id="dummy",
    )

    assert result == [{"gcs_uri": "gs://my-bucket/raw/a.csv", "status": "deleted"}]
    assert ("my-bucket", "raw/a.csv") in hook.deleted


def test_cleanup_uploaded_gcs_files_skips_missing_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    # 기본값(missing_ok=True)에서는 없는 파일을 예외 없이 건너뛰어야 함
    hook = DummyGCSHook(gcp_conn_id="dummy")
    monkeypatch.setattr(mod, "GCSHook", lambda gcp_conn_id: hook)

    result = mod.cleanup_uploaded_gcs_files(
        uploaded_files=["gs://my-bucket/raw/missing.csv"],
        gcp_conn_id="dummy",
    )

    assert result == [{"gcs_uri": "gs://my-bucket/raw/missing.csv", "status": "skipped_missing"}]


def test_cleanup_gcs_prefix_deletes_all_under_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    # 지정 prefix 하위 객체만 삭제하고 다른 경로 객체는 유지되는지 확인
    hook = DummyGCSHook(gcp_conn_id="dummy")
    hook.objects.update(
        {
            ("my-bucket", "raw/a.csv"),
            ("my-bucket", "raw/sub/b.csv"),
            ("my-bucket", "processed/c.parquet"),
        }
    )
    monkeypatch.setattr(mod, "GCSHook", lambda gcp_conn_id: hook)

    result = mod.cleanup_gcs_prefix(
        bucket_name="my-bucket",
        prefix="raw",
        gcp_conn_id="dummy",
    )

    assert len(result) == 2
    assert all(item["status"] == "deleted" for item in result)
    assert ("my-bucket", "processed/c.parquet") in hook.objects


def test_cleanup_gcs_prefix_raises_when_empty_and_strict(monkeypatch: pytest.MonkeyPatch) -> None:
    # strict 모드(missing_ok=False)에서는 대상이 없을 때 예외가 발생해야 함
    hook = DummyGCSHook(gcp_conn_id="dummy")
    monkeypatch.setattr(mod, "GCSHook", lambda gcp_conn_id: hook)

    with pytest.raises(FileNotFoundError, match="No objects found under"):
        mod.cleanup_gcs_prefix(
            bucket_name="my-bucket",
            prefix="raw",
            gcp_conn_id="dummy",
            missing_ok=False,
        )
