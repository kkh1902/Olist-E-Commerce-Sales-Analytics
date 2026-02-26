from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Iterable

from airflow.providers.google.cloud.hooks.gcs import GCSHook
from dotenv import load_dotenv


def _load_env_file() -> None:
    """프로젝트 루트의 .env.dev 파일을 로드합니다."""
    project_root = Path(__file__).resolve().parents[3]
    target_file = project_root / ".env.dev"
    load_dotenv(dotenv_path=target_file, override=False)


def _parse_gcs_uri(gcs_uri: str) -> tuple[str, str]:
    """gs://bucket/object 형식 URI를 (bucket, object_name)으로 분해합니다."""
    if not gcs_uri.startswith("gs://"):
        raise ValueError(f"Invalid GCS URI: {gcs_uri}")

    payload = gcs_uri[len("gs://") :]
    if "/" not in payload:
        raise ValueError(f"Invalid GCS URI (missing object path): {gcs_uri}")
    bucket_name, object_name = payload.split("/", 1)
    if not bucket_name or not object_name:
        raise ValueError(f"Invalid GCS URI: {gcs_uri}")
    return bucket_name, object_name


def _extract_target(item: str | dict[str, object], default_bucket: str | None) -> tuple[str, str]:
    """입력 항목에서 삭제 대상 (bucket, object_name)을 추출합니다."""
    if isinstance(item, str):
        if item.startswith("gs://"):
            return _parse_gcs_uri(item)
        if default_bucket is None:
            raise ValueError("bucket_name is required when item is object_name string")
        return default_bucket, item.lstrip("/")

    gcs_uri = item.get("gcs_uri")
    if isinstance(gcs_uri, str) and gcs_uri.startswith("gs://"):
        return _parse_gcs_uri(gcs_uri)

    object_name = item.get("object_name")
    if isinstance(object_name, str) and object_name.strip():
        if default_bucket is None:
            raise ValueError("bucket_name is required when item has object_name only")
        return default_bucket, object_name.strip().lstrip("/")

    raise ValueError(f"Invalid cleanup item (missing gcs_uri/object_name): {item}")


def cleanup_uploaded_gcs_files(
    uploaded_files: Iterable[str | dict[str, object]],
    gcp_conn_id: str = "gcp_connections",
    bucket_name: str | None = None,
    missing_ok: bool = True,
) -> list[dict[str, str]]:
    """
    업로드가 끝난 GCS 파일을 삭제합니다.

    Args:
        uploaded_files: 삭제 대상 목록
            - "gs://bucket/path/file.csv"
            - "raw/file.csv" (bucket_name 필요)
            - {"gcs_uri": "gs://..."} 또는 {"object_name": "raw/file.csv"}
        gcp_conn_id: Airflow GCP Connection ID
        bucket_name: 기본 버킷명 (object_name만 전달할 때 필요)
        missing_ok: 파일이 없으면 예외 대신 skip 처리 여부

    Returns:
        파일별 처리 결과 목록
    """
    hook = GCSHook(gcp_conn_id=gcp_conn_id)
    results: list[dict[str, str]] = []

    for item in uploaded_files:
        target_bucket, object_name = _extract_target(item=item, default_bucket=bucket_name)

        exists = hook.exists(bucket_name=target_bucket, object_name=object_name)
        if not exists:
            if missing_ok:
                results.append(
                    {
                        "gcs_uri": f"gs://{target_bucket}/{object_name}",
                        "status": "skipped_missing",
                    }
                )
                continue
            raise FileNotFoundError(f"GCS object not found: gs://{target_bucket}/{object_name}")

        hook.delete(bucket_name=target_bucket, object_name=object_name)
        results.append({"gcs_uri": f"gs://{target_bucket}/{object_name}", "status": "deleted"})

    return results


def cleanup_gcs_prefix(
    bucket_name: str,
    prefix: str = "raw",
    gcp_conn_id: str = "gcp_connections",
    missing_ok: bool = True,
) -> list[dict[str, str]]:
    """
    GCS prefix(예: raw/) 하위 객체를 일괄 삭제합니다.
    """
    hook = GCSHook(gcp_conn_id=gcp_conn_id)
    normalized_prefix = prefix.strip("/")
    if normalized_prefix:
        normalized_prefix = f"{normalized_prefix}/"

    object_names = hook.list(bucket_name=bucket_name, prefix=normalized_prefix) or []
    if not object_names and not missing_ok:
        raise FileNotFoundError(f"No objects found under gs://{bucket_name}/{normalized_prefix}")

    targets = [{"object_name": name} for name in object_names]
    return cleanup_uploaded_gcs_files(
        uploaded_files=targets,
        gcp_conn_id=gcp_conn_id,
        bucket_name=bucket_name,
        missing_ok=missing_ok,
    )


def main() -> None:
    """CLI 진입점: GCS 파일 cleanup을 실행합니다."""
    _load_env_file()

    parser = argparse.ArgumentParser(description="Cleanup uploaded GCS files")
    parser.add_argument(
        "--mode",
        default="prefix",
        choices=["prefix", "items"],
        help="prefix: 버킷 prefix 일괄 삭제, items: 지정한 항목만 삭제",
    )
    parser.add_argument("--bucket-name", default=os.getenv("GCS_BUCKET"), help="대상 버킷명")
    parser.add_argument("--gcp-conn-id", default=os.getenv("GCP_CONN_ID", "gcp_connections"))
    parser.add_argument("--prefix", default=os.getenv("GCS_RAW_PREFIX", "raw"))
    parser.add_argument(
        "--items",
        nargs="*",
        default=None,
        help="삭제 대상 목록(예: gs://bucket/raw/a.csv raw/b.csv)",
    )
    parser.add_argument(
        "--strict-missing",
        action="store_true",
        help="객체가 없을 때 skip하지 않고 예외 발생",
    )
    args = parser.parse_args()

    if args.mode == "prefix":
        if not args.bucket_name:
            raise ValueError("--bucket-name is required for prefix mode")
        result = cleanup_gcs_prefix(
            bucket_name=args.bucket_name,
            prefix=args.prefix,
            gcp_conn_id=args.gcp_conn_id,
            missing_ok=not args.strict_missing,
        )
    else:
        if not args.items:
            raise ValueError("--items is required for items mode")
        result = cleanup_uploaded_gcs_files(
            uploaded_files=args.items,
            gcp_conn_id=args.gcp_conn_id,
            bucket_name=args.bucket_name,
            missing_ok=not args.strict_missing,
        )

    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

