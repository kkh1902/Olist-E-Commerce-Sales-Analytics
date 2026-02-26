from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable

from airflow.providers.google.cloud.hooks.gcs import GCSHook
from dotenv import load_dotenv
from src.utils.logging_utils import configure_basic_logging, get_logger

logger = get_logger(__name__)


# 프로젝트 루트의 .env.dev 파일을 python-dotenv로 로드합니다.
# 이미 설정된 환경변수는 override=False로 유지합니다.
def _load_env_file() -> None:
    project_root = Path(__file__).resolve().parents[3]
    target_file = project_root / ".env.dev"
    load_dotenv(dotenv_path=target_file, override=False)


# GCS object 경로를 `prefix/파일명` 형태로 생성합니다.
def _to_gcs_object_name(gcs_prefix: str, local_file: Path) -> str:
    prefix = gcs_prefix.strip("/")
    return f"{prefix}/{local_file.name}"


# 컨테이너 기본 경로가 로컬에서 없을 때 프로젝트 data 경로로 대체합니다.
def _resolve_local_dir(local_dir: str) -> str:
    candidate = Path(local_dir)
    if candidate.exists() and candidate.is_dir():
        return str(candidate)

    # 로컬 실행 fallback: /opt/airflow/data -> <project_root>/data
    if local_dir == "/opt/airflow/data":
        project_root = Path(__file__).resolve().parents[3]
        local_fallback = project_root / "data"
        if local_fallback.exists() and local_fallback.is_dir():
            return str(local_fallback)

    return local_dir


# 로컬 CSV를 검증한 뒤 GCS로 업로드하고 결과 메타데이터를 반환합니다.
def upload_local_csv_to_gcs(
    bucket_name: str,
    gcp_conn_id: str = "gcp_connections",
    local_dir: str = "/opt/airflow/data",
    gcs_prefix: str = "raw",
    csv_filenames: Iterable[str] | None = None,
    validate_non_empty: bool = True,
) -> list[dict[str, str | int]]:
    """
    로컬 CSV 파일을 GCS raw 영역으로 업로드합니다.

    Args:
        bucket_name: 대상 GCS 버킷명
        gcp_conn_id: Airflow GCP Connection ID
        local_dir: CSV 파일이 있는 로컬 디렉터리
        gcs_prefix: GCS prefix (예: raw)
        csv_filenames: 업로드할 파일명 목록. None이면 local_dir의 모든 *.csv 업로드
        validate_non_empty: True면 파일 크기가 0일 때 예외 발생

    Returns:
        업로드된 파일 메타데이터 목록
    """
    base_dir = Path(local_dir)
    if not base_dir.exists() or not base_dir.is_dir():
        raise FileNotFoundError(f"Local data directory not found: {base_dir}")

    if csv_filenames:
        local_files = [base_dir / name for name in csv_filenames]
        missing = [str(p) for p in local_files if not p.exists()]
        if missing:
            raise FileNotFoundError(f"CSV file(s) not found: {missing}")
    else:
        local_files = sorted(base_dir.glob("*.csv"))

    if not local_files:
        raise ValueError(f"No CSV files found in: {base_dir}")

    hook = GCSHook(gcp_conn_id=gcp_conn_id)
    uploaded: list[dict[str, str | int]] = []

    for local_file in local_files:
        if local_file.suffix.lower() != ".csv":
            continue

        file_size = local_file.stat().st_size
        if validate_non_empty and file_size == 0:
            raise ValueError(f"CSV file is empty: {local_file}")

        object_name = _to_gcs_object_name(gcs_prefix=gcs_prefix, local_file=local_file)

        hook.upload(
            bucket_name=bucket_name,
            object_name=object_name,
            filename=str(local_file),
            mime_type="text/csv",
        )

        uploaded.append(
            {
                "local_file": str(local_file),
                "gcs_uri": f"gs://{bucket_name}/{object_name}",
                "size_bytes": file_size,
            }
        )

    if not uploaded:
        raise ValueError("No CSV files were uploaded. Check file extension and input list.")

    return uploaded


# 환경변수를 읽어 기본 업로드 함수를 실행하는 CLI/수동 실행 진입점입니다.
def main() -> list[dict[str, str | int]]:
    """Airflow 컨테이너 내부에서 수동 실행할 때 사용하는 진입점입니다."""
    _load_env_file()
    bucket_name = os.environ["GCS_BUCKET"]
    gcp_conn_id = os.getenv("GCP_CONN_ID", "gcp_connections")
    local_dir = _resolve_local_dir(os.getenv("LOCAL_DATA_DIR", "/opt/airflow/data"))
    gcs_prefix = os.getenv("GCS_RAW_PREFIX", "raw")

    return upload_local_csv_to_gcs(
        bucket_name=bucket_name,
        gcp_conn_id=gcp_conn_id,
        local_dir=local_dir,
        gcs_prefix=gcs_prefix,
    )


if __name__ == "__main__":
    configure_basic_logging()
    result = main()
    logger.info("Uploaded %d file(s)", len(result))
    for item in result:
        logger.info("%s", item["gcs_uri"])
