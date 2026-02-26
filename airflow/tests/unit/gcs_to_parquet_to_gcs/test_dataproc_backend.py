from __future__ import annotations

from src.gcs_to_parquet_to_gcs.config import DataprocConfig, PipelineConfig
from src.gcs_to_parquet_to_gcs.dq_ge import DQResult, build_dataproc_dq_batch
from src.gcs_to_parquet_to_gcs.pipeline import run_pipeline
from src.gcs_to_parquet_to_gcs.transform import TransformResult, build_dataproc_transform_batch


class DummyHook:
    def list(self, bucket_name: str, prefix: str) -> list[str]:
        return []

    def delete(self, bucket_name: str, object_name: str) -> None:
        return None


def test_build_dataproc_transform_batch_contains_required_args() -> None:
    # Dataproc transform 배치 스펙에 주요 인자가 포함되는지 검증
    cfg = PipelineConfig(bucket_name="my-bucket", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    dp = DataprocConfig(
        project_id="my-project",
        region="us-central1",
        transform_main_python_file_uri="gs://jobs/transform.py",
        dq_main_python_file_uri="gs://jobs/dq.py",
    )
    batch_id, batch = build_dataproc_transform_batch(config=cfg, dataproc=dp)
    assert batch_id.startswith("transform-orders-")
    args = batch["pyspark_batch"]["args"]
    assert "--bucket" in args
    assert "my-bucket" in args
    assert "--run-id-safe" in args
    assert cfg.run_id_safe in args


def test_build_dataproc_dq_batch_contains_result_path() -> None:
    # Dataproc DQ 배치가 monitoring 결과 경로를 인자로 받는지 검증
    cfg = PipelineConfig(bucket_name="my-bucket", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    dp = DataprocConfig(
        project_id="my-project",
        region="us-central1",
        transform_main_python_file_uri="gs://jobs/transform.py",
        dq_main_python_file_uri="gs://jobs/dq.py",
    )
    batch_id, batch, dq_result_obj = build_dataproc_dq_batch(
        config=cfg,
        dataproc=dp,
        required_columns=["order_id", "order_status"],
        unique_key="order_id",
        allowed_values={"order_status": {"delivered", "shipped"}},
    )
    assert batch_id.startswith("dq-orders-")
    assert dq_result_obj.endswith("/validation_result.json")
    assert "--dq-result-object" in batch["pyspark_batch"]["args"]
    assert dq_result_obj in batch["pyspark_batch"]["args"]


def test_run_pipeline_dataproc_backend(monkeypatch) -> None:
    # dataproc backend에서 transform/dq가 호출되고 최종 승격이 수행되는지 검증
    monkeypatch.setattr("src.gcs_to_parquet_to_gcs.pipeline.GCSHook", lambda gcp_conn_id: DummyHook())
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.run_transform_with_dataproc",
        lambda **kwargs: TransformResult(
            temp_objects=["temp/orders/run_id=manual__2026-02-25T10_00_00+00_00/orders.parquet"],
            row_count_in=0,
            row_count_out=0,
        ),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.run_dq_with_dataproc",
        lambda **kwargs: DQResult(passed=True, failed_rules=[], metrics={"row_count": 100}, engine="dataproc"),
    )
    monkeypatch.setattr(
        "src.gcs_to_parquet_to_gcs.pipeline.promote_temp_to_processed",
        lambda **kwargs: ["processed/orders/year=2026/month=02/orders.parquet"],
    )

    cfg = PipelineConfig(bucket_name="my-bucket", dataset="orders", run_id="manual__2026-02-25T10:00:00+00:00")
    dp = DataprocConfig(
        project_id="my-project",
        region="us-central1",
        transform_main_python_file_uri="gs://jobs/transform.py",
        dq_main_python_file_uri="gs://jobs/dq.py",
    )
    result = run_pipeline(config=cfg, execution_backend="dataproc", dataproc_config=dp)
    assert result.status == "success"
    assert result.processed_objects == ["processed/orders/year=2026/month=02/orders.parquet"]

