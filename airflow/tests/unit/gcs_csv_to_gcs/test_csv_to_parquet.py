from __future__ import annotations

from io import BytesIO

import pandas as pd
import pytest
from pandas.api.types import is_string_dtype

from src.gcs_csv_to_gcs import csv_to_parquet as mod


class FakeBlob:
    def __init__(self, name: str, content: bytes = b"") -> None:
        self.name = name
        self._content = content
        self.uploaded_bytes: bytes | None = None

    def download_as_bytes(self) -> bytes:
        return self._content

    def upload_from_file(self, fp: BytesIO, content_type: str | None = None) -> None:
        _ = content_type
        self.uploaded_bytes = fp.read()


class FakeBucket:
    def __init__(self, blobs: list[FakeBlob]) -> None:
        self._blobs = {b.name: b for b in blobs}

    def list_blobs(self, prefix: str) -> list[FakeBlob]:
        return [b for name, b in self._blobs.items() if name.startswith(prefix)]

    def blob(self, name: str) -> FakeBlob:
        if name not in self._blobs:
            self._blobs[name] = FakeBlob(name=name)
        return self._blobs[name]


class FakeClient:
    def __init__(self, bucket: FakeBucket) -> None:
        self._bucket = bucket

    def bucket(self, bucket_name: str) -> FakeBucket:
        _ = bucket_name
        return self._bucket


def _csv_bytes(text: str) -> bytes:
    return text.encode("utf-8")


def test_to_run_id_safe_replaces_colon() -> None:
    raw = "manual__2026-03-05T13:20:00+00:00"
    assert mod.to_run_id_safe(raw) == "manual__2026-03-05T13_20_00+00_00"


def test_list_target_csv_objects_filters_by_rules() -> None:
    bucket = FakeBucket(
        blobs=[
            FakeBlob("raw/olist_customers_dataset.csv"),
            FakeBlob("raw/olist_orders_dataset.csv"),  # excluded
            FakeBlob("raw/product_category_name_translation.csv"),  # excluded
            FakeBlob("raw/README.txt"),  # not csv
            FakeBlob("raw/unknown_dataset.csv"),  # not in mapping
        ]
    )
    client = FakeClient(bucket)

    targets = mod.list_target_csv_objects(
        client=client,
        bucket_name="dev_olist_ecommerce_data",
        raw_prefix="raw/",
        dataset_map=mod.DEFAULT_DATASET_MAP,
        exclude_files=mod.DEFAULT_EXCLUDE_FILES,
    )

    assert targets == ["raw/olist_customers_dataset.csv"]


def test_infer_and_cast_converts_datetime_column() -> None:
    df = pd.DataFrame(
        {
            "order_id": ["a", "b"],
            "order_purchase_timestamp": ["2017-10-01 10:10:10", "2017-10-02 09:00:00"],
            "amount": ["10.5", "20.0"],
        }
    )
    casted = mod.infer_and_cast(df)

    # timestamp 컬럼은 datetime으로 변환
    assert str(casted["order_purchase_timestamp"].dtype).startswith("datetime64")
    # 식별자 컬럼은 문자열 계열 유지 (pandas 3: StringDtype 가능)
    assert is_string_dtype(casted["order_id"])


def test_process_one_csv_writes_expected_output_object(monkeypatch: pytest.MonkeyPatch) -> None:
    # parquet 엔진 의존성을 줄이기 위해 DataFrame.to_parquet만 목으로 대체
    def _fake_to_parquet(self, fp, index=False):  # type: ignore[no-untyped-def]
        _ = index
        fp.write(b"PARQUET_BYTES")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", _fake_to_parquet)

    source_csv = _csv_bytes(
        "customer_id,customer_city\n"
        "c1,seoul\n"
        "c2,busan\n"
    )
    bucket = FakeBucket([FakeBlob("raw/olist_customers_dataset.csv", source_csv)])
    client = FakeClient(bucket)

    result = mod.process_one_csv(
        client=client,
        bucket_name="dev_olist_ecommerce_data",
        object_name="raw/olist_customers_dataset.csv",
        run_id_safe="manual__2026-03-05T13_20_00+00_00",
        temp_prefix="temp",
        dataset_map=mod.DEFAULT_DATASET_MAP,
    )

    assert result["dataset"] == "customers"
    assert result["row_count_in"] == 2
    assert result["row_count_out"] == 2
    assert result["output_object"].startswith("temp/customers/run_id=manual__2026-03-05T13_20_00+00_00/")

    uploaded_blob = bucket.blob(result["output_object"])
    assert uploaded_blob.uploaded_bytes == b"PARQUET_BYTES"


def test_run_csv_to_parquet_raises_when_no_targets(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = FakeBucket([FakeBlob("raw/olist_orders_dataset.csv", _csv_bytes("order_id\n1\n"))])
    fake_client = FakeClient(bucket)
    monkeypatch.setattr(mod.storage, "Client", lambda: fake_client)

    with pytest.raises(ValueError, match="No target CSV files found"):
        mod.run_csv_to_parquet(bucket_name="dev_olist_ecommerce_data")
