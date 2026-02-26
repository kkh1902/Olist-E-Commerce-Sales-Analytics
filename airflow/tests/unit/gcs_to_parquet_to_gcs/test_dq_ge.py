from __future__ import annotations

from src.gcs_to_parquet_to_gcs.dq_ge import validate_records_with_ge_fallback


def test_validate_records_with_ge_fallback_pass() -> None:
    # 필수 컬럼/유니크/허용값 조건을 만족하면 pass
    records = [
        {"order_id": "o1", "order_status": "delivered"},
        {"order_id": "o2", "order_status": "shipped"},
    ]
    result = validate_records_with_ge_fallback(
        records=records,
        required_columns=["order_id", "order_status"],
        unique_key="order_id",
        allowed_values={"order_status": {"delivered", "shipped", "processing"}},
    )
    assert result.passed is True
    assert result.failed_rules == []
    assert result.metrics["row_count"] == 2


def test_validate_records_with_ge_fallback_fail() -> None:
    # 필수 컬럼 누락 + 중복 + null + enum 위반을 동시에 검출하는지 확인
    records = [
        {"order_id": "o1", "order_status": "delivered"},
        {"order_id": "o1", "order_status": "unknown"},
        {"order_id": None, "order_status": "processing"},
    ]
    result = validate_records_with_ge_fallback(
        records=records,
        required_columns=["order_id", "order_status", "missing_col"],
        unique_key="order_id",
        allowed_values={"order_status": {"delivered", "shipped", "processing"}},
    )
    assert result.passed is False
    assert "required_columns_missing:missing_col" in result.failed_rules
    assert "unique_failed:order_id" in result.failed_rules
    assert "not_null_failed:order_id" in result.failed_rules
    assert "allowed_values_failed:order_status" in result.failed_rules
