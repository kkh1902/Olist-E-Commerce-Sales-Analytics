# Spark Module

CSV/Parquet 변환 및 배치 처리 로직을 관리합니다.

## Structure

```text
spark/
├── jobs/                  # Spark 작업 코드
├── tests/                 # Spark 테스트
├── DEVELOPMENT_GUIDE.md   # Spark 개발 가이드
└── setup_gcs_connector.sh # GCS connector 설정 스크립트
```

## Typical Usage

```bash
# 예시: Spark 테스트 실행
python spark/test_transform_orders.py
```

실제 배치 실행 경로와 인자는 `jobs/` 하위 스크립트를 기준으로 맞춰 사용합니다.
