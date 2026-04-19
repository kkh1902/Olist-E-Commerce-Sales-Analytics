# Spark Module

CSV → Parquet conversion, batch processing, and data-quality logic.

## Structure

```text
spark/
├── jobs/                  # Spark job code
├── tests/                 # Spark tests
├── DEVELOPMENT_GUIDE.md   # Spark development guide
└── setup_gcs_connector.sh # GCS connector setup script
```

## Typical Usage

```bash
# Example: run a Spark test
python spark/test_transform_orders.py
```

For production batch runs, use the scripts under `jobs/` with the arguments matching your environment.
