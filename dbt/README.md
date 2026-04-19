# dbt Workspace

The `dbt/` directory contains the dbt runtime environment and the project itself.

## Structure

```text
dbt/
├── ecommerce_pipeline/   # Actual dbt project
├── logs/                 # dbt run logs
└── .venv/                # dbt-specific virtual environment
```

## Main Project

See the project-level README for detailed docs:

- [`dbt/ecommerce_pipeline/README.md`](ecommerce_pipeline/README.md)

## Layers

- `staging` — normalize sources, cast types
- `intermediate` — joins and aggregations for reuse
- `marts` — final fact / dim / aggregate tables for analytics
