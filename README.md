# Olist E-Commerce Sales Analytics Pipeline

An end-to-end data pipeline built on the Olist e-commerce dataset. The pipeline moves raw CSVs through a cloud data lake into a data warehouse, applies layered SQL transformations, and ships analytics-ready marts to a BI dashboard.

> This project is the capstone submission for the **Data Engineering Zoomcamp** and is structured to map directly to the course's grading rubric (problem description, cloud + IaC, batch orchestration, data warehouse, transformations, dashboard, reproducibility).

---

## 1. Problem Description

Olist is a Brazilian e-commerce marketplace. Business stakeholders need a daily, trustworthy view of sales performance, but the raw data arrives as multiple disconnected CSV tables (orders, items, payments, customers, products, category translations). Without a pipeline, the following questions are painful to answer:

- **Revenue movement** — When GMV moves, is it driven by order volume, average order value, or cancellation rate?
- **Category mix** — Which product categories drive growth, and how does the category mix shift over time?
- **Payments & delivery** — How do payment-method shifts and delivery SLA breaches correlate with operational outcomes?
- **Order funnel** — Where in the order lifecycle (approved → invoiced → shipped → delivered) do orders stall?

**What this pipeline delivers:**

1. A reproducible batch pipeline from raw CSV → cloud data lake → data warehouse → analytics marts.
2. Five business-facing daily marts that answer the questions above.
3. A BI dashboard with multiple tiles visualizing those marts.
4. Data quality isolation so transform failures and DQ failures are routed to separate `rejected/` paths for re-processing.

---

## 2. Architecture

![Pipeline Architecture](docs/assets/architecture.png)

**Flow:** `Local / Raw CSV` → `GCS (raw)` → `Spark (CSV → Parquet + DQ)` → `GCS (processed / rejected)` → `BigQuery (source)` → `dbt (staging → intermediate → marts)` → `BI Dashboard`.

Airflow orchestrates every stage. Terraform provisions the GCP resources (GCS buckets, BigQuery datasets, IAM).

### 2.1 Component Responsibilities

| Component | Responsibility |
|-----------|----------------|
| **Airflow** | Schedules batch runs, manages task dependencies, handles retries, logs, and failure notifications across ingest → transform → load → dbt stages. |
| **Spark** | Converts CSV to Parquet, casts schemas, runs data-quality checks, and partitions rejected records by failure stage. |
| **GCS** | Layered object storage: `raw/`, `processed/`, `rejected/`. Rejected artifacts keep metadata so bad batches can be re-processed. |
| **BigQuery** | Cloud data warehouse. Holds source tables and all dbt-materialized models. |
| **dbt** | SQL-based layered modeling (`staging → intermediate → marts`), built-in tests (`not_null`, `unique`, relationships), and lineage-based reproducibility. |
| **Terraform** | Infrastructure-as-Code for all GCP resources. |

### 2.2 Failure Isolation

| Failure type | Cause | Routing |
|--------------|-------|---------|
| Transform failure | Parse / cast / transform logic error | `rejected/failure_stage=transform` |
| Data-quality failure | null / range / format rule violation | `rejected/failure_stage=dq` |
| Warehouse / model failure | Missing source table, SQL error, load failure | Surfaced in Airflow / dbt logs per step |

---

## 3. Tech Stack (maps to rubric)

| Rubric Item | Tooling in this project |
|-------------|-------------------------|
| Cloud | **Google Cloud Platform** — GCS + BigQuery |
| IaC | **Terraform** (`terraform/main.tf`, `variables.tf`) |
| Workflow orchestration | **Apache Airflow** (DAGs in `airflow/dags/`) |
| Batch processing | **Apache Spark** (`spark/`, also invoked by Airflow) |
| Data warehouse | **BigQuery** |
| Transformations | **dbt (BigQuery adapter)** — `dbt/ecommerce_pipeline/` |
| Dashboard | BI tool (Looker Studio / Streamlit) rendering dbt marts |
| Packaging / env | `uv`, Python virtual environments |

---

## 4. Cloud & Infrastructure-as-Code

All infrastructure is provisioned through Terraform — no click-ops, no hardcoded project IDs in application code.

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

Terraform provisions:

- GCS buckets for the `raw` / `processed` / `rejected` layers
- BigQuery datasets (`dev_commerce_dataset`, prod equivalent)
- Service accounts and IAM bindings for Airflow / dbt

Authentication is handled via `gcloud auth application-default login` (developer) or service-account keys mounted from `cred/` (runtime). `cred/` is git-ignored.

---

## 5. Data Ingestion — Batch Orchestration

Batch workflow is orchestrated by Airflow. Each DAG chains multiple steps (ingest → transform → load) with task-level dependencies, retries, and logging.

Key DAGs (`airflow/dags/`):

- `csv_to_parquet_dag.py` — Local CSV → Parquet conversion
- `gcs_csv_to_parquet_dag.py` — GCS raw CSV → GCS processed Parquet with DQ branching

Each DAG performs an end-to-end run in a single execution:

1. Pull raw CSV from the source location
2. Upload to GCS `raw/`
3. Run Spark transform + data-quality checks; route good records to `processed/`, bad records to `rejected/failure_stage=...`
4. Load processed Parquet into BigQuery source tables
5. Trigger downstream dbt models (separate task or follow-up DAG)

Ingestion choice: **batch**, since source CSVs arrive in bulk and downstream marts are refreshed daily.

---

## 6. Data Warehouse — BigQuery

All analytics models live in BigQuery.

- **Source layer:** tables loaded by Airflow/Spark into `dev_commerce_dataset` (e.g. `olist_orders_dataset`, `olist_customers_dataset`, `olist_order_items_dataset`, `olist_order_payments_dataset`, `olist_products_dataset`).
- **Modeling layers:** materialized by dbt as `staging` (views), `intermediate` (views), `marts` (tables). See `dbt/ecommerce_pipeline/dbt_project.yml`.
- **Optimization:** mart tables are built as physical tables in BigQuery. Partitioning on `order_date` and clustering on high-cardinality filter columns (`category`, `payment_type`, `order_status`) are configured per mart to reduce query bytes scanned for time-series dashboard queries. See `models/marts/*.sql` for the specific `{{ config(...) }}` blocks.

---

## 7. Transformations — dbt

Transformations are defined in dbt (not ad-hoc SQL). The project uses a three-layer structure:

1. **`staging/`** — standardizes source tables (column naming, type casting, seed joins).
2. **`intermediate/`** — business-level joins and aggregations reused by multiple marts (`int_order_metrics`, `int_customer_order_metrics`, `int_product_sales_metrics`).
3. **`marts/`** — analytics-ready fact/dim/aggregate tables.

### Marts

| Model | Purpose |
|-------|---------|
| `fct_orders` | Order-grain fact table |
| `dim_customers` | Customer attributes + order aggregates |
| `dim_products` | Product attributes (with category translation seed) + sales aggregates |
| `dim_customer_unique` | Unique customer dimension |
| `mart_daily_order_kpi` | Daily KPIs: order count, GMV, AOV, cancel rate, delivered rate |
| `mart_category_sales_daily` | Category-level daily sales in USD (BRL × 0.20) |
| `mart_payment_type_daily` | Daily sales split by payment method |
| `mart_delivery_sla_daily` | Daily delivered count and delivery-delay rate |
| `mart_order_status_funnel_daily` | Daily order-status distribution (funnel) |

### Seeds

- `product_category_name_translation.csv` — Portuguese → English category names; `product_category_name` must be `unique` and `not_null` (enforced via `schema.yml`).

### Tests

- Schema tests on every layer: `not_null`, `unique`, `relationships`, `accepted_values` (see `models/**/schema.yml`, `seeds/schema.yml`).
- Singular tests in `tests/` verify key business invariants (e.g. `dim_customer_unique_consistency.sql`, `dim_customers_consistency.sql`, `dim_products_consistency.sql`).

---

## 8. Dashboard

The dashboard renders dbt marts and includes **five tiles** (more than the rubric's minimum of two).

### 8.1 Daily Order KPI
![mart_daily_order_kpi](docs/assets/mart_daily_order_kpi.png)
- **Purpose:** Daily monitoring of core funnel KPIs (order count, GMV, AOV, cancel rate, delivered rate).
- **Use:** Quickly detect revenue drops or cancel-rate spikes; drill-down starting point.

### 8.2 Category Sales Daily
![mart_category_sales_daily](docs/assets/mart_category_sales_daily.png)
- **Purpose:** Per-category sales trend and mix.
- **Use:** Identify top categories, seasonality, and mix shifts.

### 8.3 Payment Type Daily
![mart_payment_type_daily](docs/assets/mart_payment_type_daily.png)
- **Purpose:** Daily sales by payment method.
- **Use:** Measure payment-method concentration, promo impact, and checkout-failure windows.

### 8.4 Delivery SLA Daily
![mart_delivery_sla_daily](docs/assets/mart_delivery_sla_daily.png)
- **Purpose:** Delivered order count and delivery-delay rate (SLA health).
- **Use:** Surface delivery-delay spikes and logistics bottlenecks.

### 8.5 Order Status Funnel Daily
![mart_order_status_funnel_daily](docs/assets/mart_order_status_funnel_daily.png)
- **Purpose:** Daily distribution of order statuses (funnel view).
- **Use:** Spot stages where orders pile up (e.g. stuck in `invoiced` / `processing`).

### Business Questions → Marts → Insights

| Question | Mart | Insight |
|----------|------|---------|
| Is the revenue drop driven by volume, AOV, or cancellations? | `mart_daily_order_kpi` | KPIs are unified per day, so the root cause is separable. |
| Which categories drive growth? | `mart_category_sales_daily` | Seasonality, Top-N concentration, mix shifts visible. |
| How do payments and delivery SLAs evolve? | `mart_payment_type_daily` + `mart_delivery_sla_daily` | Payment-mix concentration vs. delivery-delay spikes. |
| Where is the funnel stuck? | `mart_order_status_funnel_daily` | Identifies accumulating statuses (bottleneck stages). |

---

## 9. Reproducibility

Everything needed to reproduce this pipeline is in this repo. Clean-clone steps:

### 9.1 Prerequisites

- GCP project with billing enabled
- `gcloud` CLI + `terraform` + `uv` (Python)
- GCP auth: `gcloud auth application-default login`

### 9.2 Install dependencies

```bash
# From repo root
uv sync
```

### 9.3 Provision cloud resources

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

### 9.4 Configure environment

Copy `.env.example` → `.env.dev` (or `.env.prod`) and fill in:

- GCP project ID
- GCS bucket names
- BigQuery dataset
- Path to service-account key (if not using ADC)

**Never commit** `.env.*`, `cred/`, or service-account JSON.

### 9.5 Run the batch pipeline

```bash
# Start Airflow (docker compose) and trigger the DAGs:
#   1. gcs_csv_to_parquet_dag  (raw CSV -> processed Parquet + rejected)
#   2. Load step (Parquet -> BigQuery source tables)
```

Sample commands and docker-compose setup live under `airflow/` and `docs/`.

### 9.6 Run the dbt layer

```bash
cd dbt/ecommerce_pipeline

# 1) Seeds (category translation, etc.)
dbt seed

# 2) Build all layers + run all tests
dbt build
```

Layer-by-layer execution:

```bash
dbt build --select staging
dbt build --select intermediate
dbt build --select marts
```

Validate the graph without running:

```bash
dbt ls --select staging
dbt ls --select intermediate
dbt ls --select marts
```

### 9.7 Operational checklist

- **Before Airflow run:** Confirm GCP auth / IAM, bucket paths, dataset vars.
- **Before dbt run:** Confirm source tables exist (`bq ls dev_commerce_dataset`); run `dbt seed` first.
- **During operations:** Monitor `rejected/` paths and mart row-count / KPI deltas.

---

## 10. Repository Layout

```text
Olist-E-Commerce-Sales-Analytics-Pipeline/
├── airflow/      # DAGs, orchestration, ingestion/transform Python code
├── spark/        # Spark jobs, tests, development guide
├── dbt/          # dbt workspace + project (ecommerce_pipeline)
├── terraform/    # GCP IaC
├── data/         # Sample raw CSV, EDA notebook, ERD
└── docs/         # Runbooks, architecture docs, portfolio materials
```

Per-component READMEs:

- [`airflow/` (DAGs live here — see component docs under `docs/`)](docs/README.md)
- [`dbt/README.md`](dbt/README.md) / [`dbt/ecommerce_pipeline/README.md`](dbt/ecommerce_pipeline/README.md)
- [`spark/README.md`](spark/README.md)
- [`terraform/README.md`](terraform/README.md)
- [`data/README.md`](data/README.md)
- [`docs/README.md`](docs/README.md)

---

## 11. Configuration & Secrets

- Environment files: `.env.dev`, `.env.prod`, `.env.example`
- Secrets directory: `cred/` (git-ignored)
- GCP auth: service-account key **or** ADC (Application Default Credentials)

Do **not** commit credentials, private keys, or local env files. Verify `.gitignore` still covers sensitive patterns before any commit.

---

## 12. Common Failure Cases

| Symptom | Likely cause | Fix |
|---------|--------------|-----|
| `dbt build` → `source table not found` | BigQuery raw/source table not yet loaded | Run Airflow/Spark ingest first, then retry |
| Pipeline succeeds but mart numbers look off | Intermediate aggregation or source type mismatch | Validate `staging` and `intermediate` models step-by-step |
| Airflow DAG import failure | Dependency or path issue | Run DAG import tests per `docs/` testing guide |

---

## 13. Current State & Next Steps

**Delivered:**

- Source definitions (`models/staging/sources.yml`)
- Seed definition (`seeds/product_category_name_translation.csv`)
- 5 staging models, 3 intermediate models, 9 mart models
- Schema + singular tests
- Terraform for all GCP resources
- Airflow DAGs for CSV → Parquet → BigQuery
- Five-tile dashboard on top of the marts

**Planned improvements:**

1. Pin BigQuery source-table creation/load as a first-class DAG task.
2. Expand singular tests in `tests/` covering additional business invariants.
3. Add KPI-report view templates on top of the marts.
4. Wire CI (dbt build + tests) on pull requests.
