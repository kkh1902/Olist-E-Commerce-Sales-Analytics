# ecommerce_pipeline (dbt)

dbt project for the Olist e-commerce dataset. Layers follow `staging → intermediate → marts`.

## Project Structure

```text
models/
  staging/
    sources.yml
    stg_orders.sql
    stg_customers.sql
    stg_order_items.sql
    stg_order_payments.sql
    stg_products.sql
    schema.yml
  intermediate/
    int_customer_order_metrics.sql
    int_product_sales_metrics.sql
    int_order_metrics.sql
    schema.yml
  marts/
    dim_customers.sql
    dim_customer_unique.sql
    dim_products.sql
    fct_orders.sql
    mart_daily_order_kpi.sql
    mart_category_sales_daily.sql
    mart_payment_type_daily.sql
    mart_delivery_sla_daily.sql
    mart_order_status_funnel_daily.sql
    schema.yml
seeds/
  product_category_name_translation.csv
  schema.yml
tests/
  dim_customer_unique_consistency.sql
  dim_customers_consistency.sql
  dim_products_consistency.sql
```

## Source & Seed

- Source name: `raw`
- Database: `olist-ecommerce-pipeline`
- Schema: `dev_commerce_dataset`
- Source tables (identifier):
  - `orders` (`olist_orders_dataset`)
  - `customers` (`olist_customers_dataset`)
  - `order_items` (`olist_order_items_dataset`)
  - `order_payments` (`olist_order_payments_dataset`)
  - `products` (`olist_products_dataset`)
- Seed:
  - `product_category_name_translation`

## Run Order

```bash
cd dbt/ecommerce_pipeline

# 1) Seeds
dbt seed

# 2) Build all layers (runs models + tests)
dbt build
```

Layer-by-layer execution:

```bash
dbt build --select staging
dbt build --select intermediate
dbt build --select marts
```

## Validation

```bash
dbt ls --select staging
dbt ls --select intermediate
dbt ls --select marts
```

## Notes

- If `dbt build --select staging` fails with `source table not found`, the raw tables have not yet been loaded into BigQuery `dev_commerce_dataset`. Run the Airflow ingestion DAG first.
- `dim_products` joins the `product_category_name_translation` seed to surface English category names.
