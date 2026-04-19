# ecommerce_pipeline (dbt)

Olist e-commerce 데이터용 dbt 프로젝트입니다.  
레이어는 `staging -> intermediate -> marts` 구조로 구성되어 있습니다.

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
    dim_products.sql
    fct_orders.sql
    schema.yml
seeds/
  product_category_name_translation.csv
  schema.yml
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
cd /home/pc/dev/fin/ecommerce-pipeline/dbt/ecommerce_pipeline

# 1) seed
dbt seed

# 2) build all layers
dbt build
```

레이어별 실행:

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

- `dbt build --select staging`에서 `source table not found`가 발생하면, BigQuery `dev_commerce_dataset`에 raw 테이블이 아직 적재되지 않은 상태입니다.
- `dim_products`는 seed 테이블(`product_category_name_translation`)을 통해 카테고리 영문명을 조인합니다.
