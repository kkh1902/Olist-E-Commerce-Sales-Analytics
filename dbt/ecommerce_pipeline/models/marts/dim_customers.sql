with customers as (
    select * from {{ ref('stg_customers') }}
),
customer_order_metrics as (
    select * from {{ ref('int_customer_order_metrics') }}
)
select
    c.customer_id,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,
    coalesce(m.order_count, 0) as order_count,
    m.first_order_at,
    m.last_order_at
from customers c
left join customer_order_metrics m
    on c.customer_id = m.customer_id
