with orders as (
    select * from {{ ref('stg_orders') }}
)
select
    customer_id,
    count(distinct order_id) as order_count,
    min(purchased_at) as first_order_at,
    max(purchased_at) as last_order_at
from orders
group by 1
