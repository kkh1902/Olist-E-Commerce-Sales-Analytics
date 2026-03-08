with customer_orders as (
    select
        c.customer_unique_id,
        count(distinct o.order_id) as order_count,
        min(o.purchased_at) as first_order_at,
        max(o.purchased_at) as last_order_at
    from {{ ref('stg_orders') }} o
    join {{ ref('stg_customers') }} c
        on o.customer_id = c.customer_id
    group by 1
)
select
    customer_unique_id,
    order_count,
    first_order_at,
    last_order_at
from customer_orders
