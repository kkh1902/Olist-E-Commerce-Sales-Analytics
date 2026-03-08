select *
from {{ ref('dim_customers') }}
where order_count < 0
   or (first_order_at is not null and last_order_at is not null and first_order_at > last_order_at)
   or (order_count = 0 and (first_order_at is not null or last_order_at is not null))
   or (order_count > 0 and (first_order_at is null or last_order_at is null))
