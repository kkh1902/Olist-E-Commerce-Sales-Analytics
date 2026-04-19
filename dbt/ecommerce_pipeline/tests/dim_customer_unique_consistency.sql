select *
from {{ ref('dim_customer_unique') }}
where order_count < 1
   or (first_order_at is not null and last_order_at is not null and first_order_at > last_order_at)
   or (order_count >= 1 and (first_order_at is null or last_order_at is null))
