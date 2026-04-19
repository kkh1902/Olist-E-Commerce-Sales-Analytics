with order_items as (
    select * from {{ ref('stg_order_items') }}
)
select
    product_id,
    count(*) as sold_item_count,
    sum(item_price) as gross_item_revenue,
    sum(freight_value) as gross_freight_revenue
from order_items
group by 1
