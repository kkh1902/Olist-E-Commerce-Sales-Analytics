with orders as (
    select * from {{ ref('fct_orders') }}
),
order_items as (
    select * from {{ ref('stg_order_items') }}
),
products as (
    select * from {{ ref('dim_products') }}
)
select
    date(o.purchased_at) as order_date,
    coalesce(p.product_category_name_english, 'unknown') as product_category_name_english,
    count(distinct o.order_id) as order_count,
    count(*) as sold_item_count,
    sum(oi.item_price) as category_item_revenue,
    sum(oi.freight_value) as category_freight_revenue,
    sum(oi.item_price + oi.freight_value) as category_gmv
from orders o
join order_items oi
    on o.order_id = oi.order_id
left join products p
    on oi.product_id = p.product_id
where o.purchased_at is not null
group by 1, 2
