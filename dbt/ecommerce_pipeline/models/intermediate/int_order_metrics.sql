with orders as (
    select * from {{ ref('stg_orders') }}
),
order_items as (
    select * from {{ ref('stg_order_items') }}
),
order_payments as (
    select * from {{ ref('stg_order_payments') }}
),
agg_items as (
    select
        order_id,
        count(*) as item_count,
        count(distinct product_id) as distinct_product_count,
        sum(item_price) as total_item_price,
        sum(freight_value) as total_freight_value
    from order_items
    group by 1
),
agg_payments as (
    select
        order_id,
        sum(payment_value) as total_payment_value,
        max(payment_installments) as max_payment_installments
    from order_payments
    group by 1
)
select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.purchased_at,
    o.approved_at,
    o.delivered_to_carrier_at,
    o.delivered_to_customer_at,
    o.estimated_delivery_at,
    coalesce(i.item_count, 0) as item_count,
    coalesce(i.distinct_product_count, 0) as distinct_product_count,
    coalesce(i.total_item_price, 0) as total_item_price,
    coalesce(i.total_freight_value, 0) as total_freight_value,
    coalesce(p.total_payment_value, 0) as total_payment_value,
    p.max_payment_installments
from orders o
left join agg_items i
    on o.order_id = i.order_id
left join agg_payments p
    on o.order_id = p.order_id
