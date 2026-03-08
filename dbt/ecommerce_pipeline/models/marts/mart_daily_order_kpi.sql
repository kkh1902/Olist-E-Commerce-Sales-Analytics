with orders as (
    select * from {{ ref('fct_orders') }}
),
daily as (
    select
        date(purchased_at) as order_date,
        count(*) as order_count,
        countif(order_status = 'delivered') as delivered_order_count,
        countif(order_status = 'canceled') as canceled_order_count,
        countif(total_payment_value > 0) as paid_order_count,
        sum(total_item_price) as total_item_revenue,
        sum(total_freight_value) as total_freight_revenue,
        sum(total_payment_value) as gmv
    from orders
    where purchased_at is not null
    group by 1
),
kpi as (
    select
        d.order_date,
        d.order_count,
        d.delivered_order_count,
        d.canceled_order_count,
        d.paid_order_count,
        d.total_item_revenue,
        d.total_freight_revenue,
        d.gmv,
        safe_divide(d.gmv, nullif(d.order_count, 0)) as aov,
        safe_divide(d.canceled_order_count, nullif(d.order_count, 0)) as cancel_rate,
        safe_divide(d.delivered_order_count, nullif(d.order_count, 0)) as delivered_rate
    from daily d
)
select
    order_date,
    order_count,
    delivered_order_count,
    canceled_order_count,
    paid_order_count,
    total_item_revenue,
    total_freight_revenue,
    gmv,
    safe_divide(gmv, 5.0) as gmv_usd,
    aov,
    safe_divide(aov, 5.0) as aov_usd,
    cancel_rate,
    delivered_rate
from kpi
