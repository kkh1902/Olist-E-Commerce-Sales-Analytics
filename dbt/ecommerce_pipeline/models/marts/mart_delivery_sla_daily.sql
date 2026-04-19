with orders as (
    select * from {{ ref('fct_orders') }}
),
delivered as (
    select
        date(purchased_at) as order_date,
        timestamp_diff(delivered_to_customer_at, purchased_at, day) as delivery_days,
        timestamp_diff(estimated_delivery_at, purchased_at, day) as estimated_delivery_days,
        case
            when estimated_delivery_at is not null
                 and delivered_to_customer_at > estimated_delivery_at then 1
            else 0
        end as is_late_delivery
    from orders
    where purchased_at is not null
      and order_status = 'delivered'
      and delivered_to_customer_at is not null
)
select
    order_date,
    count(*) as delivered_order_count,
    avg(delivery_days) as avg_delivery_days,
    avg(estimated_delivery_days) as avg_estimated_delivery_days,
    sum(is_late_delivery) as late_delivery_count,
    safe_divide(sum(is_late_delivery), nullif(count(*), 0)) as late_delivery_rate
from delivered
group by 1
