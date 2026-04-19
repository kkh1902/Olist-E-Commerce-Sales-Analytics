with orders as (
    select * from {{ ref('fct_orders') }}
),
payments as (
    select * from {{ ref('stg_order_payments') }}
)
select
    date(o.purchased_at) as order_date,
    coalesce(p.payment_type, 'unknown') as payment_type,
    count(*) as payment_event_count,
    count(distinct o.order_id) as payment_order_count,
    sum(p.payment_value) as payment_gmv,
    avg(p.payment_installments) as avg_payment_installments
from orders o
join payments p
    on o.order_id = p.order_id
where o.purchased_at is not null
group by 1, 2
