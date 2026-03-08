with orders as (
    select * from {{ ref('fct_orders') }}
),
daily as (
    select
        date(purchased_at) as order_date,
        order_status,
        count(*) as status_order_count
    from orders
    where purchased_at is not null
    group by 1, 2
),
daily_total as (
    select
        order_date,
        sum(status_order_count) as total_order_count
    from daily
    group by 1
)
select
    d.order_date,
    d.order_status,
    d.status_order_count,
    t.total_order_count,
    safe_divide(d.status_order_count, nullif(t.total_order_count, 0)) as status_ratio
from daily d
join daily_total t
    on d.order_date = t.order_date
