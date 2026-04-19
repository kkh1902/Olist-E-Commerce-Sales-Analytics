with source as (
    select * from {{ source('raw', 'order_payments') }}
),
renamed as (
    select
        order_id,
        payment_sequential,
        lower(payment_type) as payment_type,
        safe_cast(payment_installments as int64) as payment_installments,
        safe_cast(payment_value as numeric) as payment_value
    from source
)
select * from renamed
