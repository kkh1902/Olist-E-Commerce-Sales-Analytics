with products as (
    select * from {{ ref('stg_products') }}
),
product_sales_metrics as (
    select * from {{ ref('int_product_sales_metrics') }}
)
select
    p.product_id,
    p.product_category_name,
    p.product_category_name_english,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    coalesce(m.sold_item_count, 0) as sold_item_count,
    coalesce(m.gross_item_revenue, 0) as gross_item_revenue,
    coalesce(m.gross_freight_revenue, 0) as gross_freight_revenue
from products p
left join product_sales_metrics m
    on p.product_id = m.product_id
