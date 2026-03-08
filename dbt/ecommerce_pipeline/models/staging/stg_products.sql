with source as (
    select * from {{ source('raw', 'products') }}
),
category_map as (
    select * from {{ ref('product_category_name_translation') }}
),
renamed as (
    select
        p.product_id,
        p.product_category_name,
        m.product_category_name_english,
        safe_cast(p.product_name_lenght as int64) as product_name_length,
        safe_cast(p.product_description_lenght as int64) as product_description_length,
        safe_cast(p.product_photos_qty as int64) as product_photos_qty,
        safe_cast(p.product_weight_g as numeric) as product_weight_g,
        safe_cast(p.product_length_cm as numeric) as product_length_cm,
        safe_cast(p.product_height_cm as numeric) as product_height_cm,
        safe_cast(p.product_width_cm as numeric) as product_width_cm
    from source p
    left join category_map m
        on p.product_category_name = m.product_category_name
)
select * from renamed
