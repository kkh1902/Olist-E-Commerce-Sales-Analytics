select *
from {{ ref('dim_products') }}
where sold_item_count < 0
   or gross_item_revenue < 0
   or gross_freight_revenue < 0
