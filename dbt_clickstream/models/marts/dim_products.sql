{{ config(
    materialized='table',
    unique_key='product_id'
) }}

with events as (
    select * from {{ ref('stg_clickstream_events') }}
    where product_id is not null
)

select
    product_id,
    max(product_name) as product_name,
    max(category) as category,
    max(price) as current_price,
    count(case when event_type = 'page_view' then 1 end) as total_views,
    count(case when event_type = 'add_to_cart' then 1 end) as total_cart_adds,
    count(case when event_type = 'purchase' then 1 end) as total_purchases,
    sum(case when event_type = 'purchase' then price * quantity else 0 end) as total_revenue_generated
from events
group by product_id
