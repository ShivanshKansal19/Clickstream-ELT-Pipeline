{{ config(
    materialized='table'
) }}

with sessions as (
    select * from {{ ref('int_user_sessions') }}
)

select
    session_date,
    device_type,
    initial_referrer as referrer_channel,
    count(distinct session_id) as total_sessions,
    count(distinct case when total_page_views > 0 then session_id end) as sessions_with_page_views,
    count(distinct case when total_cart_adds > 0 then session_id end) as sessions_with_cart_adds,
    count(distinct case when total_purchases > 0 then session_id end) as converted_sessions,
    
    -- Conversion Rates calculations
    round(
        (count(distinct case when total_purchases > 0 then session_id end) * 100.0) / 
        nullif(count(distinct session_id), 0), 2
    ) as session_conversion_rate_pct,
    
    round(
        (count(distinct case when total_purchases > 0 then session_id end) * 100.0) / 
        nullif(count(distinct case when total_cart_adds > 0 then session_id end), 0), 2
    ) as cart_to_purchase_conversion_pct,
    
    sum(total_order_value) as gross_revenue
from sessions
group by
    session_date,
    device_type,
    initial_referrer
