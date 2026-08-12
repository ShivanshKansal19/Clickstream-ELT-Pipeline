{{ config(
    materialized='table',
    unique_key='user_id'
) }}

with sessions as (
    select * from {{ ref('int_user_sessions') }}
)

select
    user_id,
    min(session_date) as first_seen_date,
    max(session_date) as last_seen_date,
    count(distinct session_id) as total_sessions,
    sum(total_page_views) as lifetime_page_views,
    sum(total_cart_adds) as lifetime_cart_adds,
    sum(total_purchases) as lifetime_purchases,
    sum(total_order_value) as lifetime_spend,
    max(device_type) as primary_device,
    max(country) as country
from sessions
group by user_id
