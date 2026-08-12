{{ config(
    materialized='table',
    unique_key='session_id'
) }}

select
    session_id,
    user_id,
    session_date,
    session_start_at,
    session_end_at,
    session_duration_seconds,
    device_type,
    browser,
    country,
    initial_referrer,
    total_page_views,
    total_cart_adds,
    total_cart_removals,
    total_purchases,
    is_converted,
    total_order_value,
    order_id
from {{ ref('int_user_sessions') }}
