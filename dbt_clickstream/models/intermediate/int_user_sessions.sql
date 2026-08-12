{{ config(materialized='view') }}

with events as (
    select * from {{ ref('stg_clickstream_events') }}
),

session_aggregates as (
    select
        session_id,
        user_id,
        min(event_timestamp) as session_start_at,
        max(event_timestamp) as session_end_at,
        date(min(event_timestamp)) as session_date,
        max(device_type) as device_type,
        max(browser) as browser,
        max(country) as country,
        max(referrer) as initial_referrer,
        
        -- Event counts per session
        count(case when event_type = 'page_view' then 1 end) as total_page_views,
        count(case when event_type = 'add_to_cart' then 1 end) as total_cart_adds,
        count(case when event_type = 'remove_from_cart' then 1 end) as total_cart_removals,
        count(case when event_type = 'purchase' then 1 end) as total_purchases,
        
        -- Conversion and Financial metrics
        case when count(case when event_type = 'purchase' then 1 end) > 0 then true else false end as is_converted,
        coalesce(max(case when event_type = 'purchase' then total_amount end), 0.0) as total_order_value,
        max(case when event_type = 'purchase' then order_id end) as order_id
    from events
    group by session_id, user_id
)

select
    session_id,
    user_id,
    session_date,
    session_start_at,
    session_end_at,
    datediff('second', session_start_at, session_end_at) as session_duration_seconds,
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
from session_aggregates
