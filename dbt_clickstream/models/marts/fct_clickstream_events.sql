{{ config(
    materialized='table',
    unique_key='event_id'
) }}

select
    event_id,
    event_timestamp,
    event_date,
    event_type,
    session_id,
    user_id,
    device_type,
    browser,
    country,
    page,
    product_id,
    product_name,
    category,
    price,
    quantity,
    cart_total_items,
    order_id,
    total_amount,
    payment_method,
    session_duration_seconds
from {{ ref('stg_clickstream_events') }}
