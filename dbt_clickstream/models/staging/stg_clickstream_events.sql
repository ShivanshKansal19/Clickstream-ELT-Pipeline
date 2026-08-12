{{ config(materialized='view') }}

with raw_events as (
    select
        event_id,
        cast(timestamp as timestamp) as event_timestamp,
        date(cast(timestamp as timestamp)) as event_date,
        lower(event_type) as event_type,
        session_id,
        user_id,
        lower(device_type) as device_type,
        browser,
        country,
        city,
        ip_address,
        user_agent,
        lower(page) as page,
        url,
        referrer,
        product_id,
        product_name,
        category,
        coalesce(price, 0.0) as price,
        coalesce(quantity, 0) as quantity,
        coalesce(cart_total_items, 0) as cart_total_items,
        order_id,
        coalesce(total_amount, 0.0) as total_amount,
        payment_method,
        coalesce(session_duration_seconds, 0) as session_duration_seconds,
        ingestion_time,
        row_number() over (
            partition by event_id 
            order by ingestion_time desc
        ) as dedupe_row_num
    from {{ source('raw', 'raw_clickstream_events') }}
    where event_id is not null
)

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
    city,
    ip_address,
    user_agent,
    page,
    url,
    referrer,
    product_id,
    product_name,
    category,
    price,
    quantity,
    cart_total_items,
    order_id,
    total_amount,
    payment_method,
    session_duration_seconds,
    ingestion_time
from raw_events
where dedupe_row_num = 1
