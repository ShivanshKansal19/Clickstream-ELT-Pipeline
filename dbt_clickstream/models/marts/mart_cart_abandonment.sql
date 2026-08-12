{{ config(
    materialized='table'
) }}

with cart_sessions as (
    select * from {{ ref('int_cart_events') }}
)

select
    session_date,
    device_type,
    count(distinct session_id) as total_cart_sessions,
    count(distinct case when is_cart_abandoned then session_id end) as abandoned_cart_sessions,
    count(distinct case when is_converted then session_id end) as purchased_cart_sessions,
    
    -- Cart Abandonment Rate %
    round(
        (count(distinct case when is_cart_abandoned then session_id end) * 100.0) /
        nullif(count(distinct session_id), 0), 2
    ) as cart_abandonment_rate_pct,
    
    -- Lost Revenue Opportunity
    sum(case when is_cart_abandoned then gross_cart_value_added else 0 end) as potential_lost_cart_revenue,
    sum(total_order_value) as realized_purchased_revenue
from cart_sessions
group by
    session_date,
    device_type
