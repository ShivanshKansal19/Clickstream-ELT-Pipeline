{{ config(materialized='view') }}

with sessions as (
    select * from {{ ref('int_user_sessions') }}
),

events as (
    select * from {{ ref('stg_clickstream_events') }}
    where event_type in ('add_to_cart', 'remove_from_cart', 'purchase')
)

select
    s.session_id,
    s.user_id,
    s.session_date,
    s.device_type,
    s.total_cart_adds,
    s.total_cart_removals,
    s.is_converted,
    s.total_order_value,
    case
        when s.total_cart_adds > 0 and not s.is_converted then true
        else false
    end as is_cart_abandoned,
    sum(case when e.event_type = 'add_to_cart' then e.price * e.quantity else 0 end) as gross_cart_value_added
from sessions s
left join events e on s.session_id = e.session_id
where s.total_cart_adds > 0
group by
    s.session_id,
    s.user_id,
    s.session_date,
    s.device_type,
    s.total_cart_adds,
    s.total_cart_removals,
    s.is_converted,
    s.total_order_value
