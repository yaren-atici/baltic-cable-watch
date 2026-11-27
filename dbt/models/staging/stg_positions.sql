-- positions from the last N hours (relative to the newest message, so old demo data works too)
with source as (
    select * from {{ source('silver', 'positions') }}
)

select
    mmsi,
    ts::timestamp as ts,
    lat,
    lon,
    sog,
    cog,
    heading,
    nav_status,
    message_type
from source
where ts >= (select max(ts) from source) - interval '{{ var("lookback_hours") }} hours'
