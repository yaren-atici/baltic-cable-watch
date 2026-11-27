-- latest static info for each vessel (spark already merges it to one row per mmsi)
with source as (
    select * from {{ source('silver', 'vessels') }}
)

select
    mmsi,
    nullif(name, '') as name,
    nullif(call_sign, '') as call_sign,
    imo,
    ship_type,
    length_m,
    draught_m,
    nullif(destination, '') as destination,
    ts::timestamp as updated_at
from source
