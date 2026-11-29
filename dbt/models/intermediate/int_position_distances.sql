-- distance from each position to the nearest cable/pipeline and if it is in a port
-- this is the slow join, so it is incremental: every run only adds the new positions
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['mmsi', 'ts'],
        post_hook="delete from {{ this }} where ts < (select max(ts) from {{ this }}) - interval '{{ var(\"lookback_hours\") }} hours'"
    )
}}

with positions as (
    select
        mmsi,
        ts,
        lat,
        lon,
        floor(lat * 50)::int as cell_y,
        floor(lon * 25)::int as cell_x
    from {{ ref('stg_positions') }}
    {% if is_incremental() %}
    -- silver keeps late messages for 2 hours (watermark), so those hours are done again
    where ts > (select max(ts) from {{ this }}) - interval '2 hours'
    {% endif %}
),

nearest_infra as (
    select
        p.mmsi,
        p.ts,
        min({{ haversine_m('p.lat', 'p.lon', 'c.lat', 'c.lon') }}) as dist_m,
        arg_min(c.infra_id, {{ haversine_m('p.lat', 'p.lon', 'c.lat', 'c.lon') }}) as infra_id
    from positions as p
    inner join {{ ref('int_infra_cells') }} as c
        on p.cell_y = c.cell_y and p.cell_x = c.cell_x
    group by p.mmsi, p.ts
),

in_port as (
    select distinct p.mmsi, p.ts
    from positions as p
    inner join {{ ref('int_port_cells') }} as c
        on p.cell_y = c.cell_y and p.cell_x = c.cell_x
    where {{ haversine_m('p.lat', 'p.lon', 'c.lat', 'c.lon') }} < {{ var('port_radius_m') }}
)

select
    p.mmsi,
    p.ts,
    n.infra_id,
    n.dist_m,
    ip.mmsi is not null as near_port
from positions as p
left join nearest_infra as n on p.mmsi = n.mmsi and p.ts = n.ts
left join in_port as ip on p.mmsi = ip.mmsi and p.ts = ip.ts
