-- every position + distance to the nearest cable/pipeline + is it in a port + the previous message
with positions as (
    select
        *,
        floor(lat * 50)::int as cell_y,
        floor(lon * 25)::int as cell_x
    from {{ ref('stg_positions') }}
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
),

joined as (
    select
        p.mmsi,
        p.ts,
        p.lat,
        p.lon,
        p.sog,
        p.cog,
        p.nav_status,
        p.message_type,
        n.infra_id,
        n.dist_m,
        ip.mmsi is not null as near_port
    from positions as p
    left join nearest_infra as n on p.mmsi = n.mmsi and p.ts = n.ts
    left join in_port as ip on p.mmsi = ip.mmsi and p.ts = ip.ts
)

select
    *,
    lag(ts) over w as prev_ts,
    lag(lat) over w as prev_lat,
    lag(lon) over w as prev_lon,
    lag(sog) over w as prev_sog,
    lag(dist_m) over w as prev_dist_m,
    lag(infra_id) over w as prev_infra_id,
    lag(near_port) over w as prev_near_port,
    date_diff('second', lag(ts) over w, ts) / 60.0 as gap_min
from joined
window w as (partition by mmsi order by ts)
