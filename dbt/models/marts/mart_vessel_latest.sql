-- where every vessel is right now, and is it "dark" (moving, then silent for 60+ min)
with latest_position as (
    select *
    from {{ ref('int_positions_enriched') }}
    qualify row_number() over (partition by mmsi order by ts desc) = 1
),

data_time as (
    select max(ts) as data_time from {{ ref('stg_positions') }}
),

-- vessels per area in the last 30 minutes, if nobody is sending there it is a coverage problem
recent_area as (
    select floor(lat * 2)::int as area_y, floor(lon)::int as area_x, count(distinct mmsi) as vessels
    from {{ ref('stg_positions') }}
    where ts >= (select max(ts) from {{ ref('stg_positions') }}) - interval '30 minutes'
    group by all
),

event_counts as (
    select mmsi, count(*) as events, max(severity = 'high')::int as has_high
    from {{ ref('fct_events') }}
    group by mmsi
)

select
    p.mmsi,
    v.name,
    v.ship_type_group,
    v.flag_country,
    v.length_m,
    p.ts as last_seen,
    p.lat,
    p.lon,
    p.sog,
    p.cog,
    p.nav_status,
    round(date_diff('second', p.ts, d.data_time) / 60.0, 1) as minutes_since_seen,
    date_diff('second', p.ts, d.data_time) / 60.0 >= {{ var('gap_min_minutes') }}
        and coalesce(p.sog, 0) >= 2
        and not p.near_port
        and not {{ in_exit_zone('p.lat', 'p.lon') }}
        and coalesce(ra.vessels, 0) >= {{ var('coverage_min_vessels') }} as is_dark,
    round(p.dist_m) as dist_to_infra_m,
    p.infra_id as nearest_infra_id,
    coalesce(e.events, 0) as events,
    coalesce(e.has_high, 0) = 1 as has_high_alert
from latest_position as p
cross join data_time as d
left join {{ ref('dim_vessel') }} as v on p.mmsi = v.mmsi
left join event_counts as e on p.mmsi = e.mmsi
left join recent_area as ra on floor(p.lat * 2)::int = ra.area_y and floor(p.lon)::int = ra.area_x
-- vessels silent for more than 6 hours probably left the area
where date_diff('second', p.ts, d.data_time) <= 6 * 3600
