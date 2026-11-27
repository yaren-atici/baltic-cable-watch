-- all events in one table, one row per event
with events as (
    select *, 'ais_gap' as event_type from {{ ref('int_ais_gaps') }}
    union all
    select *, 'loitering' as event_type from {{ ref('int_loitering_sessions') }}
    union all
    select *, 'anchor_drag' as event_type from {{ ref('int_anchor_drag_sessions') }}
),

latest as (
    select max(ts) as data_time from {{ ref('stg_positions') }}
),

-- wind at the nearest grid point (1 x 2 degrees) in the hour the event started
with_wind as (
    select
        e.*,
        w.wind_ms,
        w.gust_ms
    from events as e
    left join {{ ref('stg_wind') }} as w
        on w.grid_lat = round(e.lat)
        and w.grid_lon = round((e.lon - 10.5) / 2) * 2 + 10.5
        and w.hour = date_trunc('hour', e.started_at)
)

select
    md5(e.mmsi::varchar || e.event_type || e.started_at::varchar) as event_id,
    e.mmsi,
    v.name as vessel_name,
    v.ship_type_group,
    v.flag_country,
    e.event_type,
    case
        when e.event_type = 'anchor_drag' then 'high'
        -- in a storm ships slow down and wait, so loitering is more normal then
        when e.event_type = 'loitering' and e.min_dist_m < 300
            and coalesce(e.wind_ms, 0) < {{ var('storm_wind_ms') }} then 'high'
        when e.event_type = 'ais_gap' and e.min_dist_m < 5000 then 'high'
        else 'medium'
    end as severity,
    e.started_at,
    e.ended_at,
    round(e.duration_min, 1) as duration_min,
    e.lat,
    e.lon,
    e.infra_id,
    i.name as infra_name,
    i.kind as infra_kind,
    round(e.min_dist_m) as min_dist_m,
    round(e.speed_kn, 1) as speed_kn,
    round(e.wind_ms, 1) as wind_ms,
    round(e.gust_ms, 1) as gust_ms,
    e.wind_ms >= {{ var('storm_wind_ms') }} as is_stormy,
    -- still happening if the last message is from the last 10 minutes
    e.event_type <> 'ais_gap' and e.ended_at >= l.data_time - interval '10 minutes' as is_ongoing
from with_wind as e
cross join latest as l
left join {{ ref('dim_vessel') }} as v on e.mmsi = v.mmsi
left join {{ ref('dim_infrastructure') }} as i on e.infra_id = i.infra_id
