-- how much traffic passes over each cable/pipeline in the last 24h
with recent as (
    select *
    from {{ ref('int_positions_enriched') }}
    where ts >= (select max(ts) from {{ ref('stg_positions') }}) - interval '24 hours'
        and dist_m < 1000
),

traffic as (
    select
        infra_id,
        count(distinct mmsi) as vessels_24h,
        count(distinct mmsi) filter (where sog < {{ var('loiter_max_speed_kn') }} and not near_port) as slow_vessels_24h
    from recent
    group by infra_id
),

events as (
    select infra_id, count(*) as events, count(*) filter (where severity = 'high') as high_events, max(started_at) as last_event_at
    from {{ ref('fct_events') }}
    group by infra_id
)

select
    i.infra_id,
    i.name,
    i.kind,
    i.length_km,
    coalesce(t.vessels_24h, 0) as vessels_24h,
    coalesce(t.slow_vessels_24h, 0) as slow_vessels_24h,
    coalesce(e.events, 0) as events,
    coalesce(e.high_events, 0) as high_events,
    e.last_event_at
from {{ ref('dim_infrastructure') }} as i
left join traffic as t on i.infra_id = t.infra_id
left join events as e on i.infra_id = e.infra_id
