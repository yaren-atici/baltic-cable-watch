-- loitering and anchor drag inside a port is normal, it should never be an event
select e.*
from {{ ref('fct_events') }} as e
inner join {{ ref('stg_ports') }} as p
    on {{ haversine_m('e.lat', 'e.lon', 'p.lat', 'p.lon') }} < 1000
where e.event_type in ('loitering', 'anchor_drag')
