-- the incremental model must never keep a position twice
select mmsi, ts, count(*) as n
from {{ ref('int_position_distances') }}
group by mmsi, ts
having count(*) > 1
