-- every line needs at least two points
select infra_id, count(*) as points
from {{ ref('stg_infra_points') }}
group by infra_id
having count(*) < 2
