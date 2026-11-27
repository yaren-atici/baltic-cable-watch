select * from {{ ref('fct_events') }}
where duration_min <= 0 or ended_at < started_at
