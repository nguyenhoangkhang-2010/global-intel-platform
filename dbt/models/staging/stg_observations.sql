-- 1:1 with the serving table, explicit columns only. Every other model reads through here.
select
    obs_id,
    source,
    domain,
    station_id,
    metric,
    value,
    unit,
    event_time,
    lat,
    lon,
    geom,
    ingest_time,
    processed_at
from {{ source('gip', 'observations') }}
