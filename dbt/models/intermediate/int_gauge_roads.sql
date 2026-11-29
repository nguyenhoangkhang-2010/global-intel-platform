-- Road disruptions (Transport for London) close to each gauge: the traffic and infrastructure
-- exposure of a flood. This is where the sources meet in space: sensor, official warning and road.
--
-- Limitation: the platform keeps a disruption's latest update, not its planned end, so "current"
-- means "updated within road_max_age_hours". A disruption that was resolved quietly still counts
-- until it ages out.
with latest as (

    select distinct on (station_id)
        station_id as disruption_id,
        value      as severity,   -- 1 minimal, 2 moderate, 3 serious, 4 severe
        event_time,
        geom
    from {{ ref('stg_observations') }}
    where source = 'tfl'
      and metric = 'road_disruption_severity'
      and event_time > now() - interval '{{ var("road_max_age_hours") }} hours'
    order by station_id, event_time desc

)

select
    g.station_id,
    count(*)                                  as roads_disrupted,
    count(*) filter (where d.severity >= 3)   as severe_roads
from (select * from {{ ref('int_gauges') }}) g
join latest d
  on st_dwithin(g.geom, d.geom, {{ var('road_radius_m') }})
group by g.station_id
