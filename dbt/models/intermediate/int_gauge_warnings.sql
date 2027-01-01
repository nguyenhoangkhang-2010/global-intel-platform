-- Official Environment Agency warnings that are in force near each gauge.
--
-- A warning is a stream of severity changes per flood area. The latest state of an area counts as
-- "in force" if it is an alert or worse (platform scale: 2 alert, 3 warning, 4 severe) and was
-- updated recently. The recency limit stands in for an expiry that the feed does not publish.
with latest as (

    select distinct on (station_id)
        station_id as area_id,
        value      as level,
        event_time,
        geom
    from {{ ref('stg_observations') }}
    where metric = 'flood_warning_level'
      and event_time > now() - interval '30 days'
    order by station_id, event_time desc

),

in_force as (

    select *
    from latest
    where level >= 2
      and event_time > now() - interval '{{ var("warning_max_age_hours") }} hours'

)

select
    g.station_id,
    max(a.level)                                                      as warning_level,
    count(*)                                                          as warning_areas,
    round((min(st_distance(g.geom, a.geom)) / 1000)::numeric, 1)      as nearest_warning_km
from (select * from {{ ref('int_gauges') }}) g
join in_force a
  on st_dwithin(g.geom, a.geom, {{ var('warning_radius_km') }} * 1000)
group by g.station_id
