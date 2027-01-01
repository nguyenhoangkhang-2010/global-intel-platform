-- The weather grid cell closest to each gauge (within the configured radius). A gauge with no
-- weather cell nearby keeps a row with nulls, so it is reported rather than silently dropped.
select
    g.station_id,
    w.weather_station_id,
    w.distance_km
from (select * from {{ ref('int_gauges') }}) g
left join lateral (
    select
        s.station_id                                         as weather_station_id,
        round((st_distance(g.geom, s.geom) / 1000)::numeric, 1) as distance_km
    from (select * from {{ ref('dim_station') }}) s
    where s.kind = 'city_grid'
      and 'precipitation' = any (s.metrics)
      and st_dwithin(g.geom, s.geom, {{ var('weather_radius_km') }} * 1000)
    order by st_distance(g.geom, s.geom)
    limit 1
) w on true
