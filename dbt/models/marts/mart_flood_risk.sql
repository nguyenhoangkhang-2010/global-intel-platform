-- CURRENT flood risk for every river gauge around London: the one table a dashboard or an alert
-- rule needs. It joins five sources in time and space:
--   Environment Agency gauges (real sensors)  +  Environment Agency warnings (official)
--   Open-Meteo rainfall (model)               +  Transport for London disruptions (roads)
-- Refresh by re-running dbt; it reflects the data as of `computed_at`.
select
    s.station_id,
    s.lat,
    s.lon,
    g.geom,
    s.distance_to_london_km,

    -- water
    reading_time,
    round((extract(epoch from now() - reading_time) / 60)::numeric)       as minutes_since_reading,
    coalesce(now() - reading_time > interval '{{ var("stale_after_hours") }} hours', true) as is_stale,
    round(river_level_relative::numeric, 3)                               as river_level_relative,
    round(rel_max_24h::numeric, 3)                                        as rel_max_24h,
    round(rel_change_3h::numeric, 3)                                      as rel_change_3h,

    -- rain
    weather_station_id,
    weather_distance_km,
    round(rain_24h_mm::numeric, 2)                                        as rain_24h_mm,
    rain_hours_with_data,
    rain_hours_with_data >= {{ var('min_rain_hours') }}                   as rain_data_ok,

    -- official warnings
    warning_level,
    warning_areas,
    nearest_warning_km,

    -- roads
    roads_disrupted,
    severe_roads,

    -- index
    water_pts,
    warning_pts,
    rain_pts,
    risk_score,
    risk_level,
    drivers,
    now() as computed_at
from (select * from {{ ref('int_risk_scoring') }}) s
join (select * from {{ ref('int_gauges') }}) g using (station_id)
