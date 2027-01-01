-- One row per gauge with every signal that feeds the risk index, before any scoring.
-- Deliberately no geometry column here: a PostGIS type cannot be mocked in unit tests of the
-- scoring model downstream. The mart joins the geometry back at the end.
select
    g.station_id,
    g.lat,
    g.lon,
    g.distance_to_london_km,

    l.reading_time,
    l.river_level_relative,
    l.rel_max_24h,
    l.rel_change_3h,

    r.weather_station_id,
    r.weather_distance_km,
    r.rain_24h_mm,
    coalesce(r.rain_hours_with_data, 0)  as rain_hours_with_data,

    w.warning_level,
    coalesce(w.warning_areas, 0)         as warning_areas,
    w.nearest_warning_km,

    coalesce(rd.roads_disrupted, 0)      as roads_disrupted,
    coalesce(rd.severe_roads, 0)         as severe_roads
from (select * from {{ ref('int_gauges') }}) g
left join (select * from {{ ref('int_gauge_latest') }})   l  using (station_id)
left join (select * from {{ ref('int_gauge_rain') }})     r  using (station_id)
left join (select * from {{ ref('int_gauge_warnings') }}) w  using (station_id)
left join (select * from {{ ref('int_gauge_roads') }})    rd using (station_id)
