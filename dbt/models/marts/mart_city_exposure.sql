-- How exposed each monitored city is, right now, to every hazard the platform watches.
-- This is the cross-domain view: air, earthquakes, official disaster alerts, wildfires, flood
-- warnings and road disruptions, joined to each city by distance (PostGIS), not by name.
--
-- It counts hazards NEAR a city; it does not say a city is harmed. A magnitude 5 earthquake 280 km
-- away and a Red cyclone alert 450 km away are both "nearby" here, which is the point of a
-- screening table. Radii and windows are dbt vars (dbt_project.yml).
--
-- Sources can be stale: EONET stopped updating on 2026-11-28 while this was being built, so its
-- wildfire count falls to zero. Check the freshness panel before reading a zero as "none".
with cities as (

    select station_id as city, lat, lon, geom
    from (select * from {{ ref('dim_station') }}) s
    where kind = 'city_grid'

),

aqi as (

    select distinct on (station_id) station_id as city, value as aqi, event_time as aqi_time
    from (select * from {{ ref('stg_observations') }}) o
    where metric = 'aqi_us'
      and event_time > now() - interval '6 hours'
    order by station_id, event_time desc

),

quakes as (

    select distinct on (station_id) station_id, value as magnitude, geom
    from (select * from {{ ref('stg_observations') }}) o
    where source = 'usgs'
      and metric = 'quake_magnitude'
      and value >= {{ var('exposure_min_quake_magnitude') }}
      and event_time > now() - interval '{{ var("exposure_window_days") }} days'
    order by station_id, event_time desc

),

-- GDACS: the latest alert level of each event; Orange (2) and Red (3) count.
disasters as (

    select * from (
        select distinct on (station_id) station_id, value as level, geom
        from (select * from {{ ref('stg_observations') }}) o
        where source = 'gdacs'
          and metric = 'disaster_alert_level'
          and event_time > now() - interval '{{ var("exposure_window_days") }} days'
        order by station_id, event_time desc
    ) latest
    where level >= 2

),

wildfires as (

    select distinct on (station_id) station_id, geom
    from (select * from {{ ref('stg_observations') }}) o
    where metric = 'wildfire_area'
      and event_time > now() - interval '{{ var("exposure_window_days") }} days'
    order by station_id, event_time desc

),

flood_warnings as (

    select * from (
        select distinct on (station_id) station_id, value as level, geom
        from (select * from {{ ref('stg_observations') }}) o
        where metric = 'flood_warning_level'
          and event_time > now() - interval '{{ var("warning_max_age_hours") }} hours'
        order by station_id, event_time desc
    ) latest
    where level >= 2

),

roads as (

    select distinct on (station_id) station_id, value as severity, geom
    from (select * from {{ ref('stg_observations') }}) o
    where source = 'tfl'
      and metric = 'road_disruption_severity'
      and event_time > now() - interval '{{ var("road_max_age_hours") }} hours'
    order by station_id, event_time desc

),

counted as (

    select
        c.*,
        a.aqi,
        a.aqi_time,
        (select count(*) from quakes q
          where st_dwithin(c.geom, q.geom, {{ var('exposure_quake_radius_km') }} * 1000))        as quakes_nearby,
        (select max(q.magnitude) from quakes q
          where st_dwithin(c.geom, q.geom, {{ var('exposure_quake_radius_km') }} * 1000))        as max_quake_magnitude,
        (select count(*) from disasters d
          where st_dwithin(c.geom, d.geom, {{ var('exposure_disaster_radius_km') }} * 1000))     as disaster_alerts_nearby,
        (select max(d.level) from disasters d
          where st_dwithin(c.geom, d.geom, {{ var('exposure_disaster_radius_km') }} * 1000))     as worst_disaster_level,
        (select count(*) from wildfires w
          where st_dwithin(c.geom, w.geom, {{ var('exposure_wildfire_radius_km') }} * 1000))     as wildfires_nearby,
        (select count(*) from flood_warnings f
          where st_dwithin(c.geom, f.geom, {{ var('exposure_warning_radius_km') }} * 1000))      as flood_warnings_nearby,
        (select count(*) from roads r
          where st_dwithin(c.geom, r.geom, {{ var('exposure_road_radius_m') }}))                 as road_disruptions_nearby
    from cities c
    left join aqi a using (city)

)

select
    city,
    lat,
    lon,
    geom,
    aqi,
    {{ aqi_category('aqi') }}                                  as aqi_category,
    aqi_time,
    quakes_nearby,
    max_quake_magnitude,
    disaster_alerts_nearby,
    worst_disaster_level,
    wildfires_nearby,
    flood_warnings_nearby,
    road_disruptions_nearby,
    -- how many of the six hazard kinds are present near the city
    coalesce((aqi >= 151)::int, 0)
      + (quakes_nearby > 0)::int
      + (disaster_alerts_nearby > 0)::int
      + (wildfires_nearby > 0)::int
      + (flood_warnings_nearby > 0)::int
      + (road_disruptions_nearby > 0)::int                     as hazard_kinds_present,
    now()                                                      as computed_at
from counted
