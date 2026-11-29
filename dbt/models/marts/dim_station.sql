-- Stations that reported recently, with the position of their LATEST reading.
--
-- Position is taken from the latest reading on purpose: Open-Meteo snaps a city to its model grid,
-- and the historical archive and the live forecast use different grids, so one station_id was seen
-- at two locations about 3 km apart. Event-like entities (earthquakes, disasters, road disruptions)
-- are not stations and are left out.
with recent as (

    select distinct on (station_id)
        station_id, source, domain, lat, lon, event_time
    from {{ ref('stg_observations') }}
    where event_time > now() - interval '{{ var("station_active_days") }} days'
      and domain in ('weather', 'air_quality', 'flood')
    order by station_id, event_time desc

),

summary as (

    select
        station_id,
        array_agg(distinct metric order by metric) as metrics,
        count(*)                                   as obs_count
    from {{ ref('stg_observations') }}
    where event_time > now() - interval '{{ var("station_active_days") }} days'
      and domain in ('weather', 'air_quality', 'flood')
    group by station_id

)

select
    r.station_id,
    case
        when r.station_id like 'ea:%' and 'flood_warning_level' = any (s.metrics) then 'flood_warning_area'
        when r.station_id like 'ea:%'   then 'river_gauge'
        when r.station_id like 'usgs:%' then 'river_gauge'
        when r.station_id like 'noaa:%' then 'tide_gauge'
        when r.domain = 'weather'       then 'weather_grid'
        when r.domain = 'air_quality'   then 'air_grid'
        when r.domain = 'flood'         then 'flood_model_grid'
        else 'other'
    end                                                        as kind,
    r.source,
    r.domain,
    r.lat,
    r.lon,
    st_setsrid(st_makepoint(r.lon, r.lat), 4326)::geography    as geom,
    r.event_time                                               as last_seen,
    s.metrics,
    s.obs_count
from recent r
join summary s using (station_id)
