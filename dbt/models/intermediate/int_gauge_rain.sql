-- Rainfall over the last 24 hours at each gauge's nearest weather cell.
--
-- rain_hours_with_data says how many of those 24 hours were actually observed. Live precipitation
-- only exists while the connector is running, so a gap lowers it. The scoring ignores rainfall
-- unless enough hours are present (var min_rain_hours), instead of scoring a sum that is too low.
-- avg_value * n is the sum of the samples in an hour: one value per hour from the archive, four
-- 15-minute values from the live feed.
select
    n.station_id,
    n.weather_station_id,
    n.distance_km                          as weather_distance_km,
    sum(h.avg_value * h.n)                 as rain_24h_mm,
    count(distinct h.hour)                 as rain_hours_with_data
from (select * from {{ ref('int_gauge_nearest_weather') }}) n
join (select * from {{ ref('stg_obs_hourly') }}) h
  on h.station_id = n.weather_station_id
 and h.metric = 'precipitation'
 and h.hour >= date_trunc('hour', now()) - interval '23 hours'
group by n.station_id, n.weather_station_id, n.distance_km
