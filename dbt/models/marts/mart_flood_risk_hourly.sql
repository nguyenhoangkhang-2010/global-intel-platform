-- The same flood-risk index for every gauge and every hour of the last `hourly_days` days.
--
-- Why it exists: replaying history through the same scoring logic is how the index is evaluated
-- (did risk rise before the warning? before the water peaked?). The scoring macros are shared with
-- mart_flood_risk, so the live number and the replayed number cannot drift apart.
--
-- Differences from the current mart, by necessity: road disruptions are not included (the platform
-- keeps no end time, so they cannot be placed in time), and each warning is the state that was
-- latest AT THAT HOUR, never information from the future.
with hours as (

    select generate_series(
        date_trunc('hour', now()) - interval '{{ var("hourly_days") }} days',
        date_trunc('hour', now()),
        interval '1 hour'
    ) as hour

),

gauges as (

    select g.station_id, n.weather_station_id
    from (select * from {{ ref('int_gauges') }}) g
    left join (select * from {{ ref('int_gauge_nearest_weather') }}) n using (station_id)

),

gauge_hours as (

    select g.station_id, g.weather_station_id, h.hour
    from gauges g
    cross join hours h

),

water as (

    select h.station_id, h.hour, h.max_value as river_level_relative_max
    from (select * from {{ ref('stg_obs_hourly') }}) h
    join gauges g using (station_id)
    where h.metric = 'river_level_relative'
      and h.hour >= date_trunc('hour', now()) - interval '{{ var("hourly_days") }} days'

),

-- 24-hour rolling rainfall per weather cell. A RANGE window over time, so a missing hour shortens
-- the window instead of silently pulling in an older hour; the count says how full it was.
rain as (

    select
        station_id as weather_station_id,
        hour,
        sum(avg_value * n) over w as rain_24h_mm,
        count(*) over w           as rain_hours_with_data
    from {{ ref('stg_obs_hourly') }}
    where metric = 'precipitation'
      and station_id in (select weather_station_id from gauges)
      and hour >= date_trunc('hour', now()) - interval '{{ var("hourly_days") }} days' - interval '23 hours'
    window w as (partition by station_id order by hour range between interval '23 hours' preceding and current row)

),

warning_events as (

    select station_id as area_id, value as level, event_time, geom
    from {{ ref('stg_observations') }}
    where metric = 'flood_warning_level'
      and event_time >= now() - interval '{{ var("hourly_days") }} days' - interval '{{ var("warning_max_age_hours") }} hours'

),

near_areas as (

    select g.station_id as gauge_id, a.area_id
    from (select * from {{ ref('int_gauges') }}) g
    join (select distinct area_id, geom from warning_events) a
      on st_dwithin(g.geom, a.geom, {{ var('warning_radius_km') }} * 1000)

),

-- For each gauge-hour and each nearby area: the latest severity as of the END of that hour,
-- if it is recent enough and an alert or worse.
warning_asof as (

    select gh.station_id, gh.hour, max(w.level) as warning_level
    from gauge_hours gh
    join near_areas na on na.gauge_id = gh.station_id
    cross join lateral (
        select e.level
        from warning_events e
        where e.area_id = na.area_id
          and e.event_time <  gh.hour + interval '1 hour'
          and e.event_time >= gh.hour + interval '1 hour' - interval '{{ var("warning_max_age_hours") }} hours'
        order by e.event_time desc
        limit 1
    ) w
    where w.level >= 2
    group by gh.station_id, gh.hour

),

joined as (

    select
        gh.station_id,
        gh.hour,
        wt.river_level_relative_max,
        r.rain_24h_mm,
        coalesce(r.rain_hours_with_data, 0) as rain_hours_with_data,
        wa.warning_level
    from gauge_hours gh
    left join water        wt on wt.station_id = gh.station_id and wt.hour = gh.hour
    left join rain         r  on r.weather_station_id = gh.weather_station_id and r.hour = gh.hour
    left join warning_asof wa on wa.station_id = gh.station_id and wa.hour = gh.hour

),

pts as (

    select
        *,
        {{ water_points('river_level_relative_max') }}                       as water_pts,
        {{ warning_points('warning_level') }}                                as warning_pts,
        {{ rain_points('rain_24h_mm', 'rain_hours_with_data') }}             as rain_pts
    from joined

)

select
    *,
    water_pts + warning_pts + rain_pts                                       as risk_score,
    {{ risk_level('river_level_relative_max', 'water_pts + warning_pts + rain_pts', 'warning_pts') }} as risk_level
from pts
