-- Latest relative river level per gauge, plus how it moved over the last day.
-- Relative level: 0 = bottom of the station's typical range, 1 = top of it, above 1 = abnormally high.
with readings as (

    select o.station_id, o.value, o.event_time
    from (select * from {{ ref('stg_observations') }}) o
    join (select * from {{ ref('int_gauges') }}) g using (station_id)
    where o.metric = 'river_level_relative'
      and o.event_time > now() - interval '24 hours'

),

latest as (

    select
        station_id,
        max(event_time)                                       as reading_time,
        (array_agg(value order by event_time desc))[1]        as river_level_relative,
        max(value)                                            as rel_max_24h
    from readings
    group by station_id

)

select
    l.station_id,
    l.reading_time,
    l.river_level_relative,
    l.rel_max_24h,
    -- the reading closest to (but not after) three hours before the latest one
    l.river_level_relative - (
        select r.value
        from readings r
        where r.station_id = l.station_id
          and r.event_time <= l.reading_time - interval '3 hours'
        order by r.event_time desc
        limit 1
    )                                                         as rel_change_3h
from latest l
