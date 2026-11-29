-- The river gauges the flood-risk marts cover: Environment Agency gauges within the configured
-- distance of central London. Selected by geography, not by river name.
select
    station_id,
    lat,
    lon,
    geom,
    round((st_distance(
        geom,
        st_setsrid(st_makepoint({{ var('london_lon') }}, {{ var('london_lat') }}), 4326)::geography
    ) / 1000)::numeric, 1) as distance_to_london_km
from {{ ref('dim_station') }}
where kind = 'river_gauge'
  and source = 'uk-ea'
  and st_dwithin(
        geom,
        st_setsrid(st_makepoint({{ var('london_lon') }}, {{ var('london_lat') }}), 4326)::geography,
        {{ var('london_radius_km') }} * 1000
  )
