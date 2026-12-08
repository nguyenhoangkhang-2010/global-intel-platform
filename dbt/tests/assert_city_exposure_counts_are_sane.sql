-- hazard_kinds_present counts six kinds of hazard, so it must stay within 0..6, and a count can
-- never be negative. Returns the offending rows.
select city, hazard_kinds_present
from {{ ref('mart_city_exposure') }}
where hazard_kinds_present not between 0 and 6
   or quakes_nearby < 0 or disaster_alerts_nearby < 0 or wildfires_nearby < 0
   or flood_warnings_nearby < 0 or road_disruptions_nearby < 0
