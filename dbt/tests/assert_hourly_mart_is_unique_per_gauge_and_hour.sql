select station_id, hour, count(*) as n
from {{ ref('mart_flood_risk_hourly') }}
group by station_id, hour
having count(*) > 1
