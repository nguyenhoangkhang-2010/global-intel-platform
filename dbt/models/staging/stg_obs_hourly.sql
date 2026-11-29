select
    bucket as hour,
    station_id,
    metric,
    avg_value,
    min_value,
    max_value,
    n
from {{ source('gip', 'obs_hourly') }}
