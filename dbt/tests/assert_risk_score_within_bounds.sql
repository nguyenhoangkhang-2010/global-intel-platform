-- The index is the sum of three capped parts (3 + 4 + 3), so it can never leave 0..10.
-- Returns the offending rows; the test passes when there are none.
select 'mart_flood_risk' as model, station_id, null::timestamptz as hour, risk_score
from {{ ref('mart_flood_risk') }}
where risk_score < 0 or risk_score > 10

union all

select 'mart_flood_risk_hourly', station_id, hour, risk_score
from {{ ref('mart_flood_risk_hourly') }}
where risk_score < 0 or risk_score > 10
