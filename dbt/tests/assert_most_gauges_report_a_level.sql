-- If most gauges have no reading in the last 24 hours the pipeline is down, not the rivers.
-- no_data is a legitimate state for a few gauges (sensors do go quiet), a majority is not.
{{ config(tags=['needs_data']) }}

select
    count(*) filter (where risk_level = 'no_data') as no_data_gauges,
    count(*)                                        as gauges
from {{ ref('mart_flood_risk') }}
having count(*) filter (where risk_level = 'no_data') > count(*) * 0.5
