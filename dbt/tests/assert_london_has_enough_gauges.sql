-- A London flood mart with a handful of gauges means the source or the PostGIS filter broke.
-- Fails (returns a row) when fewer than the expected number of gauges are covered.
{{ config(tags=['needs_data']) }}

select count(*) as gauges
from {{ ref('mart_flood_risk') }}
having count(*) < 30
