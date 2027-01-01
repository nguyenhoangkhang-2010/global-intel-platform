-- A reading stamped later than now (plus clock slack) means a timestamp bug upstream.
-- Needs real data, so CI (which builds against an empty database) excludes the needs_data tag.
{{ config(tags=['needs_data']) }}

select station_id, reading_time
from {{ ref('mart_flood_risk') }}
where reading_time > now() + interval '5 minutes'
