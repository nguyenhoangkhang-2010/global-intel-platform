-- The flood-risk index. A transparent additive score, not a trained model: each signal contributes
-- points (macros/risk.sql), the points add up, and `drivers` says which signals did.
--   score = water points (0-3) + warning points (0-4) + rain points (0-3)   ->  0 to 10
with pts as (

    select
        c.*,
        {{ water_points('c.river_level_relative') }}                          as water_pts,
        {{ warning_points('c.warning_level') }}                               as warning_pts,
        {{ rain_points('c.rain_24h_mm', 'c.rain_hours_with_data') }}          as rain_pts
    from (select * from {{ ref('int_gauge_components') }}) c

),

scored as (

    select *, water_pts + warning_pts + rain_pts as risk_score
    from pts

)

select
    *,
    {{ risk_level('river_level_relative', 'risk_score', 'warning_pts') }}     as risk_level,
    coalesce(nullif(concat_ws('; ',
        case when water_pts > 0   then 'river at ' || round(river_level_relative::numeric, 2) || 'x its typical top' end,
        case when warning_pts > 0 then 'EA warning level ' || warning_level end,
        case when rain_pts > 0    then 'rain ' || round(rain_24h_mm::numeric, 1) || ' mm in 24 h' end
    ), ''), 'none')                                                           as drivers
from scored
