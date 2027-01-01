{#
  Scoring rules of the flood-risk index, kept in macros so the current mart and the hourly history
  use exactly the same logic. All thresholds are dbt vars (dbt_project.yml).

  water_points   position of the river inside its own normal range. 1.0 = top of the typical range.
  warning_points official Environment Agency warning near the gauge. Input is the platform's scale:
                 1 no longer in force, 2 alert, 3 warning, 4 severe warning.
  rain_points    24 h rainfall at the nearest weather cell, but only if enough of the 24 hours were
                 actually observed; otherwise it contributes nothing (and the mart says so).
#}

{% macro water_points(rel) -%}
case
    when {{ rel }} >= {{ var('rel_high') }}         then 3
    when {{ rel }} >= {{ var('rel_elevated') }}     then 2
    when {{ rel }} >= {{ var('rel_above_normal') }} then 1
    else 0
end
{%- endmacro %}

{% macro warning_points(level) -%}
case
    when {{ level }} >= 4 then 4
    when {{ level }} = 3  then 3
    when {{ level }} = 2  then 1
    else 0
end
{%- endmacro %}

{% macro rain_points(mm, hours_with_data) -%}
case
    when coalesce({{ hours_with_data }}, 0) < {{ var('min_rain_hours') }} then 0
    when {{ mm }} >= {{ var('rain_high_mm') }}     then 3
    when {{ mm }} >= {{ var('rain_elevated_mm') }} then 2
    when {{ mm }} >= {{ var('rain_watch_mm') }}    then 1
    else 0
end
{%- endmacro %}

{# A severe official warning is enough on its own to call the risk high. #}
{% macro risk_level(rel, score, warning_pts) -%}
case
    when {{ rel }} is null                                       then 'no_data'
    when {{ score }} >= {{ var('score_high') }} or {{ warning_pts }} >= 3 then 'high'
    when {{ score }} >= {{ var('score_elevated') }}              then 'elevated'
    when {{ score }} >= {{ var('score_watch') }}                 then 'watch'
    else 'normal'
end
{%- endmacro %}
