{#
  US EPA Air Quality Index categories. The boundaries are the official ones (0-50, 51-100, ...);
  tests/assert_aqi_categories_match_epa_boundaries.sql checks every edge.
#}
{% macro aqi_category(aqi) -%}
case
    when {{ aqi }} is null then null
    when {{ aqi }} <= 50   then 'good'
    when {{ aqi }} <= 100  then 'moderate'
    when {{ aqi }} <= 150  then 'unhealthy_sensitive'
    when {{ aqi }} <= 200  then 'unhealthy'
    when {{ aqi }} <= 300  then 'very_unhealthy'
    else 'hazardous'
end
{%- endmacro %}
