{# Whole days from start_date to end_date, per adapter. #}
{% macro date_diff_days(start_date, end_date) %}
  {%- if target.type == 'snowflake' -%}
    datediff(day, {{ start_date }}, {{ end_date }})
  {%- elif target.type in ['databricks', 'spark'] -%}
    datediff({{ end_date }}, {{ start_date }})
  {%- else -%}
    cast(julianday({{ end_date }}) - julianday({{ start_date }}) as integer)
  {%- endif -%}
{% endmacro %}
