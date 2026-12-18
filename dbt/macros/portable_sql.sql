{#
  The few places where DuckDB and Snowflake SQL differ. DuckDB keeps the exact SQL
  the project always ran (default__); Snowflake gets its own spelling (snowflake__).
  snowflake/README.md shows the run that checked both give the same rows.
#}

{% macro parse_yyyymmdd(column) -%}
  {{ return(adapter.dispatch('parse_yyyymmdd')(column)) }}
{%- endmacro %}
{% macro default__parse_yyyymmdd(column) -%}
  cast(strptime({{ column }}, '%Y%m%d') as date)
{%- endmacro %}
{% macro snowflake__parse_yyyymmdd(column) -%}
  to_date({{ column }}, 'YYYYMMDD')
{%- endmacro %}

{% macro try_parse_yyyymmdd(column) -%}
  {{ return(adapter.dispatch('try_parse_yyyymmdd')(column)) }}
{%- endmacro %}
{% macro default__try_parse_yyyymmdd(column) -%}
  try_cast(strptime({{ column }}, '%Y%m%d') as date)
{%- endmacro %}
{% macro snowflake__try_parse_yyyymmdd(column) -%}
  try_to_date({{ column }}, 'YYYYMMDD')
{%- endmacro %}

{% macro log10(expression) -%}
  {{ return(adapter.dispatch('log10')(expression)) }}
{%- endmacro %}
{% macro default__log10(expression) -%}
  log10({{ expression }})
{%- endmacro %}
{% macro snowflake__log10(expression) -%}
  log(10, {{ expression }})
{%- endmacro %}

{# count(column) filter (where condition); Snowflake has no FILTER clause. #}
{% macro count_where(condition, column='*') -%}
  {{ return(adapter.dispatch('count_where')(condition, column)) }}
{%- endmacro %}
{% macro default__count_where(condition, column) -%}
  count({{ column }}) filter (where {{ condition }})
{%- endmacro %}
{% macro snowflake__count_where(condition, column) -%}
  {%- if column == '*' -%}
    count_if({{ condition }})
  {%- else -%}
    count_if({{ column }} is not null and ({{ condition }}))
  {%- endif -%}
{%- endmacro %}
