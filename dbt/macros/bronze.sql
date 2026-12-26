{% macro bronze(conjunto) -%}
read_parquet('{{ env_var("EC_BRONZE", "../data/bronze") }}/{{ conjunto }}/*.parquet', union_by_name = true)
{%- endmacro %}

{# Semana par ou ímpar, contada em dias corridos. week() recomeça todo janeiro e
   juntaria duas semanas seguidas na mesma dobra na virada do ano. #}
{% macro dobra(coluna) -%}
((date_diff('day', date '2021-01-04', {{ coluna }}::date) // 7) % 2)::tinyint
{%- endmacro %}
