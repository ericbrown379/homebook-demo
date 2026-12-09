{#
  Default dbt behavior prefixes custom schemas with the target schema
  (e.g. main_staging). Override so staging/intermediate/marts/seeds are
  the actual schema names, matching the dimensional model doc exactly.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
