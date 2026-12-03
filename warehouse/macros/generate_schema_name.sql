{#
    By default dbt glues schema names together: a model with +schema: marts
    lands in "staging_marts". We want exactly the schemas created in
    sql/init/01_schemas.sql: staging and marts. So use the custom name as-is.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
