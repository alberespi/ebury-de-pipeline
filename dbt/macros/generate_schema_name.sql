-- Override dbt's default schema naming to use exact schema names (staging, marts)
-- instead of the default pattern: <target_schema>_<custom_schema>
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
