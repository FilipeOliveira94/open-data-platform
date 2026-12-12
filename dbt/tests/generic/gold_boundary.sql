{% test gold_boundary(model) %}
{# BioGuardia Gold boundary (ODP-103, docs/BIOGUARDIA.md): fails with one row
   per column of the built table that the var bioguardia_gold_boundary
   forbids. Reads information_schema, so it sees the real table, not the YAML.
   Returns column names only. #}
{%- set boundary = var('bioguardia_gold_boundary') -%}
select lower(column_name) as column_name
from {{ model.database }}.information_schema.columns
where lower(table_schema) = lower('{{ model.schema }}')
  and lower(table_name) = lower('{{ model.identifier }}')
  and (
    lower(column_name) in ({% for n in boundary['names'] %}'{{ n | lower }}'{% if not loop.last %}, {% endif %}{% endfor %})
    {%- for p in boundary['patterns'] %}
    or regexp_like(lower(column_name), '{{ p }}')
    {%- endfor %}
  )
{% endtest %}
