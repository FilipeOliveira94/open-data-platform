{% test gold_boundary_keys(model, column_name) %}
{# BioGuardia Gold boundary on values (ODP-103): a key column such as a
   finding's business_key may hold a source key as JSON. Fails with one row per
   value that has a JSON key the var bioguardia_gold_boundary forbids, for
   example {"patrol_id": ...}. Returns no value, only a marker per row. #}
{%- set boundary = var('bioguardia_gold_boundary') -%}
{%- set alternatives = [] -%}
{%- for n in boundary['names'] -%}
  {%- do alternatives.append('"' ~ (n | lower) ~ '"') -%}
{%- endfor -%}
{#- A pattern (^|_)x$ on a column name becomes "([a-z0-9_]*_)?x" on a JSON key. -#}
{%- for p in boundary['patterns'] -%}
  {%- do alternatives.append('"' ~ p.replace('(^|_)', '([a-z0-9_]*_)?').replace('$', '') ~ '"') -%}
{%- endfor %}
select 1 as forbidden_key
from {{ model }}
where regexp_like(lower({{ column_name }}), '({{ alternatives | join("|") }})\s*:')
{% endtest %}
