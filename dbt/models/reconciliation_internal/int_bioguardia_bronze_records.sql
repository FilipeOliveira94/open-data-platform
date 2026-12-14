{{ config(materialized='ephemeral') }}
-- Bronze has no dbt selection of its own: the R1 models that inline this
-- view are selected when a drop's manifest reaches Silver (ODP-147).
-- depends_on: {{ source('silver', 'bioguardia_ops__export_manifest') }}
-- depends_on: {{ source('silver', 'bioguardia_finance__export_manifest') }}

-- Every Bronze record of the BioGuardia export tables (ODP-101, R1), one
-- branch per table of var bioguardia_export_tables. Not a Gold table, and
-- outside the bioguardia_* folders because it is not one: the R1 models read
-- it with a filter on execution_id, which Trino pushes into each branch.
-- Values stay text here; the R1 models parse them, so their unit tests
-- cover the parsing. key_json holds the key as text; only the duplicate-key
-- model stores it, and never for a `record_key` table (Gold boundary).
-- measures: 'rows' -> '1' and each control-total column -> its text.
{% for t in bioguardia_export_tables() %}
select
  '{{ t["source"] }}' as source_id,
  '{{ t["table"] }}' as table_name,
  '{{ t["change"] }}' as change_type,
  b.execution_id,
  b.dt,
  b.raw_object_key,
  cast(b.record_index as bigint) as record_index,
  {{ bioguardia_key_json(t['key'], 'b') }} as key_json,
  ({% for c in t['key'] %}b.{{ adapter.quote(c) }} is null{% if not loop.last %} or {% endif %}{% endfor %}) as key_is_null,
  {% if t['change'] == 'change' -%}
  b.updated_at
  {%- else -%}
  cast(null as varchar)
  {%- endif %} as updated_at_text,
  map(
    array['rows'{% for c in t['totals'] | sort %}, 'sum_{{ c }}'{% endfor %}],
    array['1'{% for c in t['totals'] | sort %}, b.{{ adapter.quote(c) }}{% endfor %}]
  ) as measures
from {{ source('bronze', t['source'] ~ '__' ~ t['table']) }} as b
{% if not loop.last %}
union all
{% endif %}
{% endfor %}
