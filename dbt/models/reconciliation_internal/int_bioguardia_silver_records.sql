{{ config(materialized='ephemeral') }}

-- Every Silver row of the BioGuardia export tables (ODP-101, R1) with the
-- Bronze record it came from (execution_id, raw_object_key, record_index)
-- and the columns of Silver's survivor order (silver/drops.py
-- survivor_guard). Not a Gold table; keys stay inside the R1 models.
{% for t in bioguardia_export_tables() %}
select
  '{{ t["source"] }}' as source_id,
  '{{ t["table"] }}' as table_name,
  s.execution_id,
  cast(s.dt as varchar) as dt,
  cast(s._export_version as bigint) as export_version,
  s.raw_object_key,
  cast(s.record_index as bigint) as record_index,
  {{ bioguardia_key_json(t['key'], 's') }} as key_json,
  {% if t['change'] == 'change' -%}
  cast(s.updated_at as timestamp(6) with time zone)
  {%- else -%}
  cast(null as timestamp(6) with time zone)
  {%- endif %} as updated_at,
  {% if t['change'] == 'snapshot' -%}
  cast(null as date)
  {%- else -%}
  s._event_day
  {%- endif %} as event_day
from {{ source('silver', t['source'] ~ '__' ~ t['table']) }} as s
{% if not loop.last %}
union all
{% endif %}
{% endfor %}
