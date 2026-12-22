{#
  Reconciliation R1 of the BioGuardia daily exports (ODP-101).

  The tables come from the var bioguardia_export_tables (dbt_project.yml),
  which tests/unit/lakehouse/test_bioguardia_reconciliation.py checks against
  the contracts, the generator and Silver. The statements these macros write
  carry table, column and execution names and dates only, never a row value
  (AGENTS.md section 8).
#}

{# The export tables, optionally of one change type (snapshot, change, append). #}
{% macro bioguardia_export_tables(change=none) -%}
  {%- set out = [] -%}
  {%- for t in var('bioguardia_export_tables') -%}
    {%- if change is none or t['change'] == change -%}{%- do out.append(t) -%}{%- endif -%}
  {%- endfor -%}
  {{ return(out) }}
{%- endmacro %}

{#
  A Bronze text value as the generator sums it into control_totals
  (simulators/bioguardia/spec.py parse_scaled) for the plain decimal text the
  generator writes: optional '-', digits, optional '.' and digits; extra
  fraction digits are cut, never rounded; empty or any other text is left out
  (NULL). parse_scaled also accepts shapes the generator never writes ('+5',
  ' 12', '1.2x'); here they are left out, and the control row mismatches. Decimal(38, 4) holds every scale of the
  export (at most 4). `scale` is a SQL expression (a column or a literal).
#}
{% macro bioguardia_manifest_decimal(expr, scale) -%}
case
  when {{ expr }} <> '' and regexp_like({{ expr }}, '^-?[0-9]*(\.[0-9]*)?$')
  then cast(
    (case when starts_with({{ expr }}, '-') then '-' else '' end)
    || coalesce(nullif(regexp_extract({{ expr }}, '^-?([0-9]*)', 1), ''), '0')
    || case
      when {{ scale }} > 0
      then '.' || rpad(coalesce(regexp_extract({{ expr }}, '\.([0-9]*)$', 1), ''), {{ scale }}, '0')
      else ''
    end
    as decimal(38, 4))
end
{%- endmacro %}

{#
  A Bronze timestamp as Silver parses it, NULL otherwise. The pattern is the
  one of TimestampStyle.OFFSET_REQUIRED in contracts/temporal.py (a unit test
  compares them): an offset past 14:00 would fail the whole statement here.
#}
{% macro bioguardia_offset_timestamp(expr) -%}
case
  when regexp_like({{ expr }}, '^(?!0000)[0-9]{4}-[0-9]{2}-[0-9]{2}T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,6})?(Z|[+-](0[0-9]|1[0-3]):[0-5][0-9]|[+-]14:00)(?![0-9]|[^0-9])')
  then try(cast(from_iso8601_timestamp_nanos({{ expr }}) as timestamp(6) with time zone))
end
{%- endmacro %}

{# The key of a row as a JSON object of text values, {"col": "value", ...}. #}
{% macro bioguardia_key_json(columns, alias) -%}
json_format(cast(map(
  array[{% for c in columns %}'{{ c }}'{% if not loop.last %}, {% endif %}{% endfor %}],
  array[{% for c in columns %}cast({{ alias }}.{{ adapter.quote(c) }} as varchar){% if not loop.last %}, {% endif %}{% endfor %}]
) as json))
{%- endmacro %}

{#
  The Bronze manifests of both sources: one row per table entry of each
  execution, with the export date and version typed. A relation for FROM.
#}
{% macro bioguardia_bronze_manifest() -%}
(
  {%- for source_id in ['bioguardia_ops', 'bioguardia_finance'] %}
  select
    '{{ source_id }}' as source_id,
    execution_id,
    cast(export_date as date) as export_date,
    cast(export_version as bigint) as export_version,
    "table" as table_name,
    cast("rows" as bigint) as manifest_rows,
    control_totals,
    time_range
  from {{ source('bronze', source_id ~ '__export_manifest') }}
  {%- if not loop.last %}
  union all
  {%- endif %}
  {%- endfor %}
)
{%- endmacro %}

{#
  The executions an incremental R1 model has to (re)compute, fixed when the
  model compiles. Returns none on a first build, a full refresh, at parse
  time and in unit tests (every execution); otherwise a list of
  {source_id, execution_id}:
  - grain 'execution': the executions with no row in the model yet;
  - grain 'date': every execution of an export date that has a manifest
    entry (execution and table) with no row in the model yet, so a late
    version 2 recomputes its version 1 too.
  `tracked_by` names another model of this schema whose rows mark the
  executions done (one with a row per execution); none if it has no table.
  `entries_from` names the model of this schema whose manifest entries
  (measure 'rows') are the candidates instead of the Bronze manifest: the
  control table, built earlier in the same build, so the models after it
  share one set even when a drop reaches Bronze during the build. The model
  declares it as a depends_on.
#}
{% macro bioguardia_pending_executions(grain, tracked_by=none, entries_from=none) -%}
  {%- if not execute or not is_incremental() -%}{{ return(none) }}{%- endif -%}
  {%- set tracker = this -%}
  {%- if tracked_by is not none -%}
    {%- set tracker = adapter.get_relation(database=this.database, schema=this.schema, identifier=tracked_by) -%}
    {%- if tracker is none -%}{{ return(none) }}{%- endif -%}
  {%- endif -%}
  {%- if entries_from is none -%}
    {%- set entries = bioguardia_bronze_manifest() -%}
  {%- else -%}
    {%- set entry_relation = adapter.get_relation(database=this.database, schema=this.schema, identifier=entries_from) -%}
    {%- if entry_relation is none -%}{{ return(none) }}{%- endif -%}
    {%- set entries -%}
      (select distinct source_id, execution_id, export_date, table_name
       from {{ entry_relation }} where measure = 'rows')
    {%- endset -%}
  {%- endif -%}
  {%- if grain == 'execution' -%}
    {%- set query -%}
      select distinct m.source_id, m.execution_id
      from {{ entries }} as m
      where not exists (
        select 1 from {{ tracker }} as t
        where t.source_id = m.source_id and t.execution_id = m.execution_id
      )
    {%- endset -%}
  {%- else -%}
    {%- set query -%}
      with m as (select * from {{ entries }}),
      dates as (
        select distinct m.source_id, m.export_date
        from m
        where not exists (
          select 1 from {{ tracker }} as t
          where t.source_id = m.source_id
            and t.execution_id = m.execution_id
            and t.table_name = m.table_name
        )
      )
      select distinct m.source_id, m.execution_id
      from m
      inner join dates as d on d.source_id = m.source_id and d.export_date = m.export_date
    {%- endset -%}
  {%- endif -%}
  {%- set out = [] -%}
  {%- for row in run_query(query).rows -%}
    {%- do out.append({'source_id': row[0], 'execution_id': row[1]}) -%}
  {%- endfor -%}
  {{ return(out) }}
{%- endmacro %}

{#
  The filter on (source_id, execution_id) for a pending list: true for none,
  false for an empty list. Written as one IN list per source so Trino folds
  the constant source_id of each Bronze branch and prunes partitions.
#}
{% macro bioguardia_execution_filter(pending, source_column='source_id', execution_column='execution_id') -%}
  {%- if pending is none -%}true
  {%- elif pending | length == 0 -%}false
  {%- else -%}
    {%- set by_source = {} -%}
    {%- for p in pending -%}
      {%- do by_source.setdefault(p['source_id'], []).append(p['execution_id']) -%}
    {%- endfor -%}
    ({% for source_id, ids in by_source.items() | sort %}({{ source_column }} = '{{ source_id }}' and {{ execution_column }} in ({% for i in ids | sort %}'{{ i }}'{% if not loop.last %}, {% endif %}{% endfor %})){% if not loop.last %} or {% endif %}{% endfor %})
  {%- endif -%}
{%- endmacro %}

{#
  Each key with more than one Bronze record in one execution, as a subquery:
  source_id, execution_id, table_name, key_json, records, first_record (the
  Bronze object and row index of its lowest row). `records` is the Bronze
  view (a ref), `table_filter` an extra SQL condition on table_name.
  Two steps, so a build over many executions fits Trino's memory: a 64-bit
  hash of the execution, table and key finds the candidate keys (one bigint
  per group; a full refresh over 31M Bronze rows ran out of memory grouping
  by the key text), then only the candidates' records are grouped by the key text.
  A hash collision only adds a candidate; the second step is exact.
#}
{% macro bioguardia_bronze_duplicates(records, pending, table_filter='true') -%}
(
  select
    r.source_id,
    r.execution_id,
    r.table_name,
    r.key_json,
    count(*) as records,
    min_by(r.raw_object_key || '#' || cast(r.record_index as varchar), r.record_index) as first_record
  from (
    select source_id, execution_id, table_name, key_json, raw_object_key, record_index,
      {{ bioguardia_record_key_hash() }} as key_hash
    from {{ records }}
    where {{ bioguardia_execution_filter(pending) }}
      and not key_is_null
      and ({{ table_filter }})
  ) as r
  inner join (
    select {{ bioguardia_record_key_hash() }} as key_hash
    from {{ records }}
    where {{ bioguardia_execution_filter(pending) }}
      and not key_is_null
      and ({{ table_filter }})
    group by 1
    having count(*) > 1
  ) as c
    on c.key_hash = r.key_hash
  group by r.source_id, r.execution_id, r.table_name, r.key_json
  having count(*) > 1
)
{%- endmacro %}

{% macro bioguardia_record_key_hash() -%}
from_big_endian_64(xxhash64(to_utf8(source_id || '|' || execution_id || '|' || table_name || '|' || key_json)))
{%- endmacro %}

{#
  The local event days the pending executions cover, from the manifests'
  time_range (local -03:00 timestamps), widened by a day each side: the
  _event_day window of the Silver append tables marked `windowed`. Returns
  none when every day is in scope (none pending list, or no time range).
#}
{% macro bioguardia_pending_event_days(pending) -%}
  {%- if pending is none or pending | length == 0 -%}{{ return(none) }}{%- endif -%}
  {%- set query -%}
    select
      cast(min(date(substr(json_extract_scalar(time_range, '$.min'), 1, 10))) - interval '1' day as varchar),
      cast(max(date(substr(json_extract_scalar(time_range, '$.max'), 1, 10))) + interval '1' day as varchar)
    from {{ bioguardia_bronze_manifest() }} as m
    where {{ bioguardia_execution_filter(pending, 'm.source_id', 'm.execution_id') }}
      and time_range is not null
      and time_range <> 'null'
  {%- endset -%}
  {%- set row = run_query(query).rows[0] -%}
  {%- if row[0] is none -%}{{ return(none) }}{%- endif -%}
  {{ return({'first': row[0], 'last': row[1]}) }}
{%- endmacro %}

{#
  The Silver export manifests of both sources: the entries in force, one per
  export date and table (a version 2 replaces version 1). A relation.
#}
{% macro bioguardia_silver_manifest() -%}
(
  select 'bioguardia_ops' as source_id, export_date, cast(export_version as bigint) as export_version, "table" as table_name
  from {{ source('silver', 'bioguardia_ops__export_manifest') }}
  union all
  select 'bioguardia_finance', export_date, cast(export_version as bigint), "table"
  from {{ source('silver', 'bioguardia_finance__export_manifest') }}
)
{%- endmacro %}

{#
  The execution of the snapshot each snapshot table holds in Silver (its
  latest export date in the Silver manifest, at the version in force), as
  a list of {source_id, execution_id, table_name}, fixed at compile time so
  the per-row check reads only those Bronze partitions. none on a first
  build, a full refresh and in unit tests: the model's own join is the rule,
  this list only narrows the scan.
#}
{% macro bioguardia_latest_snapshots() -%}
  {%- if not execute or not is_incremental() -%}{{ return(none) }}{%- endif -%}
  {%- set snapshots = bioguardia_export_tables('snapshot') -%}
  {%- set query -%}
    select source_id, table_name,
      cast(max_by(export_date, export_date) as varchar) || '-v' || cast(max_by(export_version, export_date) as varchar)
    from {{ bioguardia_silver_manifest() }}
    where table_name in ({% for t in snapshots %}'{{ t["table"] }}'{% if not loop.last %}, {% endif %}{% endfor %})
    group by source_id, table_name
  {%- endset -%}
  {%- set out = [] -%}
  {%- for row in run_query(query).rows -%}
    {%- do out.append({'source_id': row[0], 'table_name': row[1], 'execution_id': row[2]}) -%}
  {%- endfor -%}
  {{ return(out) }}
{%- endmacro %}

{#
  The incremental strategy of the R1 models: one MERGE that inserts new keys
  and updates rows whose values changed. It never deletes: a Bronze
  execution never goes away except in a full rebuild, which runs a full
  refresh. Every unique_key column is NOT NULL (the MERGE matches with =).
#}
{% macro get_incremental_upsert_changed_sql(arg_dict) -%}
  {%- set target = arg_dict['target_relation'] -%}
  {%- set source = arg_dict['temp_relation'] -%}
  {%- set unique_key = arg_dict['unique_key'] -%}
  {%- set dest_columns = arg_dict['dest_columns'] -%}
  {%- set keys = [unique_key] if unique_key is string else unique_key -%}
  {%- if not keys -%}
    {%- do exceptions.raise_compiler_error('upsert_changed needs unique_key on ' ~ model.name) -%}
  {%- endif -%}
  {%- set values = [] -%}
  {%- for c in dest_columns -%}
    {%- if c.name not in keys -%}{%- do values.append(c.name) -%}{%- endif -%}
  {%- endfor -%}
merge into {{ target }} as dbt_internal_dest
using {{ source }} as dbt_internal_source
on {% for k in keys %}dbt_internal_source.{{ adapter.quote(k) }} = dbt_internal_dest.{{ adapter.quote(k) }}{% if not loop.last %} and {% endif %}{% endfor %}
{%- if values %}
when matched and ({% for v in values %}dbt_internal_source.{{ adapter.quote(v) }} is distinct from dbt_internal_dest.{{ adapter.quote(v) }}{% if not loop.last %} or {% endif %}{% endfor %})
  then update set {% for v in values %}{{ adapter.quote(v) }} = dbt_internal_source.{{ adapter.quote(v) }}{% if not loop.last %}, {% endif %}{% endfor %}
{%- endif %}
when not matched
  then insert ({% for c in dest_columns %}{{ adapter.quote(c.name) }}{% if not loop.last %}, {% endif %}{% endfor %})
  values ({% for c in dest_columns %}dbt_internal_source.{{ adapter.quote(c.name) }}{% if not loop.last %}, {% endif %}{% endfor %})
{%- endmacro %}

{# The config of an incremental R1 model. #}
{% macro bioguardia_reconciliation_config(table_name, unique_key) -%}
{{ config(
    schema='bioguardia_reconciliation',
    materialized='incremental',
    incremental_strategy='upsert_changed',
    unique_key=unique_key,
    on_schema_change='fail',
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location('bioguardia_reconciliation', table_name) ~ "'"
    }
) }}
{%- endmacro %}
