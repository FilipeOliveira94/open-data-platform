{{ bioguardia_reconciliation_config(
    'mart_bioguardia_export_lineage',
    ['source_id', 'execution_id', 'table_name']
) }}

-- R1, step 2 (ODP-101): Silver against Bronze, one row per execution and
-- table of the Bronze manifests. bronze_rows is the control model's Bronze
-- count; silver_rows the Silver rows that came from this execution; each
-- other count is the Bronze rows one rule explains (Silver's rules,
-- silver/drops.py):
--   superseded_by_version      a greater version of the date is in force
--   duplicate_key              another record of the key won in Silver
--   null_key                   a key column is NULL (Silver drops the row)
--   superseded_by_newer_row    change tables: Silver's row of the key ranks
--                              above it (newer updated_at, later drop)
--   deleted                    change tables: no Silver row, and a tombstone
--                              at or after its updated_at
--   not_latest_snapshot        snapshot tables: Silver holds a later date
-- unexplained_rows is the remainder, bronze_rows - silver_rows - the rules,
-- so a lost or extra row can never hide: it is not 0 and becomes a finding.
--
-- How each kind is computed and when:
-- - change tables: every execution, row by row, in every build (a later
--   drop or tombstone reclassifies older rows);
-- - snapshot tables: every execution from the control counts; the snapshot
--   Silver holds is checked row by row;
-- - append tables: only the executions of export dates that have a manifest
--   entry not in this table yet (a late version 2 recomputes its version 1),
--   with counts: Silver rows by execution (inside the pending event days),
--   NULL keys and duplicate keys counted from Bronze (the reconciliation
--   test compares them with fct_bioguardia_export_duplicate_keys, which
--   builds first: it tracks its executions by this table's rows).
--   A key that repeats across drops is not a rule, so it shows as
--   unexplained. The candidates are the control table's entries, as for the
--   duplicate keys.
-- depends_on: {{ ref('fct_bioguardia_export_duplicate_keys') }}
{%- set pending = bioguardia_pending_executions('date', entries_from='mart_bioguardia_export_control') %}
{%- set event_days = bioguardia_pending_event_days(pending) %}
{%- set latest = bioguardia_latest_snapshots() %}
{%- set append_tables = bioguardia_export_tables('append') %}
{%- set per_row_tables = bioguardia_export_tables('change') + bioguardia_export_tables('snapshot') %}
{%- set tombstone_tables = {'patrols': 'patrol_id', 'incidents': 'incident_id', 'citizen_reports': 'report_id'} %}

with table_kinds (source_id, table_name, change_type) as (
  values
  {%- for t in bioguardia_export_tables() %}
    ('{{ t["source"] }}', '{{ t["table"] }}', '{{ t["change"] }}'){% if not loop.last %},{% endif %}
  {%- endfor %}
),

silver_manifest as (
  select * from {{ bioguardia_silver_manifest() }}
),

date_in_force as (
  select source_id, export_date, max(export_version) as export_version
  from silver_manifest
  group by source_id, export_date
),

latest_snapshot as (
  select source_id, table_name,
    max_by(export_date, export_date) as export_date,
    max_by(export_version, export_date) as export_version
  from silver_manifest
  group by source_id, table_name
),

-- Every manifest entry with its Bronze count and its place in Silver:
-- in_force (Silver applied this version of the date), superseded (Silver
-- holds a greater version), or neither (Silver has not applied the date).
entries as (
  select
    c.source_id,
    c.execution_id,
    c.export_date,
    c.export_version,
    c.table_name,
    k.change_type,
    c.bronze_value as bronze_rows_decimal,
    coalesce(f.export_version = c.export_version, false) as in_force,
    coalesce(f.export_version > c.export_version, false) as superseded,
    coalesce(l.export_date = c.export_date and l.export_version = c.export_version, false) as latest_snapshot
  from {{ ref('mart_bioguardia_export_control') }} as c
  inner join table_kinds as k
    on k.source_id = c.source_id
    and k.table_name = c.table_name
  left join date_in_force as f
    on f.source_id = c.source_id
    and f.export_date = c.export_date
  left join latest_snapshot as l
    on l.source_id = c.source_id
    and l.table_name = c.table_name
  where c.measure = 'rows'
),

-- Row by row: change tables (every execution) and the snapshot in Silver.
checked_bronze as (
  select b.*, {{ bioguardia_offset_timestamp('b.updated_at_text') }} as updated_at
  from {{ ref('int_bioguardia_bronze_records') }} as b
  where b.table_name in ({% for t in per_row_tables %}'{{ t["table"] }}'{% if not loop.last %}, {% endif %}{% endfor %})
  {%- if latest is not none %}
    and (
      b.change_type = 'change'
      {%- for s in latest %}
      or (b.table_name = '{{ s["table_name"] }}' and b.execution_id = '{{ s["execution_id"] }}')
      {%- endfor %}
    )
  {%- endif %}
),

checked_silver as (
  select s.*
  from {{ ref('int_bioguardia_silver_records') }} as s
  where s.table_name in ({% for t in per_row_tables %}'{{ t["table"] }}'{% if not loop.last %}, {% endif %}{% endfor %})
),

tombstones as (
  select
    table_name,
    case table_name
      {%- for table_name, key_column in tombstone_tables.items() | sort %}
      when '{{ table_name }}' then json_format(cast(map(array['{{ key_column }}'], array[record_id]) as json))
      {%- endfor %}
    end as key_json,
    max(deleted_at) as deleted_at
  from {{ source('silver', 'bioguardia_ops__deleted_records') }}
  where table_name in ({% for table_name in tombstone_tables | sort %}'{{ table_name }}'{% if not loop.last %}, {% endif %}{% endfor %})
    and record_id is not null
    and deleted_at is not null
  group by 1, 2
),

classified as (
  select
    r.source_id,
    r.execution_id,
    r.table_name,
    s_self.record_index is not null as is_kept,
    case
      when e.superseded then 'superseded_by_version'
      when s_self.record_index is not null then 'kept'
      when e.change_type = 'snapshot' and not e.latest_snapshot then 'not_latest_snapshot'
      when r.key_is_null then 'null_key'
      when w.key_json is not null and w.execution_id = r.execution_id then 'duplicate_key'
      when w.key_json is not null
        and e.change_type = 'change'
        and (
          coalesce(w.updated_at, timestamp '0001-01-01 00:00:00 UTC') > coalesce(r.updated_at, timestamp '0001-01-01 00:00:00 UTC')
          or (
            coalesce(w.updated_at, timestamp '0001-01-01 00:00:00 UTC') = coalesce(r.updated_at, timestamp '0001-01-01 00:00:00 UTC')
            and (
              w.dt > r.dt
              or (w.dt = r.dt and w.export_version > e.export_version)
              or (w.dt = r.dt and w.export_version = e.export_version and w.raw_object_key < r.raw_object_key)
              or (w.dt = r.dt and w.export_version = e.export_version and w.raw_object_key = r.raw_object_key and w.record_index < r.record_index)
            )
          )
        )
        then 'superseded_by_newer_row'
      when w.key_json is null
        and t.key_json is not null
        and (r.updated_at is null or r.updated_at <= t.deleted_at)
        then 'deleted'
      else 'unexplained'
    end as rule
  from checked_bronze as r
  inner join entries as e
    on e.source_id = r.source_id
    and e.execution_id = r.execution_id
    and e.table_name = r.table_name
  left join checked_silver as s_self
    on s_self.source_id = r.source_id
    and s_self.table_name = r.table_name
    and s_self.execution_id = r.execution_id
    and s_self.raw_object_key = r.raw_object_key
    and s_self.record_index = r.record_index
  left join checked_silver as w
    on w.source_id = r.source_id
    and w.table_name = r.table_name
    and w.key_json = r.key_json
  left join tombstones as t
    on t.table_name = r.table_name
    and t.key_json = r.key_json
),

per_row as (
  select
    source_id,
    execution_id,
    table_name,
    count_if(is_kept) as silver_rows,
    count_if(rule = 'duplicate_key') as duplicate_key_rows,
    count_if(rule = 'null_key') as null_key_rows,
    count_if(rule = 'superseded_by_newer_row') as superseded_by_newer_row_rows,
    count_if(rule = 'deleted') as deleted_rows
  from classified
  group by source_id, execution_id, table_name
),

{%- set append_filter -%}
table_name in ({% for t in append_tables %}'{{ t["table"] }}'{% if not loop.last %}, {% endif %}{% endfor %})
{%- endset %}

append_null_keys as (
  select source_id, execution_id, table_name, count_if(key_is_null) as null_key_rows
  from {{ ref('int_bioguardia_bronze_records') }}
  where {{ append_filter }}
    and {{ bioguardia_execution_filter(pending) }}
  group by source_id, execution_id, table_name
),

append_duplicates as (
  select source_id, execution_id, table_name, sum(records - 1) as duplicate_key_rows
  from {{ bioguardia_bronze_duplicates(ref('int_bioguardia_bronze_records'), pending, append_filter) }}
  group by source_id, execution_id, table_name
),

append_bronze as (
  select
    n.source_id,
    n.execution_id,
    n.table_name,
    n.null_key_rows,
    coalesce(d.duplicate_key_rows, 0) as duplicate_key_rows
  from append_null_keys as n
  left join append_duplicates as d
    on d.source_id = n.source_id
    and d.execution_id = n.execution_id
    and d.table_name = n.table_name
),

append_silver as (
  select source_id, execution_id, table_name, count(*) as silver_rows
  from {{ ref('int_bioguardia_silver_records') }}
  where table_name in ({% for t in append_tables %}'{{ t["table"] }}'{% if not loop.last %}, {% endif %}{% endfor %})
    and {{ bioguardia_execution_filter(pending) }}
  {%- if event_days is not none %}
    and (
      table_name not in ({% for t in append_tables if t.get('windowed') %}'{{ t["table"] }}'{% if not loop.last %}, {% endif %}{% endfor %})
      or event_day is null
      or event_day between date '{{ event_days["first"] }}' and date '{{ event_days["last"] }}'
    )
  {%- endif %}
  group by source_id, execution_id, table_name
),

counted as (
  select
    e.source_id,
    e.execution_id,
    e.export_date,
    e.export_version,
    e.table_name,
    e.change_type,
    e.in_force,
    cast(e.bronze_rows_decimal as bigint) as bronze_rows,
    case
      when e.change_type = 'append' then coalesce(asv.silver_rows, 0)
      else coalesce(p.silver_rows, 0)
    end as silver_rows,
    case when e.superseded then cast(e.bronze_rows_decimal as bigint) else 0 end as superseded_by_version_rows,
    case
      when e.superseded then 0
      when e.change_type = 'append' then coalesce(ab.duplicate_key_rows, 0)
      else coalesce(p.duplicate_key_rows, 0)
    end as duplicate_key_rows,
    case
      when e.superseded then 0
      when e.change_type = 'append' then coalesce(ab.null_key_rows, 0)
      else coalesce(p.null_key_rows, 0)
    end as null_key_rows,
    coalesce(p.superseded_by_newer_row_rows, 0) as superseded_by_newer_row_rows,
    coalesce(p.deleted_rows, 0) as deleted_rows,
    case
      when e.change_type = 'snapshot' and e.in_force and not e.latest_snapshot then cast(e.bronze_rows_decimal as bigint)
      else 0
    end as not_latest_snapshot_rows
  from entries as e
  left join per_row as p
    on p.source_id = e.source_id
    and p.execution_id = e.execution_id
    and p.table_name = e.table_name
  left join append_bronze as ab
    on ab.source_id = e.source_id
    and ab.execution_id = e.execution_id
    and ab.table_name = e.table_name
  left join append_silver as asv
    on asv.source_id = e.source_id
    and asv.execution_id = e.execution_id
    and asv.table_name = e.table_name
  where e.change_type <> 'append'
    or {{ bioguardia_execution_filter(pending, 'e.source_id', 'e.execution_id') }}
)

select
  *,
  bronze_rows - silver_rows - superseded_by_version_rows - duplicate_key_rows - null_key_rows
    - superseded_by_newer_row_rows - deleted_rows - not_latest_snapshot_rows as unexplained_rows
from counted
