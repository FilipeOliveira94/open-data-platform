{{ bioguardia_reconciliation_config(
    'mart_bioguardia_export_control',
    ['source_id', 'execution_id', 'table_name', 'measure']
) }}
-- The per-source Gold selection (ODP-147, source:silver.<t>+) reaches this
-- model when a drop's manifest reaches Silver, after Bronze holds it.
-- depends_on: {{ source('silver', 'bioguardia_ops__export_manifest') }}
-- depends_on: {{ source('silver', 'bioguardia_finance__export_manifest') }}

-- R1, step 1 (ODP-101): every table entry of every landed drop against
-- Bronze. One row per execution, table and measure: 'rows' (records) and
-- each control total of the manifest ('sum_<column>', exact decimals). No
-- tolerance: matches is true only when both values exist and are equal. A
-- measure on one side only (a table Bronze lacks, a total the var does not
-- list) has a NULL on the other side and does not match. Bronze text is
-- summed as the generator sums it (bioguardia_manifest_decimal).
--
-- Incremental: a run computes only the executions with no row here yet.
-- Bronze executions never change once registered in export_manifest (it is
-- written last), so a row never needs recomputing; a Bronze full rebuild
-- runs a full refresh.
{%- set pending = bioguardia_pending_executions('execution') %}

with manifest as (
  select * from {{ bioguardia_bronze_manifest() }}
  where {{ bioguardia_execution_filter(pending) }}
),

manifest_measures as (
  select source_id, execution_id, table_name,
    'rows' as measure, cast(manifest_rows as decimal(38, 4)) as manifest_value
  from manifest
  union all
  select m.source_id, m.execution_id, m.table_name,
    t.measure, cast(t.value as decimal(38, 4))
  from manifest as m
  cross join unnest(cast(json_parse(m.control_totals) as map(varchar, varchar))) as t (measure, value)
),

-- The measures Bronze computes per table, with the column's scale: a
-- listed table with no Bronze record has 0 rows and 0 sums; a measure
-- outside this list stays NULL.
known_measures (source_id, table_name, measure, scale) as (
  values
  {%- for t in bioguardia_export_tables() %}
    ('{{ t["source"] }}', '{{ t["table"] }}', 'rows', 0){% for c in t['totals'] | sort %},
    ('{{ t["source"] }}', '{{ t["table"] }}', 'sum_{{ c }}', {{ t['totals'][c] }}){% endfor %}{% if not loop.last %},{% endif %}
  {%- endfor %}
),

bronze_measures as (
  select
    b.source_id,
    b.execution_id,
    b.table_name,
    m.measure,
    coalesce(sum({{ bioguardia_manifest_decimal('m.value', 'k.scale') }}), 0) as bronze_value
  from {{ ref('int_bioguardia_bronze_records') }} as b
  cross join unnest(b.measures) as m (measure, value)
  inner join known_measures as k
    on k.source_id = b.source_id
    and k.table_name = b.table_name
    and k.measure = m.measure
  where {{ bioguardia_execution_filter(pending, 'b.source_id', 'b.execution_id') }}
  group by b.source_id, b.execution_id, b.table_name, m.measure
),

executions as (
  select distinct source_id, execution_id, export_date, export_version
  from manifest
),

joined as (
  select
    coalesce(mm.source_id, bm.source_id) as source_id,
    coalesce(mm.execution_id, bm.execution_id) as execution_id,
    coalesce(mm.table_name, bm.table_name) as table_name,
    coalesce(mm.measure, bm.measure) as measure,
    mm.manifest_value,
    bm.bronze_value
  from manifest_measures as mm
  full outer join bronze_measures as bm
    on bm.source_id = mm.source_id
    and bm.execution_id = mm.execution_id
    and bm.table_name = mm.table_name
    and bm.measure = mm.measure
),

valued as (
  select
    j.*,
    coalesce(
      j.bronze_value,
      case when k.measure is not null then cast(0 as decimal(38, 4)) end
    ) as bronze_or_zero
  from joined as j
  left join known_measures as k
    on k.source_id = j.source_id
    and k.table_name = j.table_name
    and k.measure = j.measure
)

select
  e.source_id,
  e.execution_id,
  e.export_date,
  e.export_version,
  v.table_name,
  v.measure,
  v.manifest_value,
  v.bronze_or_zero as bronze_value,
  coalesce(v.manifest_value = v.bronze_or_zero, false) as matches
from valued as v
-- Only registered executions: Bronze registers a drop in export_manifest
-- after all its tables, so a partition of an unregistered execution is an
-- unfinished write.
inner join executions as e
  on e.source_id = v.source_id
  and e.execution_id = v.execution_id
