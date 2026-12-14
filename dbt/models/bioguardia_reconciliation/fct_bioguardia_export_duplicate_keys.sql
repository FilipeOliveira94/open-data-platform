{{ bioguardia_reconciliation_config(
    'fct_bioguardia_export_duplicate_keys',
    ['source_id', 'execution_id', 'table_name', 'business_key']
) }}
-- Selected with every drop that reaches Silver (ODP-147), as the control.
-- depends_on: {{ source('silver', 'bioguardia_ops__export_manifest') }}
-- depends_on: {{ source('silver', 'bioguardia_finance__export_manifest') }}

-- R1 (ODP-101): each key with more than one Bronze record in one execution
-- (an exact or a conflicting duplicate; Silver keeps one of them), and how
-- many records it has. business_key is the key as JSON, or, for a table
-- whose key is a person or track key (`record_key` in the var: patrols,
-- track points, staff, citizen reporters, deleted records), the Bronze file
-- and row of its first record: Gold boundary. Keys and counts only.
--
-- Incremental: an execution without duplicates leaves no row here, so the
-- executions still to do are those with no row in
-- mart_bioguardia_export_lineage, which builds after this model and reads
-- it. A build that fails between the two recomputes the same executions
-- next time, with the same rows.
{%- set pending = bioguardia_pending_executions('execution', 'mart_bioguardia_export_lineage') %}
{%- set record_key_tables = [] %}
{%- for t in bioguardia_export_tables() %}{% if t.get('record_key') %}{% do record_key_tables.append(t['table']) %}{% endif %}{% endfor %}

with duplicated as (
  select
    source_id,
    execution_id,
    table_name,
    key_json,
    count(*) as records,
    min_by(raw_object_key || '#' || cast(record_index as varchar), record_index) as first_record
  from {{ ref('int_bioguardia_bronze_records') }}
  where {{ bioguardia_execution_filter(pending) }}
    and not key_is_null
  group by source_id, execution_id, table_name, key_json
  having count(*) > 1
)

select
  d.source_id,
  d.execution_id,
  m.export_date,
  m.export_version,
  d.table_name,
  case
    when d.table_name in ({% for t in record_key_tables %}'{{ t }}'{% if not loop.last %}, {% endif %}{% endfor %}) then d.first_record
    else d.key_json
  end as business_key,
  d.records
from duplicated as d
inner join (
  select distinct source_id, execution_id, export_date, export_version
  from {{ bioguardia_bronze_manifest() }}
) as m
  on m.source_id = d.source_id
  and m.execution_id = d.execution_id
