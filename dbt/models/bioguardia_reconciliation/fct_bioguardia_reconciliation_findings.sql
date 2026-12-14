{{ gold_table_config('bioguardia_reconciliation', 'fct_bioguardia_reconciliation_findings') }}

-- Findings of the BioGuardia reconciliation (ODP-101). Keys and counts
-- only: no amount and no row value. R1:
--   manifest_mismatch       a measure of an execution and table whose Bronze
--                           value differs from the manifest (or exists on
--                           one side only); business_key = execution/table
--   duplicate_key           a key with more than one Bronze record in one
--                           execution; business_key = the key as JSON, or
--                           the Bronze file and row for a person or track
--                           key (Gold boundary)
--   unexplained_difference  Bronze rows of an execution and table that no
--                           Silver rule explains (records may be negative:
--                           Silver holds more rows than the rules allow)
-- A drop that failed its manifest checks landed nothing: it is the
-- export_date_missing finding of fct_bioguardia_shared_quality_findings.
with manifest_mismatch as (
  select
    {{ finding_id("array['manifest_mismatch', source_id, execution_id, table_name, measure]") }} as finding_id,
    'manifest_mismatch' as reason,
    source_id || '.' || table_name as source_dataset,
    export_date,
    export_version,
    execution_id || '/' || table_name as business_key,
    measure as field,
    cast(1 as bigint) as records,
    'Bronze value differs from the drop manifest, or is missing on one side' as detail
  from {{ ref('mart_bioguardia_export_control') }}
  where not matches
),

duplicate_key as (
  select
    {{ finding_id("array['duplicate_key', source_id, execution_id, table_name, business_key]") }} as finding_id,
    'duplicate_key' as reason,
    source_id || '.' || table_name as source_dataset,
    export_date,
    export_version,
    business_key,
    cast(null as varchar) as field,
    records,
    'Key with more than one Bronze record in one execution; Silver keeps one' as detail
  from {{ ref('fct_bioguardia_export_duplicate_keys') }}
),

unexplained as (
  select
    {{ finding_id("array['unexplained_difference', source_id, execution_id, table_name]") }} as finding_id,
    'unexplained_difference' as reason,
    source_id || '.' || table_name as source_dataset,
    export_date,
    export_version,
    execution_id || '/' || table_name as business_key,
    cast(null as varchar) as field,
    unexplained_rows as records,
    'Bronze rows that no Silver rule explains' as detail
  from {{ ref('mart_bioguardia_export_lineage') }}
  where unexplained_rows <> 0
)

select 'r1_export_totals' as check_name, * from manifest_mismatch
union all
select 'r1_export_totals', * from duplicate_key
union all
select 'r1_export_totals', * from unexplained
