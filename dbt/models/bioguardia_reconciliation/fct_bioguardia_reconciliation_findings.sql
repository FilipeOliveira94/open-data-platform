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
-- R3 (r3_fines), on the current Silver state, so no export date or version:
--   one finding per notice whose class is invalid_amount, partial, overpaid,
--   in_transit, paid_after_cancellation or refund_without_payment
--   (business_key = notice_id, records = its payment and refund rows), and
--   one per unmatched_payment (business_key = payment_id, records = 1).
--   matched, refunded and no_payment are not findings. Classes:
--   dbt/macros/bioguardia_fines.sql.
with {{ bioguardia_fine_classes() }},

fines as (
  select
    {{ finding_id("array['r3_fines', reconciliation_class, business_key]") }} as finding_id,
    reconciliation_class as reason,
    case
      when item = 'payment' then 'bioguardia_finance.fine_payments'
      else 'bioguardia_ops.infraction_notices'
    end as source_dataset,
    cast(null as date) as export_date,
    cast(null as bigint) as export_version,
    business_key,
    cast(null as varchar) as field,
    payments + refunds as records,
    case reconciliation_class
      when 'invalid_amount' then 'Fine is NULL or negative'
      when 'partial' then 'Payments on record are below the fine'
      when 'overpaid' then 'Payments on record exceed the fine'
      when 'in_transit' then 'Notice paid, payments short, and the finance drop of the status day has not landed'
      when 'paid_after_cancellation' then 'Cancelled notice with money not refunded'
      when 'refund_without_payment' then 'Cancelled notice with refunds above the payments on record'
      when 'unmatched_payment' then 'Payment names a notice that is not in Silver'
    end as detail
  from fine_classes
  where reconciliation_class not in ('matched', 'refunded', 'no_payment')
),

manifest_mismatch as (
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
union all
select 'r3_fines', * from fines
