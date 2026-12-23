{{ gold_table_config('bioguardia_shared', 'fct_bioguardia_shared_quality_findings') }}
-- A species finding must rebuild this model when species changes (ODP-147).
-- depends_on: {{ ref('dim_bioguardia_species') }}

-- Quality findings of the shared BioGuardia models (ODP-103), as for every
-- other source: contract violations staged from the quarantine sidecars
-- (flagged rows stay in Silver and in Gold) and business anomalies.
with contract_violations as (
  select
    {{ finding_id("array[source_dataset, reason, coalesce(field_name, ''), business_key, quarantine_object_key, cast(record_index as varchar), 'contract_violation']") }} as finding_id,
    'contract_violation' as issue_class,
    reason,
    source_dataset,
    business_key,
    field_name as field,
    detail,
    silver_action
  from {{ bioguardia_quarantine_in_force(source('gold_staging', 'quarantine_findings')) }} as staged
  where (source_id = 'bioguardia_ops' and dataset in ('zones', 'reserves', 'species', 'export_manifest'))
    or (source_id = 'bioguardia_finance' and dataset = 'export_manifest')
),

business as (
  select
    {{ finding_id("array['bioguardia_shared', 'export_date_missing', source_id, cast(export_date as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'export_date_missing' as reason,
    source_id || '.export_manifest' as source_dataset,
    cast(export_date as varchar) as business_key,
    cast(null as varchar) as field,
    'No drop landed for this export date; Gold leaves the gap' as detail,
    cast(null as varchar) as silver_action
  from {{ ref('gold_bioguardia_export_days') }}
  where not drop_landed

  union all

  select
    {{ finding_id("array['bioguardia_shared', 'zone_without_reserve', zone_id]") }},
    'business_anomaly',
    'zone_without_reserve',
    'bioguardia_ops.zones',
    zone_id,
    'reserve_id',
    'Zone reserve missing from reserves',
    cast(null as varchar)
  from {{ ref('dim_bioguardia_zones') }}
  where reserve_name is null
)

select * from contract_violations
union all
select * from business
