{{ gold_table_config('bioguardia_restoration', 'fct_bioguardia_restoration_quality_findings') }}

-- Quality findings of the BioGuardia restoration marts (ODP-157): contract
-- violations staged from the quarantine sidecars in force (flagged rows stay
-- in Silver and in Gold; planting_lots and soil_lab_results are change
-- tables, so every date in force keeps its sidecars) and business anomalies.
-- The staged keys are lot, survey and sample ids, none of them a person.
with staged as (
  select *
  from {{ bioguardia_quarantine_in_force(source('gold_staging', 'quarantine_findings')) }} as in_force
  where source_id = 'bioguardia_ops'
    and dataset in ('planting_lots', 'canopy_surveys', 'soil_lab_results')
),

contract_violations as (
  select
    {{ finding_id("array[source_dataset, reason, coalesce(field_name, ''), business_key, quarantine_object_key, cast(record_index as varchar), 'contract_violation']") }} as finding_id,
    'contract_violation' as issue_class,
    reason,
    source_dataset,
    business_key,
    field_name as field,
    detail,
    silver_action
  from staged
),

-- A zone-month whose zone is missing from zones (an orphan or a flagged NULL
-- zone_id, counted as unknown) has carbon densities but no stock.
zone_unknown as (
  select
    {{ finding_id("array['bioguardia_restoration', 'zone_unknown', zone_id, cast(month_start as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'zone_unknown' as reason,
    'bioguardia_ops.zones' as source_dataset,
    zone_id || '|' || cast(month_start as varchar) as business_key,
    'zone_id' as field,
    'Carbon zone-month whose zone is missing from zones: no area, so no stock' as detail,
    cast(null as varchar) as silver_action
  from {{ ref('mart_bioguardia_carbon_stock') }}
  where zone_area_ha is null
),

analyte_missing as (
  select
    {{ finding_id("array['bioguardia_restoration', 'soil_analyte_missing', sample_id, cast(result_version as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'soil_analyte_missing' as reason,
    'bioguardia_ops.soil_lab_results' as source_dataset,
    sample_id || '#v' || cast(result_version as varchar) as business_key,
    'analytes' as field,
    'Latest soil result without a readable organic_carbon and bulk_density, left out of soil carbon' as detail,
    cast(null as varchar) as silver_action
  from {{ bioguardia_soil_samples(source('silver', 'bioguardia_ops__soil_lab_results')) }} as samples
  where soil_carbon_mg_ha is null
),

-- Landing reports a survival value outside 0 to 100 as out_of_range, a
-- contract violation above; here only when no staged finding says so (ODP-188).
survival_values as (
  select 'bioguardia_ops.planting_lots' as source_dataset, lot_id, 'survival_pct_30d' as field, survival_pct_30d as survival_pct, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__planting_lots') }}
  union all
  select 'bioguardia_ops.planting_lots', lot_id, 'survival_pct_90d', survival_pct_90d, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__planting_lots') }}
  union all
  select 'bioguardia_ops.planting_lots', lot_id, 'survival_pct_365d', survival_pct_365d, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__planting_lots') }}
),

survival_out_of_range as (
  select
    {{ finding_id("array['bioguardia_restoration', 'survival_pct_out_of_range', lot_id, field]") }} as finding_id,
    'business_anomaly' as issue_class,
    'survival_pct_out_of_range' as reason,
    source_dataset,
    lot_id as business_key,
    field,
    'Survival outside 0 to 100, kept in planting survival' as detail,
    cast(null as varchar) as silver_action
  from survival_values as v
  where (survival_pct < 0 or survival_pct > 100)
    and {{ bioguardia_field_unreported('v', 'staged') }}
),

-- A row whose event date did not parse has no month, so no mart counts it.
-- It is a contract violation above; here only when no staged finding says so
-- (ODP-158). The key is the Bronze file and row.
unparsed_rows as (
  select 'bioguardia_ops.planting_lots' as source_dataset, 'planted_on' as field, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__planting_lots') }}
  where _event_day is null
  union all
  select 'bioguardia_ops.canopy_surveys', 'flown_on', raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__canopy_surveys') }}
  where _event_day is null
  union all
  select 'bioguardia_ops.soil_lab_results', 'collected_on', raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__soil_lab_results') }}
  where _event_day is null
),

unparsed as (
  select
    {{ finding_id("array['bioguardia_restoration', 'event_time_unparsed', raw_object_key, cast(record_index as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'event_time_unparsed' as reason,
    source_dataset,
    raw_object_key || '#' || cast(record_index as varchar) as business_key,
    field,
    'Row whose event date did not parse, left out of the restoration marts' as detail,
    cast(null as varchar) as silver_action
  from unparsed_rows as u
  where {{ bioguardia_field_unreported('u', 'staged') }}
)

select * from contract_violations
union all
select * from zone_unknown
union all
select * from analyte_missing
union all
select * from survival_out_of_range
union all
select * from unparsed
