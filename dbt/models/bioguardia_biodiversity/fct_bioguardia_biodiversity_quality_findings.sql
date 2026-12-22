{{ gold_table_config('bioguardia_biodiversity', 'fct_bioguardia_biodiversity_quality_findings') }}
-- The devices sidecars are findings here, so a devices refresh alone must
-- select this model (ODP-147). Since ODP-175 no mart it reads depends on the
-- devices snapshot, so the line is explicit.
-- depends_on: {{ source('silver', 'bioguardia_ops__devices') }}

-- Quality findings of the BioGuardia biodiversity marts (ODP-103): contract
-- violations staged from the quarantine sidecars (flagged rows stay in Silver
-- and in Gold) and business anomalies read from the marts.
with staged as (
  select *
  from {{ bioguardia_quarantine_in_force(source('gold_staging', 'quarantine_findings')) }} as in_force
  where source_id = 'bioguardia_ops'
    and dataset in ('acoustic_detections', 'camera_trap_images', 'devices')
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

business as (
  select
    {{ finding_id("array['bioguardia_biodiversity', 'device_unknown', method, cast(week_start as varchar), species_id]") }} as finding_id,
    'business_anomaly' as issue_class,
    'device_unknown' as reason,
    case method
      when 'acoustic' then 'bioguardia_ops.acoustic_detections'
      else 'bioguardia_ops.camera_trap_images'
    end as source_dataset,
    cast(week_start as varchar) || '|' || species_id as business_key,
    'device_id' as field,
    'Detections of a device with no devices version on their day, counted under zone unknown' as detail,
    cast(null as varchar) as silver_action
  from {{ ref('mart_bioguardia_species_activity') }}
  where zone_id = 'unknown'
),

-- A detection or image whose event time did not parse has no day, so no
-- mart counts it. It is a contract violation above; here only when no staged
-- finding says so (ODP-158). The key is the Bronze file and row.
unparsed_rows as (
  select 'bioguardia_ops.acoustic_detections' as source_dataset, 'detected_at' as field, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__acoustic_detections') }}
  where _event_day is null
  union all
  select 'bioguardia_ops.camera_trap_images', 'captured_at', raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__camera_trap_images') }}
  where _event_day is null
),

unparsed as (
  select
    {{ finding_id("array['bioguardia_biodiversity', 'event_time_unparsed', raw_object_key, cast(record_index as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'event_time_unparsed' as reason,
    source_dataset,
    raw_object_key || '#' || cast(record_index as varchar) as business_key,
    field,
    'Row whose event time did not parse, left out of the biodiversity marts' as detail,
    cast(null as varchar) as silver_action
  from unparsed_rows as u
  where {{ bioguardia_event_time_unreported('u', 'staged') }}
)

select * from contract_violations
union all
select * from business
union all
select * from unparsed
