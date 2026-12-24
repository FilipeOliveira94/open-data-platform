{{ bioguardia_wildfire_table('fct_bioguardia_wildfire_quality_findings', ['finding_id']) }}

-- Quality findings of the wildfire marts (ODP-102): contract violations of
-- fire_hotspots (the flagged rows stay in Silver and in both marts), hotspots
-- whose time did not parse, fire alerts of a device with no version, and
-- wildfire incidents with no zone. Contract violations of incidents are in the
-- operations findings and those of devices in the biodiversity findings; they
-- are not repeated here. Kept with the marts while telemetry Silver is unchecked
-- or partly missing. When every telemetry table is gone, the marts keep their
-- result, but findings with no row about an alert are built again from the drops.
with reported as (
  select min(export_date) as first_day, max(export_date) as last_day
  from {{ ref('gold_bioguardia_export_days') }}
  where source_id = 'bioguardia_ops'
),

staged as (
  select *
  from {{ bioguardia_quarantine_in_force(source('gold_staging', 'quarantine_findings')) }} as in_force
  where source_id = 'bioguardia_ops'
    and dataset in ('fire_hotspots')
),

contract_violations as (
  select
    {{ finding_id("array[source_dataset, reason, coalesce(field_name, ''), quarantine_object_key, cast(record_index as varchar), 'contract_violation']") }} as finding_id,
    'contract_violation' as issue_class,
    reason,
    source_dataset,
    quarantine_object_key || '#' || cast(record_index as varchar) as business_key,
    field_name as field,
    detail,
    silver_action
  from staged
),

-- A hotspot without a time has no day, so neither mart counts it. Here only
-- when no staged finding says so (ODP-158).
unparsed_rows as (
  select 'bioguardia_ops.fire_hotspots' as source_dataset, 'detected_at' as field, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__fire_hotspots') }}
  where _event_day is null
),

unparsed as (
  select
    {{ finding_id("array['bioguardia_wildfire', 'event_time_unparsed', raw_object_key, cast(record_index as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'event_time_unparsed' as reason,
    source_dataset,
    raw_object_key || '#' || cast(record_index as varchar) as business_key,
    field,
    'Hotspot whose detection time did not parse, left out of the wildfire marts' as detail,
    cast(null as varchar) as silver_action
  from unparsed_rows as u
  where {{ bioguardia_field_unreported('u', 'staged') }}
),

device_unknown as (
  select
    {{ finding_id("array['bioguardia_wildfire', 'device_unknown', a.event_id]") }} as finding_id,
    'business_anomaly' as issue_class,
    'device_unknown' as reason,
    'bioguardia_telemetry.alerts' as source_dataset,
    a.event_id as business_key,
    'device_id' as field,
    'Fire alert of a device with no version on that day; it has no zone, so it joins no fire' as detail,
    cast(null as varchar) as silver_action
  from {{ bioguardia_fire_alerts(source('silver_telemetry_marts', 'bioguardia_telemetry__alerts')) }} as a
  cross join reported as r
  where not a.device_known
    and a.event_day between r.first_day and r.last_day
),

without_zone as (
  select
    {{ finding_id("array['bioguardia_wildfire', 'fire_signal_without_zone', i.incident_id]") }} as finding_id,
    'business_anomaly' as issue_class,
    'fire_signal_without_zone' as reason,
    'bioguardia_ops.incidents' as source_dataset,
    i.incident_id as business_key,
    'zone_id' as field,
    'Wildfire incident without a zone; it joins no fire' as detail,
    cast(null as varchar) as silver_action
  from {{ source('silver', 'bioguardia_ops__incidents') }} as i
  cross join reported as r
  where i.incident_type = 'wildfire'
    and i.zone_id is null
    and i._event_day between r.first_day and r.last_day
)

select * from contract_violations
union all
select * from unparsed
union all
select * from device_unknown
union all
select * from without_zone
