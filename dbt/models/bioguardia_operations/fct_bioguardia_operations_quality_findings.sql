{{ gold_table_config('bioguardia_operations', 'fct_bioguardia_operations_quality_findings') }}

-- Quality findings of the BioGuardia operations marts (ODP-103, ODP-157):
-- contract violations staged from the quarantine sidecars (flagged rows stay
-- in Silver and in Gold) and business anomalies read from the marts.
-- The staged business_key is the source key as JSON, and the key of a patrol
-- or a track point is patrol_id (and seq): Gold boundary. A finding here is
-- keyed by its quarantine sidecar and row index instead, and the finding id
-- hashes that key, never the patrol id. Incidents and infraction notices
-- (ODP-157) use the same key.
with contract_violations as (
  select
    {{ finding_id("array[source_dataset, reason, coalesce(field_name, ''), quarantine_object_key, cast(record_index as varchar), 'contract_violation']") }} as finding_id,
    'contract_violation' as issue_class,
    reason,
    source_dataset,
    quarantine_object_key || '#' || cast(record_index as varchar) as business_key,
    field_name as field,
    detail,
    silver_action
  from {{ bioguardia_quarantine_in_force(source('gold_staging', 'quarantine_findings')) }} as staged
  where source_id = 'bioguardia_ops'
    and dataset in ('patrol_track_points', 'patrols', 'incidents', 'infraction_notices')
),

business as (
  select
    {{ finding_id("array['bioguardia_operations', 'patrol_unknown', cast(hour_start as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'patrol_unknown' as reason,
    'bioguardia_ops.patrol_track_points' as source_dataset,
    cast(hour_start as varchar) as business_key,
    'patrol_id' as field,
    'GPS fixes of a patrol missing from patrols, counted under zone unknown' as detail,
    cast(null as varchar) as silver_action
  from {{ ref('mart_bioguardia_patrol_coverage') }}
  where zone_id = 'unknown'
),

-- A notice whose incident is not in Silver counts under reserve unknown in
-- the enforcement mart. The key is the notice id, which names no person.
incident_unknown as (
  select
    {{ finding_id("array['bioguardia_operations', 'incident_unknown', n.notice_id]") }} as finding_id,
    'business_anomaly' as issue_class,
    'incident_unknown' as reason,
    'bioguardia_ops.infraction_notices' as source_dataset,
    n.notice_id as business_key,
    'incident_id' as field,
    'Infraction notice whose incident is missing from incidents, counted under reserve unknown' as detail,
    cast(null as varchar) as silver_action
  from {{ source('silver', 'bioguardia_ops__infraction_notices') }} as n
  left join {{ source('silver', 'bioguardia_ops__incidents') }} as i
    on i.incident_id = n.incident_id
  where i.incident_id is null
),

-- A row whose event time did not parse has no day, so no period mart counts
-- it. The key is the Bronze file and row, never patrol_id or seq (Gold
-- boundary).
unparsed_rows as (
  select 'bioguardia_ops.patrol_track_points' as source_dataset, 'recorded_at' as field, raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__patrol_track_points') }}
  where _event_day is null
  union all
  select 'bioguardia_ops.incidents', 'reported_at', raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__incidents') }}
  where _event_day is null
  union all
  select 'bioguardia_ops.infraction_notices', 'issued_on', raw_object_key, record_index
  from {{ source('silver', 'bioguardia_ops__infraction_notices') }}
  where _event_day is null
),

unparsed as (
  select
    {{ finding_id("array['bioguardia_operations', 'event_time_unparsed', raw_object_key, cast(record_index as varchar)]") }} as finding_id,
    'business_anomaly' as issue_class,
    'event_time_unparsed' as reason,
    source_dataset,
    raw_object_key || '#' || cast(record_index as varchar) as business_key,
    field,
    'Row whose event time did not parse, left out of the operations period marts' as detail,
    cast(null as varchar) as silver_action
  from unparsed_rows
)

select * from contract_violations
union all
select * from business
union all
select * from incident_unknown
union all
select * from unparsed
