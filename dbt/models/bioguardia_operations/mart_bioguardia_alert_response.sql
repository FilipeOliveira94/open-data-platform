{{ gold_table_config('bioguardia_operations', 'mart_bioguardia_alert_response') }}

-- Deforestation alert response time (ODP-138): one row per alert in Silver,
-- in its latest state, with its field validation, the incident a confirmed
-- alert opened and that incident's infraction notice. A full table: an alert
-- row changes when its incident or notice changes on a later day, which the
-- incremental Gold pattern cannot key yet (docs/architecture/gold-layer.md).
--
-- Days are local (-03:00). The export has the detection date only, so the
-- durations from detection are whole days. A duration is NULL when either end
-- is missing; nothing is imputed. Alerts outside every zone, alerts whose
-- incident is missing from Silver and flagged rows all stay.
--
-- Gold boundary: no offender name, document or type, fine amount, notice
-- status, notes, reporter, patrol, device or coordinate leaves this model.
with alerts as (
  select
    alert_id,
    detected_on,
    sensor,
    area_ha,
    confidence,
    reserve_id,
    zone_id,
    validation_status,
    validated_at,
    cast(validated_at at time zone '-03:00' as date) as validated_day,
    linked_incident_id
  from {{ source('silver', 'bioguardia_ops__deforestation_alerts') }}
),

incidents as (
  select
    incident_id,
    incident_type,
    status,
    reported_at,
    cast(reported_at at time zone '-03:00' as date) as reported_day
  from {{ source('silver', 'bioguardia_ops__incidents') }}
),

notices as (
  select notice_id, incident_id, issued_on
  from {{ source('silver', 'bioguardia_ops__infraction_notices') }}
),

-- A failed drop landed nothing; gold_bioguardia_export_days shows its date
-- between the first and the last landed drop.
export_days as (
  select export_date, drop_landed
  from {{ ref('gold_bioguardia_export_days') }}
  where source_id = 'bioguardia_ops'
),

last_landed as (
  select max(export_date) as export_date
  from export_days
  where drop_landed
),

-- Failed drops between the detection and the alert's last observed state
-- (its validation day, or the last landed drop while it is not validated).
-- A pending alert with gaps may have a validation that never arrived.
gaps as (
  select a.alert_id, count(d.export_date) as export_gap_days
  from alerts as a
  cross join last_landed as l
  left join export_days as d
    on not d.drop_landed
    and d.export_date >= a.detected_on
    and d.export_date <= coalesce(a.validated_day, l.export_date)
  group by a.alert_id
)

select
  a.alert_id,
  a.detected_on,
  a.sensor,
  a.area_ha,
  a.confidence,
  a.reserve_id,
  a.zone_id,
  a.validation_status,
  cast(a.validated_at at time zone '-03:00' as timestamp(6)) as validated_at,
  a.linked_incident_id as incident_id,
  i.incident_type,
  i.status as incident_status,
  cast(i.reported_at at time zone '-03:00' as timestamp(6)) as incident_reported_at,
  n.notice_id,
  n.issued_on as notice_issued_on,
  date_diff('day', a.detected_on, a.validated_day) as days_to_validation,
  cast(date_diff('second', a.validated_at, i.reported_at) as double) / 3600 as hours_validation_to_incident,
  date_diff('day', i.reported_day, n.issued_on) as days_incident_to_notice,
  date_diff('day', a.detected_on, n.issued_on) as days_to_notice,
  coalesce(g.export_gap_days, 0) as export_gap_days
from alerts as a
left join incidents as i
  on i.incident_id = a.linked_incident_id
left join notices as n
  on n.incident_id = a.linked_incident_id
left join gaps as g
  on g.alert_id = a.alert_id
