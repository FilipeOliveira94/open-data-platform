{{ gold_table_config('bioguardia_operations', 'mart_bioguardia_incident_lifecycle') }}

-- One row per incident in Silver, in its current state (ODP-157). Silver
-- keeps one row per incident (change table), so the times of earlier
-- statuses are not here. A merged duplicate is deleted in Silver by its
-- tombstone, so it is absent here too. Resolved means closed or dismissed;
-- referred_to_police stays open for the agency (Filipe, 2026-12-12). No
-- reporter id, source device, patrol id, coordinates or notes (Gold
-- boundary). A NULL incident_type (a flagged contract violation) reads
-- unknown. A row whose reported_at did not parse stays, with NULL times.
select
  incident_id,
  reserve_id,
  zone_id,
  coalesce(incident_type, 'unknown') as incident_type,
  severity,
  reported_by_type,
  reported_at,
  _event_day as reported_day,
  estimated_area_ha,
  status,
  status_changed_at,
  coalesce(status in ('closed', 'dismissed'), false) as is_resolved,
  case when status in ('closed', 'dismissed') then status_changed_at end as resolved_at,
  case
    when status in ('closed', 'dismissed')
      then cast(date_diff('millisecond', reported_at, status_changed_at) as double) / 3600000.0
  end as hours_to_resolution,
  cast(date_diff('millisecond', reported_at, status_changed_at) as double) / 3600000.0 as hours_to_current_status
from {{ source('silver', 'bioguardia_ops__incidents') }}
