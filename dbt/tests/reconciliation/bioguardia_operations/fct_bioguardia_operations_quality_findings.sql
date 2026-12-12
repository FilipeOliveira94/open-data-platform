{{ scalars_differ(
  'bioguardia_operations_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_operations_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ source('gold_staging', 'quarantine_findings') ~ " where source_id = 'bioguardia_ops' and dataset in ('patrol_track_points', 'patrols')"
) }}
union all
{{ scalars_differ(
  'patrol_unknown',
  "select count(*) from " ~ ref('fct_bioguardia_operations_quality_findings') ~ " where reason = 'patrol_unknown'",
  "select count(*) from " ~ ref('mart_bioguardia_patrol_coverage') ~ " where zone_id = 'unknown'"
) }}
union all
{{ scalars_differ(
  'operations_event_time_unparsed',
  "select count(*) from " ~ ref('fct_bioguardia_operations_quality_findings') ~ " where reason = 'event_time_unparsed'",
  "select count(*) from " ~ source('silver', 'bioguardia_ops__patrol_track_points') ~ " where _event_day is null"
) }}
