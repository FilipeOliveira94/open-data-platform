{{ scalars_differ(
  'bioguardia_biodiversity_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ source('gold_staging', 'quarantine_findings') ~ " where source_id = 'bioguardia_ops' and dataset in ('acoustic_detections', 'camera_trap_images', 'devices')"
) }}
union all
{{ scalars_differ(
  'device_unknown',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where reason = 'device_unknown'",
  "select count(*) from " ~ ref('mart_bioguardia_species_activity') ~ " where zone_id = 'unknown'"
) }}
union all
{{ scalars_differ(
  'biodiversity_event_time_unparsed',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where reason = 'event_time_unparsed'",
  "select (select count(*) from " ~ source('silver', 'bioguardia_ops__acoustic_detections') ~ " where _event_day is null) + (select count(*) from " ~ source('silver', 'bioguardia_ops__camera_trap_images') ~ " where _event_day is null)"
) }}
