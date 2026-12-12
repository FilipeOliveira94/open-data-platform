{{ scalars_differ(
  'bioguardia_shared_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_shared_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ source('gold_staging', 'quarantine_findings') ~ " where (source_id = 'bioguardia_ops' and dataset in ('zones', 'reserves', 'species', 'export_manifest')) or (source_id = 'bioguardia_finance' and dataset = 'export_manifest')"
) }}
union all
{{ scalars_differ(
  'export_date_missing',
  "select count(*) from " ~ ref('fct_bioguardia_shared_quality_findings') ~ " where reason = 'export_date_missing'",
  "select count(*) from " ~ ref('mart_bioguardia_export_days') ~ " where not drop_landed"
) }}
