{# Each finding kind holds exactly the rows its source model flags. #}
{{ scalars_differ(
  'fct_bioguardia_reconciliation_findings_mismatch',
  "select count(*) from " ~ ref('fct_bioguardia_reconciliation_findings') ~ " where reason = 'manifest_mismatch'",
  "select count(*) from " ~ ref('mart_bioguardia_export_control') ~ " where not matches"
) }}
union all
{{ scalars_differ(
  'fct_bioguardia_reconciliation_findings_duplicates',
  "select coalesce(sum(records), 0) from " ~ ref('fct_bioguardia_reconciliation_findings') ~ " where reason = 'duplicate_key'",
  "select coalesce(sum(records), 0) from " ~ ref('fct_bioguardia_export_duplicate_keys')
) }}
union all
{{ scalars_differ(
  'fct_bioguardia_reconciliation_findings_unexplained',
  "select coalesce(sum(records), 0) from " ~ ref('fct_bioguardia_reconciliation_findings') ~ " where reason = 'unexplained_difference'",
  "select coalesce(sum(unexplained_rows), 0) from " ~ ref('mart_bioguardia_export_lineage')
) }}
