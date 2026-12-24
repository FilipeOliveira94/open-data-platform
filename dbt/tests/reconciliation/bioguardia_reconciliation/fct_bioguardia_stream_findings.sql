{# R2: the findings hold exactly the loss of the completeness mart and one
   status per day that is not compared. The last check is the alarm itself: a
   generated event that never landed, with no cause on record, fails the
   weekly reconciliation. #}
{%- set findings = ref('fct_bioguardia_stream_findings') %}
{%- set mart = ref('mart_bioguardia_stream_completeness') %}
{%- for reason, column in [('unexplained_loss', 'unexplained'), ('device_dropped', 'device_dropped'), ('gateway_skipped', 'gateway_skipped'), ('explained_above_missing', 'explained_above_missing')] %}
{{ scalars_differ(
  'fct_bioguardia_stream_findings_' ~ reason,
  "select coalesce(sum(records), 0) from " ~ findings ~ " where reason = '" ~ reason ~ "'",
  "select coalesce(sum(" ~ column ~ "), 0) from " ~ mart ~ " where device_id <> 'unidentified'"
) }}
union all
{%- endfor %}
{{ scalars_differ(
  'fct_bioguardia_stream_findings_days',
  "select count(*) from " ~ findings ~ " where reason in ('not_streamed', 'stream_partial', 'no_counters', 'open')",
  "select count(distinct utc_date) from " ~ mart ~ " where day_status <> 'compared'"
) }}
union all
{{ scalars_differ(
  'fct_bioguardia_stream_findings_builds',
  "select count(*) from " ~ findings ~ " where day_build_id not in (select day_build_id from " ~ mart ~ ")",
  "select 0"
) }}
union all
{{ scalars_differ(
  'fct_bioguardia_stream_findings_no_unexplained_loss',
  "select count(*) from " ~ findings ~ " where reason = 'unexplained_loss'",
  "select 0"
) }}
