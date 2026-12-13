{# One row per Silver incident, and the resolved ones (closed or dismissed). #}
{%- set mart = ref('mart_bioguardia_incident_lifecycle') -%}
{%- set incidents = source('silver', 'bioguardia_ops__incidents') -%}
{{ scalars_differ(
  'incident_lifecycle_incidents',
  "select count(*) from " ~ mart,
  "select count(*) from " ~ incidents
) }}
union all
{{ scalars_differ(
  'incident_lifecycle_resolved',
  "select count(*) from " ~ mart ~ " where is_resolved",
  "select count(*) from " ~ incidents ~ " where status in ('closed', 'dismissed')"
) }}
