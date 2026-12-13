{# Alert response (ODP-138) against Silver, exact: every alert once, the
   incident and notice links, and the day sums recomputed from Silver. #}
{% set alerts = source('silver', 'bioguardia_ops__deforestation_alerts') %}
{% set incidents = source('silver', 'bioguardia_ops__incidents') %}
{% set notices = source('silver', 'bioguardia_ops__infraction_notices') %}
{% set mart = ref('mart_bioguardia_alert_response') %}
{{ scalars_differ(
  'alert_response_alerts',
  "select count(*) from " ~ mart,
  "select count(*) from " ~ alerts
) }}
union all
{{ scalars_differ(
  'alert_response_incidents_found',
  "select count(*) from " ~ mart ~ " where incident_reported_at is not null",
  "select count(*) from " ~ alerts ~ " a join " ~ incidents ~ " i on i.incident_id = a.linked_incident_id where i.reported_at is not null"
) }}
union all
{{ scalars_differ(
  'alert_response_notices',
  "select count(notice_id) from " ~ mart,
  "select count(*) from " ~ alerts ~ " a join " ~ notices ~ " n on n.incident_id = a.linked_incident_id"
) }}
union all
{{ scalars_differ(
  'alert_response_days_to_validation',
  "select coalesce(sum(days_to_validation), 0) from " ~ mart,
  "select coalesce(sum(date_diff('day', detected_on, cast(validated_at at time zone '-03:00' as date))), 0) from " ~ alerts
) }}
union all
{{ scalars_differ(
  'alert_response_days_to_notice',
  "select coalesce(sum(days_to_notice), 0) from " ~ mart,
  "select coalesce(sum(date_diff('day', a.detected_on, n.issued_on)), 0) from " ~ alerts ~ " a join " ~ notices ~ " n on n.incident_id = a.linked_incident_id"
) }}
