{# Enforcement against Silver: every dated notice once, the exact BRL fine
   total with no tolerance (P3-18), and the notices whose incident is
   missing under reserve unknown. #}
{%- set mart = ref('mart_bioguardia_enforcement_outcomes') -%}
{%- set notices = source('silver', 'bioguardia_ops__infraction_notices') -%}
{{ scalars_differ(
  'enforcement_notices',
  "select coalesce(sum(notices), 0) from " ~ mart,
  "select count(*) from " ~ notices ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'enforcement_fine_amount_brl',
  "select sum(fine_amount_brl) from " ~ mart,
  "select sum(fine_amount_brl) from " ~ notices ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'enforcement_incident_unknown',
  "select coalesce(sum(notices), 0) from " ~ mart ~ " where reserve_id = 'unknown'",
  "select count(*) from " ~ notices ~ " n where n._event_day is not null and not exists (select 1 from " ~ source('silver', 'bioguardia_ops__incidents') ~ " i where i.incident_id = n.incident_id and i.reserve_id is not null)"
) }}
