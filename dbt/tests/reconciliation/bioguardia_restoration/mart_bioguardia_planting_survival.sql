{# Planting survival against Silver: lots and seedlings once per check, and
   per check the lots in the weights and the exact surviving seedlings. #}
{%- set mart = ref('mart_bioguardia_planting_survival') -%}
{%- set lots = source('silver', 'bioguardia_ops__planting_lots') -%}
{% for check_day in [30, 90, 365] %}
{{ scalars_differ(
  'planting_lots_' ~ check_day,
  "select coalesce(sum(lots_planted), 0) from " ~ mart ~ " where check_day = " ~ check_day,
  "select count(*) from " ~ lots ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'planting_seedlings_' ~ check_day,
  "select sum(seedlings_planted) from " ~ mart ~ " where check_day = " ~ check_day,
  "select sum(seedlings_count) from " ~ lots ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'planting_lots_checked_' ~ check_day,
  "select coalesce(sum(lots_checked), 0) from " ~ mart ~ " where check_day = " ~ check_day,
  "select count(*) from " ~ lots ~ " where _event_day is not null and seedlings_count > 0 and survival_pct_" ~ check_day ~ "d is not null"
) }}
union all
{{ scalars_differ(
  'planting_surviving_seedlings_' ~ check_day,
  "select sum(surviving_seedlings) from " ~ mart ~ " where check_day = " ~ check_day,
  "select sum(seedlings_count * survival_pct_" ~ check_day ~ "d * decimal '0.01') from " ~ lots ~ " where _event_day is not null and seedlings_count > 0"
) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
