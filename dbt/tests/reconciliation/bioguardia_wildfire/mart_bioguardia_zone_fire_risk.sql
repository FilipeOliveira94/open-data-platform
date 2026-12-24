{# Zone fire risk against Silver (ODP-102): every hotspot with a zone and a
   reported day once, with the exact FRP, and the level its signals give. The
   sensor hours are recounted in UTC, up to two days before the last landed
   drop, because a device uploads up to 25 h late. #}
{%- set mart = ref('mart_bioguardia_zone_fire_risk') %}
{%- set calendar = "(select min(export_date) as first_day, max(export_date) as last_day from " ~ ref('gold_bioguardia_export_days') ~ " where source_id = 'bioguardia_ops')" %}
{%- set hotspots = source('silver', 'bioguardia_ops__fire_hotspots') ~ " as h cross join " ~ calendar ~ " as c where h.zone_id is not null and h._event_day between c.first_day and c.last_day" %}
{{ scalars_differ(
  'zone_fire_risk_hotspots',
  "select coalesce(sum(hotspot_count), 0) from " ~ mart,
  "select count(*) from " ~ hotspots
) }}
union all
{{ scalars_differ(
  'zone_fire_risk_hotspot_frp_mw',
  "select coalesce(sum(hotspot_frp_mw), 0) from " ~ mart,
  "select coalesce(sum(h.frp_mw), 0) from " ~ hotspots
) }}
union all
{{ scalars_differ(
  'zone_fire_risk_level_off_its_signals',
  "select count(*) from " ~ mart ~ " where fire_risk_level is not null and element_at(array['low', 'moderate', 'high', 'very_high', 'extreme'], cast(fire_signals as integer) + 1) <> fire_risk_level",
  "select 0"
) }}
{%- if bioguardia_wildfire_reads_telemetry() %}
{%- set hours = source('silver_telemetry', 'bioguardia_telemetry__readings_zone_hour') ~ " as h cross join " ~ calendar ~ " as c where h.value_count > 0 and h.event_hour >= with_timezone(cast(c.first_day as timestamp(6)), '-03:00') and h.event_hour < with_timezone(cast(c.last_day - interval '1' day as timestamp(6)), '-03:00')" %}
{%- set settled = mart ~ " as m cross join " ~ calendar ~ " as c where m.event_day <= c.last_day - interval '2' day" %}
{%- for check, column, device_type, metric in [('smoke', 'smoke_hours_observed', 'smoke_heat', 'smoke_ppm'), ('wind', 'wind_hours_observed', 'weather', 'wind_speed_ms')] %}
union all
{{ scalars_differ(
  'zone_fire_risk_' ~ check ~ '_hours',
  "select coalesce(sum(m." ~ column ~ "), 0) from " ~ settled,
  "select count(*) from " ~ hours ~ " and h.device_type = '" ~ device_type ~ "' and h.metric = '" ~ metric ~ "'"
) }}
{%- endfor %}
union all
{{ scalars_differ(
  'zone_fire_risk_smoke_alert_hours',
  "select coalesce(sum(m.smoke_alert_hours), 0) from " ~ settled,
  "select count(*) from " ~ hours ~ " and h.device_type = 'smoke_heat' and h.metric = 'smoke_ppm' and h.value_max >= " ~ var('bioguardia_fire_smoke_ppm')
) }}
{%- endif %}
