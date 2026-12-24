{# Fires against Silver (ODP-102), counted another way than the mart: every
   signal of a reported day falls inside exactly one fire of its zone, and each
   fire holds the signals between its first and its last. Alerts are compared
   up to two days before the last landed drop: a device uploads up to 25 h
   late, so a later day can gain alerts after the build. #}
{%- set mart = ref('mart_bioguardia_fire_detection') %}
{%- set telemetry = bioguardia_telemetry_readable() %}
{%- set calendar = "(select min(export_date) as first_day, max(export_date) as last_day from " ~ ref('gold_bioguardia_export_days') ~ " where source_id = 'bioguardia_ops')" %}
{%- set signals %}
(
  select 'hotspot' as signal, h.zone_id, h.detected_at as signal_at
  from {{ source('silver', 'bioguardia_ops__fire_hotspots') }} as h
  cross join {{ calendar }} as c
  where h.zone_id is not null and h._event_day between c.first_day and c.last_day
  union all
  select 'report', i.zone_id, i.reported_at
  from {{ source('silver', 'bioguardia_ops__incidents') }} as i
  cross join {{ calendar }} as c
  where i.incident_type = 'wildfire' and i.zone_id is not null and i._event_day between c.first_day and c.last_day
)
{%- endset %}
{%- set recounted %}
select f.fire_id || '|' || cast(count_if(s.signal = 'hotspot') as varchar) || '|' || cast(count_if(s.signal = 'report') as varchar) as key_value
from {{ mart }} as f
left join {{ signals }} as s
  on s.zone_id = f.zone_id and s.signal_at between f.first_signal_at and f.last_signal_at
group by f.fire_id
{%- endset %}
{{ keys_differ(
  'fire_detection_hotspots_and_reports',
  "select fire_id || '|' || cast(hotspot_count as varchar) || '|' || cast(report_count as varchar) as key_value from " ~ mart,
  recounted
) }}
union all
{{ keys_differ(
  'fire_detection_totals',
  "select cast(coalesce(sum(hotspot_count + report_count), 0) as varchar) as key_value from " ~ mart,
  "select cast(count(*) as varchar) as key_value from " ~ signals ~ " as s"
) }}
union all
{{ keys_differ(
  'fire_detection_fires_too_close',
  "select f.fire_id as key_value from " ~ mart ~ " as f inner join " ~ mart ~ " as g on g.zone_id = f.zone_id and g.first_signal_at > f.first_signal_at and g.first_signal_at <= f.last_signal_at + interval '" ~ var('bioguardia_fire_gap_hours') ~ "' hour",
  "select cast(null as varchar) as key_value where false"
) }}
{%- if telemetry %}
{%- set alerts %}
(
  select a.zone_id, a.signal_at
  from {{ bioguardia_fire_alerts(source('silver_telemetry_marts', 'bioguardia_telemetry__alerts')) }} as a
  cross join {{ calendar }} as c
  where a.zone_id is not null and a.event_day between c.first_day and c.last_day - interval '2' day
)
{%- endset %}
union all
{{ keys_differ(
  'fire_detection_alerts',
  "select fire_id || '|' || cast(alert_count as varchar) || '|' || coalesce(cast(first_alert_at as varchar), 'none') as key_value from " ~ mart ~ " as f cross join " ~ calendar ~ " as c where " ~ bioguardia_local_day('f.last_signal_at') ~ " <= c.last_day - interval '2' day",
  "select f.fire_id || '|' || cast(count(a.signal_at) as varchar) || '|' || coalesce(cast(min(a.signal_at) as varchar), 'none') as key_value from " ~ mart ~ " as f cross join " ~ calendar ~ " as c left join " ~ alerts ~ " as a on a.zone_id = f.zone_id and a.signal_at between f.first_signal_at and f.last_signal_at where " ~ bioguardia_local_day('f.last_signal_at') ~ " <= c.last_day - interval '2' day group by f.fire_id"
) }}
union all
{{ keys_differ(
  'fire_detection_alerts_outside_a_fire',
  "select a.zone_id as key_value from " ~ alerts ~ " as a where not exists (select 1 from " ~ mart ~ " as f where f.zone_id = a.zone_id and a.signal_at between f.first_signal_at and f.last_signal_at)",
  "select cast(null as varchar) as key_value where false"
) }}
{%- endif %}
