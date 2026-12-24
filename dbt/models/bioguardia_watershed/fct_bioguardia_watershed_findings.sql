{{ gold_table_config('bioguardia_watershed', 'fct_bioguardia_watershed_findings') }}

-- Business anomalies of the watershed marts (ODP-204), one row per gauge or
-- zone and local day:
-- - device_unknown: gauge hours, or a soil zone-day, of devices with no
--   devices version at the end of that day (zone 'unknown');
-- - zone_unknown: a zone id that dim_bioguardia_zones lacks (ODP-189), so
--   metrics by reserve or state show the row without one.
-- Contract violations of devices are in the biodiversity findings and are not
-- repeated here; telemetry with an unusable clock is in R2's (ODP-142).
with gauge_days as (
  select device_id, zone_id, event_day
  from {{ ref('mart_bioguardia_river_gauge_hours') }}
  group by device_id, zone_id, event_day
),

found as (
  select
    'device_unknown' as reason,
    'bioguardia_telemetry.river_gauge' as source_dataset,
    cast(event_day as varchar) || '|' || device_id as business_key,
    'device_id' as field,
    'Gauge without a devices version on this day: zone unknown' as detail
  from gauge_days
  where zone_id = 'unknown'
  union all
  select
    'device_unknown',
    'bioguardia_telemetry.soil_moisture',
    cast(event_day as varchar) || '|unknown',
    'device_id',
    'Soil sensors without a devices version on this day: zone unknown, no drought index'
  from {{ ref('mart_bioguardia_soil_drought') }}
  where zone_id = 'unknown'
  union all
  select
    'zone_unknown',
    'bioguardia_telemetry.river_gauge',
    cast(g.event_day as varchar) || '|' || g.device_id,
    'zone_id',
    'Gauge in a zone that is not in zones: no reserve or state'
  from gauge_days as g
  where g.zone_id <> 'unknown'
    and not exists (select 1 from {{ ref('dim_bioguardia_zones') }} as z where z.zone_id = g.zone_id)
  union all
  select
    'zone_unknown',
    'bioguardia_telemetry.soil_moisture',
    cast(s.event_day as varchar) || '|' || s.zone_id,
    'zone_id',
    'Soil sensors in a zone that is not in zones: no reserve or state'
  from {{ ref('mart_bioguardia_soil_drought') }} as s
  where s.zone_id <> 'unknown'
    and not exists (select 1 from {{ ref('dim_bioguardia_zones') }} as z where z.zone_id = s.zone_id)
)

select
  {{ finding_id("array['bioguardia_watershed', reason, source_dataset, business_key]") }} as finding_id,
  'business_anomaly' as issue_class,
  reason,
  source_dataset,
  business_key,
  field,
  detail
from found
