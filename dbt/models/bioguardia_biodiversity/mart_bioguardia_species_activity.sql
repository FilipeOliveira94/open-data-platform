{{ gold_incremental_table_config(
    'bioguardia_biodiversity', 'mart_bioguardia_species_activity',
    ['zone_id', 'week_start', 'method', 'species_id'], 'week_start', 'week'
) }}
-- depends_on: {{ ref('gold_pending_changes') }}

-- Species activity per zone, week and method (acoustic or camera_trap).
-- Acoustic: classifier segments with sound_class 'species' (never
-- human_voice). Camera trap: images without people where the species was
-- found; individuals is the sum of the classifier's counts. Each device-day
-- counts under the zone of the device's Type 2 version at the end of that
-- local day (ODP-175, bioguardia_device_as_of); a device-day with no version
-- (never registered, before its first version, from its delete on) counts
-- under zone 'unknown'.
with devices as (
  select device_id, zone_id, valid_from, valid_to
  from {{ source('silver_scd2', 'bioguardia_ops__devices_scd2') }}
),

acoustic as (
  select
    _event_day as event_day,
    device_id,
    species_id,
    count(*) as detections,
    cast(null as bigint) as individuals
  from {{ source('silver', 'bioguardia_ops__acoustic_detections') }}
  where {{ gold_day_predicate('_event_day') }}
    and sound_class = 'species'
    and species_id is not null
  group by _event_day, device_id, species_id
),

camera_species as (
  select
    i._event_day as event_day,
    i.device_id,
    i.image_id,
    camera_detection.species_id,
    camera_detection.individuals
  from {{ source('silver', 'bioguardia_ops__camera_trap_images') }} as i
  cross join {{ bioguardia_camera_detections('i.detections') }}
  where {{ gold_day_predicate('i._event_day') }}
    and not i.is_human
    and camera_detection.label = 'animal'
    and camera_detection.species_id is not null
),

camera as (
  select
    event_day,
    device_id,
    species_id,
    count(distinct image_id) as detections,
    sum(individuals) as individuals
  from camera_species
  group by event_day, device_id, species_id
),

daily as (
  select 'acoustic' as method, * from acoustic
  union all
  select 'camera_trap' as method, * from camera
)

select
  coalesce(d.zone_id, 'unknown') as zone_id,
  {{ bioguardia_week('x.event_day') }} as week_start,
  x.method,
  x.species_id,
  sum(x.detections) as detection_count,
  sum(x.individuals) as individual_count,
  count(distinct x.device_id) as device_count,
  count(distinct x.event_day) as active_days
from daily as x
cross join {{ bioguardia_devices_scd2_ready() }} as ready
left join devices as d
  on {{ bioguardia_device_as_of('d', 'x', 'event_day') }}
where ready.ok
group by 1, 2, 3, 4
