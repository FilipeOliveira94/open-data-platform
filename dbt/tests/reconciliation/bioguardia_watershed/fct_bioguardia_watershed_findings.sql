{{ scalars_differ(
  'watershed_device_unknown',
  "select count(*) from " ~ ref('fct_bioguardia_watershed_findings') ~ " where reason = 'device_unknown'",
  "(select count(distinct device_id || '|' || cast(event_day as varchar)) from " ~ ref('mart_bioguardia_river_gauge_hours') ~ " where zone_id = 'unknown') + (select count(distinct event_day) from " ~ ref('mart_bioguardia_soil_drought') ~ " where zone_id = 'unknown')"
) }}
union all
{{ scalars_differ(
  'watershed_zone_unknown',
  "select count(*) from " ~ ref('fct_bioguardia_watershed_findings') ~ " where reason = 'zone_unknown'",
  "(select count(distinct m.device_id || '|' || cast(m.event_day as varchar)) from " ~ ref('mart_bioguardia_river_gauge_hours') ~ " as m left join " ~ ref('dim_bioguardia_zones') ~ " as z on z.zone_id = m.zone_id where m.zone_id <> 'unknown' and z.zone_id is null) + (select count(*) from " ~ ref('mart_bioguardia_soil_drought') ~ " as m left join " ~ ref('dim_bioguardia_zones') ~ " as z on z.zone_id = m.zone_id where m.zone_id <> 'unknown' and z.zone_id is null)"
) }}
