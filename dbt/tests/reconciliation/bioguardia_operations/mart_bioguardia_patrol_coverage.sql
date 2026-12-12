{{ scalars_differ(
  'patrol_coverage_fixes',
  "select coalesce(sum(fix_count), 0) from " ~ ref('mart_bioguardia_patrol_coverage'),
  "select count(*) from " ~ source('silver', 'bioguardia_ops__patrol_track_points') ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'patrol_coverage_patrol_hours',
  "select coalesce(sum(patrol_count), 0) from " ~ ref('mart_bioguardia_patrol_coverage'),
  "select count(*) from (select distinct t.patrol_id, coalesce(p.zone_id, 'unknown'), date_trunc('hour', t.recorded_at at time zone '-03:00') from " ~ source('silver', 'bioguardia_ops__patrol_track_points') ~ " t left join " ~ source('silver', 'bioguardia_ops__patrols') ~ " p on p.patrol_id = t.patrol_id where t._event_day is not null) h"
) }}
