{{ gold_table_config('bioguardia_shared', 'bioguardia_time_spine_hour') }}
{{ config(tags=['gold_static']) }}

-- Hour time spine of the BioGuardia metrics (ODP-140), for the hour grain of
-- mart_bioguardia_patrol_coverage (local -03:00 hours, as the mart). Same
-- range and build rules as bioguardia_time_spine_day.
select date_add('hour', h, cast(d as timestamp(6))) as hour_start
from unnest(sequence(date '2015-01-01', date '2035-12-31', interval '1' day)) as days (d)
cross join unnest(sequence(0, 23)) as hours (h)
