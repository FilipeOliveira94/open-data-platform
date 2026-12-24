-- Positive control of the telemetry marts' days (ODP-204): run
-- gold_local_day_fingerprints on planted file parts, drops and device versions
-- and fail unless each day is reported, marked provisional and changed as
-- expected. Each case is compared with the case `base`:
--   drops 11-25 and 11-27 landed, 11-26 rejected; a finance drop of 11-29 does
--   not count; files on 11-24 (before the first drop) to 11-28; gauge g1 moves
--   from z1 to z2 at 14:00 on 11-27.
-- In `day`, N is a day that is not reported, P a provisional one, F a final
-- one; a day with another fingerprint than in `base` is in lower case.
{% set drops = "('bioguardia_ops', date '2026-11-25', true), ('bioguardia_ops', date '2026-11-26', false), ('bioguardia_ops', date '2026-11-27', true), ('bioguardia_finance', date '2026-11-29', true)" -%}
{%- set files = "(date '2026-11-24', 'a:1'), (date '2026-11-25', 'a:1'), (date '2026-11-25', 'b:1'), (date '2026-11-26', 'a:1'), (date '2026-11-27', 'a:1'), (date '2026-11-28', 'a:1')" -%}
{%- set versions = "('g1', 'river_gauge', 'z1', timestamp '2026-11-01 00:00:00.000000 -03:00', timestamp '2026-11-27 14:00:00.000000 -03:00'), ('g1', 'river_gauge', 'z2', timestamp '2026-11-27 14:00:00.000000 -03:00', cast(null as timestamp(6) with time zone)), ('s1', 'soil_moisture', 'z1', timestamp '2026-11-01 00:00:00.000000 -03:00', cast(null as timestamp(6) with time zone))" -%}
{%- set cases = [
  ('base', files, drops, versions, true, 'NFFFP'),
  ('same_files_in_another_order', "(date '2026-11-28', 'a:1'), (date '2026-11-27', 'a:1'), (date '2026-11-26', 'a:1'), (date '2026-11-25', 'b:1'), (date '2026-11-25', 'a:1'), (date '2026-11-24', 'a:1')", drops, versions, true, 'NFFFP'),
  ('a_file_changed_on_11_25', files.replace("'b:1'", "'b:2'"), drops, versions, true, 'NfFFP'),
  ('the_drop_of_11_28_landed', files, drops ~ ", ('bioguardia_ops', date '2026-11-28', true)", versions, true, 'NFFFf'),
  ('a_later_drop_landed', files, drops ~ ", ('bioguardia_ops', date '2026-11-28', false), ('bioguardia_ops', date '2026-11-30', true)", versions, true, 'NFFFf'),
  ('the_drop_of_11_26_landed_late', files, drops.replace('false', 'true'), versions, true, 'NFfFP'),
  ('the_last_drop_not_landed_yet', files, drops.replace("date '2026-11-27', true", "date '2026-11-27', false"), versions, true, 'NFppP'),
  ('the_gauge_moved_a_day_earlier', files, drops, versions.replace('11-27 14', '11-26 14'), true, 'NFfFP'),
  ('a_soil_sensor_moved', files, drops, versions.replace("'soil_moisture', 'z1'", "'soil_moisture', 'z9'"), true, 'NFFFP'),
  ('without_provisional_days', files, drops, versions, false, 'NFFFN'),
  ('no_drop_landed', files, drops.replace("true), ('bioguardia_ops'", "false), ('bioguardia_ops'").replace("date '2026-11-27', true", "date '2026-11-27', false"), versions, true, 'NNNNN'),
] -%}
with states as (
{%- for name, parts, landed, scd2, provisional, expected in cases %}
  {% if not loop.first %}union all{% endif %}
  select '{{ name }}' as case_name, d.event_day, d.day_build_id, d.provisional
  from {{ gold_local_day_fingerprints(
    "(select * from (values " ~ parts ~ ") as t (event_day, part))",
    "(select * from (values " ~ landed ~ ") as t (source_id, export_date, drop_landed))",
    "(select * from (values " ~ scd2 ~ ") as t (device_id, device_type, zone_id, valid_from, valid_to))",
    provisional,
    'river_gauge'
  ) }} as d
{%- endfor %}
),

expected as (
  select * from (values
{%- for name, parts, landed, scd2, provisional, expected in cases %}
    ('{{ name }}', '{{ expected }}'){% if not loop.last %},{% endif %}
{%- endfor %}
  ) as t (case_name, days)
),

answers as (
  select
    e.case_name,
    e.days as expected,
    array_join(array_agg(
      case
        when s.event_day is null then 'N'
        when s.day_build_id = b.day_build_id then if(s.provisional, 'P', 'F')
        else if(s.provisional, 'p', 'f')
      end
      order by c.event_day
    ), '') as days
  from expected as e
  cross join unnest(sequence(date '2026-11-24', date '2026-11-28')) as c (event_day)
  left join states as s on s.case_name = e.case_name and s.event_day = c.event_day
  left join states as b on b.case_name = 'base' and b.event_day = c.event_day
  group by e.case_name, e.days
)

select case_name as problem, expected, days
from answers
where days is distinct from expected
