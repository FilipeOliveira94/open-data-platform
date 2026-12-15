{{ gold_table_config('bioguardia_shared', 'bioguardia_time_spine_day') }}
{{ config(tags=['gold_static']) }}

-- Day time spine of the BioGuardia metrics (ODP-140). MetricFlow reads it for
-- metric_time when a query needs every period, not only the ones with rows.
-- Fixed range: the simulator's world starts on 2015-01-01 (WORLD_START), and
-- the live metric check fails when a mart date falls outside it. No Silver
-- parent, so it builds with the gold_static models (full rebuild or empty
-- gold_shared) or by name.
select cast(day as date) as date_day
from unnest(sequence(date '2015-01-01', date '2035-12-31', interval '1' day)) as t (day)
