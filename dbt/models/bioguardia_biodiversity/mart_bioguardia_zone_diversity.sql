{{ gold_incremental_table_config(
    'bioguardia_biodiversity', 'mart_bioguardia_zone_diversity',
    ['zone_id', 'week_start', 'method'], 'week_start', 'week'
) }}
-- depends_on: {{ ref('gold_pending_changes') }}

-- Diversity per zone, week and method from mart_bioguardia_species_activity:
-- species richness and the Shannon index H = -sum(p * ln p), p being a
-- species' share of the zone-week's detections of that method. Methods are
-- never mixed: acoustic segments and camera images are different units.
-- days_landed counts the ops drops landed in the week; a week with a failed
-- drop shows fewer (gold_bioguardia_export_days has the dates).
with activity as (
  select zone_id, week_start, method, species_id, detection_count
  from {{ ref('mart_bioguardia_species_activity') }}
  where {{ gold_period_predicate('week_start') }}
),

totals as (
  select zone_id, week_start, method, sum(detection_count) as detection_count, count(*) as species_richness
  from activity
  group by zone_id, week_start, method
),

shares as (
  select
    a.zone_id,
    a.week_start,
    a.method,
    cast(a.detection_count as double) / cast(t.detection_count as double) as share
  from activity as a
  inner join totals as t
    on t.zone_id = a.zone_id
    and t.week_start = a.week_start
    and t.method = a.method
),

landed as (
  select {{ bioguardia_week('export_date') }} as week_start, count(*) as days_landed
  from {{ ref('gold_bioguardia_export_days') }}
  where source_id = 'bioguardia_ops' and drop_landed
  group by 1
)

select
  t.zone_id,
  t.week_start,
  t.method,
  t.species_richness,
  t.detection_count,
  -- Rounded to 9 decimals: the sum's float order differs between builds
  -- (up to 1e-13), and an unrounded value would differ between an
  -- incremental week and a rebuild, and make every re-apply update the row.
  round(0.0 - sum(s.share * ln(s.share)), 9) as shannon_index,
  coalesce(max(l.days_landed), 0) as days_landed
from totals as t
inner join shares as s
  on s.zone_id = t.zone_id
  and s.week_start = t.week_start
  and s.method = t.method
left join landed as l
  on l.week_start = t.week_start
group by t.zone_id, t.week_start, t.method, t.species_richness, t.detection_count
