{{ gold_table_config('bioguardia_restoration', 'mart_bioguardia_planting_survival') }}

-- Planting survival per zone, species, planting month and check (30, 90 and
-- 365 days), seedling-weighted over the lots that had the check (ODP-157).
-- Full table: planting_lots is a change table (one current row per lot), so
-- a later check updates the lot and the next build restates its row.
-- surviving_seedlings is the exact sum of seedlings x survival; survival_pct
-- is the double ratio of the exact sums (P3-18). A lot with seedlings_count
-- <= 0 (a flagged contract violation) stays in lots_planted and
-- seedlings_planted but leaves the weights (Filipe, 2026-12-12). A survival
-- value outside 0 to 100 passes through (findings list it). A lot whose
-- planted_on is null or did not parse belongs to no month (a finding).
with lots as (
  select
    coalesce(zone_id, 'unknown') as zone_id,
    coalesce(species_id, 'unknown') as species_id,
    cast(date_trunc('month', _event_day) as date) as planted_month,
    seedlings_count,
    survival_pct_30d,
    survival_pct_90d,
    survival_pct_365d
  from {{ source('silver', 'bioguardia_ops__planting_lots') }}
  where _event_day is not null
),

checks as (
  select
    l.zone_id,
    l.species_id,
    l.planted_month,
    c.check_day,
    l.seedlings_count,
    case
      when l.seedlings_count > 0 then
        case c.check_day
          when 30 then l.survival_pct_30d
          when 90 then l.survival_pct_90d
          else l.survival_pct_365d
        end
    end as weighted_survival_pct
  from lots as l
  cross join (values 30, 90, 365) as c (check_day)
)

select
  zone_id,
  species_id,
  planted_month,
  check_day,
  count(*) as lots_planted,
  sum(seedlings_count) as seedlings_planted,
  count(weighted_survival_pct) as lots_checked,
  coalesce(sum(case when weighted_survival_pct is not null then seedlings_count end), 0) as seedlings_checked,
  sum(seedlings_count * weighted_survival_pct * decimal '0.01') as surviving_seedlings,
  cast(sum(seedlings_count * weighted_survival_pct) as double)
    / nullif(cast(sum(case when weighted_survival_pct is not null then seedlings_count end) as double), 0)
    as survival_pct
from checks
group by zone_id, species_id, planted_month, check_day
