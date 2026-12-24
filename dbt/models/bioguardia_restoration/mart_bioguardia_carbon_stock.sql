{{ gold_table_config('bioguardia_restoration', 'mart_bioguardia_carbon_stock') }}

-- Carbon per zone and month (ODP-157; formula by Filipe, 2026-12-11).
-- Above ground: mean agb_mg_ha of the zone's surveys flown in the month
-- x 0.47 (IPCC default carbon fraction); wood density is not used, as
-- agb_mg_ha is already a biomass estimate. Soil: organic_carbon % x
-- bulk_density g/cm3 x 30 cm per sample at its latest result_version
-- (macro bioguardia_soil_samples), averaged over the samples collected in
-- the month. Stock = density x the zone's current area_ha.
-- Full table: a late lab result or a correction restates its month on the
-- next build. Nothing is carried from another month: a month without a
-- survey has NULL above-ground carbon, and survey_drop_landed says whether
-- the drop of the next month's first day, which carries the month's flights,
-- landed (gold_bioguardia_export_days). Totals need both parts.
with surveys as (
  select
    coalesce(zone_id, 'unknown') as zone_id,
    cast(date_trunc('month', _event_day) as date) as month_start,
    count(*) as surveys,
    count(agb_mg_ha) as surveys_measured,
    sum(agb_mg_ha) as agb_mg_ha_sum
  from {{ source('silver', 'bioguardia_ops__canopy_surveys') }}
  where _event_day is not null
  group by 1, 2
),

soil as (
  select
    zone_id,
    cast(date_trunc('month', _event_day) as date) as month_start,
    count(*) as soil_samples,
    count(soil_carbon_mg_ha) as soil_samples_measured,
    sum(soil_carbon_mg_ha) as soil_carbon_mg_ha_sum
  from {{ bioguardia_soil_samples(source('silver', 'bioguardia_ops__soil_lab_results')) }} as samples
  where _event_day is not null
  group by 1, 2
),

months as (
  select
    coalesce(s.zone_id, l.zone_id) as zone_id,
    coalesce(s.month_start, l.month_start) as month_start,
    coalesce(s.surveys, 0) as surveys,
    -- A flagged survey without agb_mg_ha stays in surveys, not in the mean.
    cast(s.agb_mg_ha_sum * decimal '0.47' as double) / nullif(cast(s.surveys_measured as double), 0) as agb_carbon_density_mg_ha,
    coalesce(l.soil_samples, 0) as soil_samples,
    coalesce(l.soil_samples_measured, 0) as soil_samples_measured,
    cast(l.soil_carbon_mg_ha_sum as double) / nullif(cast(l.soil_samples_measured as double), 0) as soil_carbon_density_mg_ha
  from surveys as s
  full outer join soil as l
    on l.zone_id = s.zone_id
    and l.month_start = s.month_start
),

landed as (
  select export_date, drop_landed
  from {{ ref('gold_bioguardia_export_days') }}
  where source_id = 'bioguardia_ops'
)

select
  m.zone_id,
  m.month_start,
  m.surveys,
  coalesce(d.drop_landed, false) as survey_drop_landed,
  m.agb_carbon_density_mg_ha,
  m.soil_samples,
  m.soil_samples_measured,
  m.soil_carbon_density_mg_ha,
  m.agb_carbon_density_mg_ha + m.soil_carbon_density_mg_ha as total_carbon_density_mg_ha,
  z.area_ha as zone_area_ha,
  m.agb_carbon_density_mg_ha * cast(z.area_ha as double) as agb_carbon_stock_mg,
  m.soil_carbon_density_mg_ha * cast(z.area_ha as double) as soil_carbon_stock_mg,
  (m.agb_carbon_density_mg_ha + m.soil_carbon_density_mg_ha) * cast(z.area_ha as double) as total_carbon_stock_mg
from months as m
left join {{ source('silver', 'bioguardia_ops__zones') }} as z
  on z.zone_id = m.zone_id
left join landed as d
  on d.export_date = date_add('month', 1, m.month_start)
