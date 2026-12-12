{{ gold_table_config('bioguardia_shared', 'dim_bioguardia_zones') }}

-- One monitoring zone with its reserve, current state (Type 1). No centroid
-- coordinates and no reserve manager (Gold boundary, ODP-103).
select
  z.zone_id,
  z.zone_code,
  z.zone_type,
  z.area_ha,
  z.elevation_m,
  z.fire_risk_class,
  z.reserve_id,
  r.reserve_name,
  r.category as reserve_category,
  r.uf,
  r.municipality_code as reserve_municipality_code,
  r.municipality_name as reserve_municipality_name,
  r.protection_tier
from {{ source('silver', 'bioguardia_ops__zones') }} as z
left join {{ source('silver', 'bioguardia_ops__reserves') }} as r
  on r.reserve_id = z.reserve_id
