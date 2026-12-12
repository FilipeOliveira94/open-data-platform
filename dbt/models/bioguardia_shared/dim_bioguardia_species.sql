{{ gold_table_config('bioguardia_shared', 'dim_bioguardia_species') }}

-- One species of the agency's generated reference list, current state.
select
  species_id,
  scientific_name,
  common_name_pt,
  family,
  taxon_group,
  conservation_status,
  assessed_on,
  endemic,
  sensitive_location,
  native_tree,
  wood_density_g_cm3
from {{ source('silver', 'bioguardia_ops__species') }}
