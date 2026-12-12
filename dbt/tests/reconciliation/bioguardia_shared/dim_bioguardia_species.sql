{{ keys_differ(
  'dim_bioguardia_species',
  "select species_id as key_value from " ~ ref('dim_bioguardia_species'),
  "select species_id as key_value from " ~ source('silver', 'bioguardia_ops__species')
) }}
