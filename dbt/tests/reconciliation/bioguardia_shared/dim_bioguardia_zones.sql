{{ keys_differ(
  'dim_bioguardia_zones',
  "select zone_id as key_value from " ~ ref('dim_bioguardia_zones'),
  "select zone_id as key_value from " ~ source('silver', 'bioguardia_ops__zones')
) }}
