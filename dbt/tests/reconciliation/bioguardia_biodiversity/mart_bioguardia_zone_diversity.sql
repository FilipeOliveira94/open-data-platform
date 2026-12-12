{{ scalars_differ(
  'zone_diversity_detections',
  "select coalesce(sum(detection_count), 0) from " ~ ref('mart_bioguardia_zone_diversity'),
  "select coalesce(sum(detection_count), 0) from " ~ ref('mart_bioguardia_species_activity')
) }}
union all
{{ scalars_differ(
  'zone_diversity_richness',
  "select coalesce(sum(species_richness), 0) from " ~ ref('mart_bioguardia_zone_diversity'),
  "select count(*) from " ~ ref('mart_bioguardia_species_activity')
) }}
