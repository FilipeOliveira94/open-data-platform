{# Carbon stock against Silver: every dated survey once, every sample once at
   its latest result_version, and the measured samples. The densities are
   doubles; the live check compares them with a reference at a stated
   precision. #}
{%- set mart = ref('mart_bioguardia_carbon_stock') -%}
{%- set samples = bioguardia_soil_samples(source('silver', 'bioguardia_ops__soil_lab_results')) -%}
{{ scalars_differ(
  'carbon_surveys',
  "select coalesce(sum(surveys), 0) from " ~ mart,
  "select count(*) from " ~ source('silver', 'bioguardia_ops__canopy_surveys') ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'carbon_soil_samples',
  "select coalesce(sum(soil_samples), 0) from " ~ mart,
  "select count(distinct sample_id) from " ~ source('silver', 'bioguardia_ops__soil_lab_results') ~ " where _event_day is not null"
) }}
union all
{{ scalars_differ(
  'carbon_soil_samples_measured',
  "select coalesce(sum(soil_samples_measured), 0) from " ~ mart,
  "select count(*) from " ~ samples ~ " s where s._event_day is not null and s.soil_carbon_mg_ha is not null"
) }}
