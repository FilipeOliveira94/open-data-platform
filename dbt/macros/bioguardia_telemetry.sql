{#
  When a Gold mart may read telemetry Silver, and when it keeps its last
  result (ODP-204). Shared by the watershed marts (ODP-204), the wildfire
  marts (ODP-102) and the record of loaded days (ODP-201).

  Three things can be wrong with telemetry Silver, and none may read as "no
  sensor saw anything":
  - unchecked: a Silver run did not finish or pass its checks. dbt-build
    passes bioguardia_stream_checked = false;
  - partial: some of the tables below exist and others do not;
  - absent, after a mart already held telemetry.
  A mart is then held: it changes nothing. Without any telemetry table a mart
  that never held telemetry builds as on a batch-only stack.

  A mart that reads the silver_telemetry_marts source:
  1. sets config.meta.telemetry_evidence in schema.yml: SQL over its own
     columns, true for a row that only telemetry can give. It answers "did
     this mart hold telemetry", also for a mart that has batch-only rows;
  2. reads those tables only while bioguardia_telemetry_readable(), and an
     empty relation otherwise;
  3. writes nothing while bioguardia_telemetry_held(). replace_local_days
     (macros/gold_local_days.sql) does this by itself;
  4. takes its days from gold_bioguardia_export_days (a ref or a depends_on
     line), which carries the hold to the record of loaded days.
  tests/unit/lakehouse/test_bioguardia_telemetry_marts.py checks 1 and 4.
#}

{# The telemetry Silver tables the marts read. #}
{% macro bioguardia_telemetry_mart_tables() -%}
  {{ return([
    source('silver_telemetry_marts', 'bioguardia_telemetry__readings_device_hour'),
    source('silver_telemetry_marts', 'bioguardia_telemetry__readings_zone_hour'),
    source('silver_telemetry_marts', 'bioguardia_telemetry__alerts')
  ]) }}
{%- endmacro %}

{# 'ready', 'partial' or 'absent'. dbt-build looks once and passes the answer
   (medallion_build.py telemetry_mart_tables), so every mart and the record
   agree although Silver may create a table while the build runs. A dbt run by
   hand looks each time. #}
{% macro bioguardia_telemetry_tables() -%}
  {%- if not execute -%}{{ return('ready') }}{%- endif -%}
  {%- set given = var('bioguardia_telemetry_tables', none) -%}
  {%- if given is not none -%}
    {%- if given not in ('ready', 'partial', 'absent') -%}
      {%- do exceptions.raise_compiler_error('bioguardia_telemetry_tables must be ready, partial or absent') -%}
    {%- endif -%}
    {{ return(given) }}
  {%- endif -%}
  {%- set tables = bioguardia_telemetry_mart_tables() -%}
  {%- set names = [] -%}
  {%- for table in tables -%}{%- do names.append("'" ~ table.identifier ~ "'") -%}{%- endfor -%}
  {%- set query -%}
    select count(*) from {{ tables[0].database }}.information_schema.tables
    where table_schema = '{{ tables[0].schema }}' and table_name in ({{ names | join(', ') }})
  {%- endset -%}
  {%- set found = run_query(query).rows[0][0] | int -%}
  {{ return('absent' if found == 0 else ('ready' if found == tables | length else 'partial')) }}
{%- endmacro %}

{% macro bioguardia_telemetry_checked() -%}
  {{ return(var('bioguardia_stream_checked', true) is sameas true) }}
{%- endmacro %}

{# Whether a model may read the telemetry tables in this build. #}
{% macro bioguardia_telemetry_readable() -%}
  {{ return(bioguardia_telemetry_checked() and bioguardia_telemetry_tables() == 'ready') }}
{%- endmacro %}

{# Whether a built mart keeps its last result. `evidence` is its
   telemetry_evidence. #}
{% macro bioguardia_telemetry_hold(relation, evidence) -%}
  {%- set tables = bioguardia_telemetry_tables() -%}
  {%- if not bioguardia_telemetry_checked() or tables == 'partial' -%}{{ return(true) }}{%- endif -%}
  {%- if tables == 'ready' -%}{{ return(false) }}{%- endif -%}
  {{ return(run_query('select 1 from ' ~ relation ~ ' where ' ~ evidence ~ ' limit 1').rows | length > 0) }}
{%- endmacro %}

{# The same for the current model. A first build and a full refresh are never
   held: they start without telemetry, and a later build adds it. #}
{% macro bioguardia_telemetry_held() -%}
  {%- if not execute or not is_incremental() -%}{{ return(false) }}{%- endif -%}
  {%- set evidence = (model.config.get('meta') or {}).get('telemetry_evidence') -%}
  {%- if not evidence -%}
    {%- do exceptions.raise_compiler_error('model ' ~ model.name ~ ' reads telemetry without meta.telemetry_evidence') -%}
  {%- endif -%}
  {%- set held = bioguardia_telemetry_hold(this, evidence) -%}
  {%- if held -%}
    {%- do log(model.name ~ ': telemetry Silver is unchecked or its tables are missing; last result kept', info=true) -%}
  {%- endif -%}
  {{ return(held) }}
{%- endmacro %}

{# Whether a build holds any telemetry mart: the calendar
   gold_bioguardia_export_days asks this for the record of loaded days. On a
   first build the answer is yes while telemetry is unchecked or partial. #}
{% macro bioguardia_telemetry_marts_held() -%}
  {%- if not execute -%}{{ return(false) }}{%- endif -%}
  {%- if not bioguardia_telemetry_checked() or bioguardia_telemetry_tables() == 'partial' -%}
    {%- do log('Record of loaded days: telemetry Silver is unchecked or partly missing; no new day is named', info=true) -%}
    {{ return(true) }}
  {%- endif -%}
  {%- for node in graph.nodes.values() if node.resource_type == 'model' -%}
    {%- set evidence = (node.config.get('meta') or {}).get('telemetry_evidence') -%}
    {%- if evidence -%}
      {%- set mart = adapter.get_relation(database=node.database, schema=node.schema, identifier=node.alias) -%}
      {%- if mart is not none and bioguardia_telemetry_hold(mart, evidence) -%}
        {%- do log('Record of loaded days: the telemetry tables are gone and ' ~ node.name ~ ' holds their data; no new day is named', info=true) -%}
        {{ return(true) }}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}
  {{ return(false) }}
{%- endmacro %}

{# The strategy of the record of loaded days: one MERGE makes the table equal
   to the model, whose SQL already keeps the named days of a held build. #}
{% macro get_incremental_replace_loaded_days_sql(arg_dict) -%}
{{ gold_replace_merge_sql(arg_dict, 'true') }}
{%- endmacro %}
