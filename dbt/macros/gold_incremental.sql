{#
  Incremental Gold by changed period (ODP-103). Reused by later Gold issues.

  Silver records the event days each write can change in
  silver_audit.changed_days (ODP-149). An incremental Gold model:

  1. lists its driver datasets in schema.yml (config.meta.gold_drivers, as
     "<source_id>.<dataset>") and its period in its config
     (gold_period_column, gold_grain: 'day' or 'week');
  2. declares `-- depends_on: {{ ref('gold_pending_changes') }}`, which holds
     the changed_days rows each model has not applied yet; that table is
     rebuilt once at the start of a build and stays fixed during it;
  3. filters its Silver reads with gold_day_predicate('<day column>');
  4. uses incremental_strategy='replace_periods': one MERGE replaces the
     changed periods (update changed rows, insert new keys, delete keys the
     period no longer has), one Iceberg commit;
  5. runs gold_record_applied() as a post-hook, which logs the rows it applied
     in gold_audit.gold_applied_changes. A failure between the MERGE and the
     log only re-applies the same periods next time, with the same result.

  A first build (no table), a full refresh, or a pending row with
  scope = 'table' (a Silver rebuild or first write) replaces every period.
  The statements carry model, schema, column and dataset names, run labels
  and dates only, never a row value (AGENTS.md section 8).

  dbt-trino unit tests carry no model config and no graph.nodes: a macro that
  reads model config returns early when `not execute or not is_incremental()`,
  and graph-derived SQL goes through a macro a test can override.
#}

{# The config of an incremental Gold model, partitioned by its period. #}
{% macro gold_incremental_table_config(schema_name, table_name, unique_key, period_column, grain) -%}
{{ config(
    schema=schema_name,
    materialized='incremental',
    incremental_strategy='replace_periods',
    unique_key=unique_key,
    on_schema_change='fail',
    gold_period_column=period_column,
    gold_grain=grain,
    post_hook=["{{ gold_record_applied() }}"],
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location(schema_name, table_name) ~ "'",
      "partitioning": "ARRAY['" ~ period_column ~ "']"
    }
) }}
{%- endmacro %}

{% macro gold_applied_log() -%}
  {{ return(api.Relation.create(database=target.database, schema='gold_audit', identifier='gold_applied_changes')) }}
{%- endmacro %}

{% macro gold_create_applied_log() -%}
create table if not exists {{ gold_applied_log() }} (
  model_name varchar,
  run_label varchar,
  source_id varchar,
  dataset varchar,
  scope varchar,
  event_day date,
  applied_at timestamp(6) with time zone
)
with (
  format = 'PARQUET',
  location = '{{ gold_location('gold_audit', 'gold_applied_changes') }}'
)
{%- endmacro %}

{# Driver datasets of every replace_periods model: {model: [(source, dataset)]}. #}
{% macro gold_incremental_drivers() -%}
  {%- set found = {} -%}
  {%- if execute -%}
    {%- for node in graph.nodes.values() -%}
      {%- if node.resource_type == 'model' and node.config.get('incremental_strategy') == 'replace_periods' -%}
        {%- set drivers = (node.config.get('meta') or {}).get('gold_drivers') or [] -%}
        {%- if not drivers -%}
          {%- do exceptions.raise_compiler_error('model ' ~ node.name ~ ' uses replace_periods without meta.gold_drivers') -%}
        {%- endif -%}
        {%- set pairs = [] -%}
        {%- for driver in drivers -%}
          {%- do pairs.append(driver.split('.', 1)) -%}
        {%- endfor -%}
        {%- do found.update({node.name: pairs}) -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}
  {{ return(found) }}
{%- endmacro %}

{# The drivers as rows (model_name, source_id, dataset). A unit test has no
   graph, so it overrides this macro with fixed rows. #}
{% macro gold_drivers_sql() -%}
  {%- set drivers = gold_incremental_drivers() -%}
  {%- set rows = [] -%}
  {%- for model_name, pairs in drivers.items() -%}
    {%- for pair in pairs -%}
      {%- do rows.append("select '" ~ model_name ~ "' as model_name, '" ~ pair[0] ~ "' as source_id, '" ~ pair[1] ~ "' as dataset") -%}
    {%- endfor -%}
  {%- endfor -%}
  {%- if rows -%}
    {{ rows | join('\n  union all\n  ') }}
  {%- else -%}
    select cast(null as varchar) as model_name, cast(null as varchar) as source_id, cast(null as varchar) as dataset where false
  {%- endif -%}
{%- endmacro %}

{#
  What the current model must rebuild:
  {'all': bool, 'days': [iso dates], 'periods': [iso dates]}.
  Read from gold_pending_changes, which is fixed during the build, so the
  model SQL, the strategy and the post-hook see the same set.
#}
{% macro gold_changed_periods() -%}
  {#- The parser and unit tests see no model config, so the grain is read
      only for an incremental run. -#}
  {%- if not execute or not is_incremental() -%}
    {{ return({'all': true, 'days': [], 'periods': []}) }}
  {%- endif -%}
  {%- set grain = config.require('gold_grain') -%}
  {%- if grain not in ('day', 'week') -%}
    {%- do exceptions.raise_compiler_error('gold_grain must be day or week, not ' ~ grain) -%}
  {%- endif -%}
  {%- set span = 6 if grain == 'week' else 0 -%}
  {%- set query -%}
    with pending as (
      select scope, event_day
      from {{ ref('gold_pending_changes') }}
      where model_name = '{{ model.name }}'
    ),
    periods as (
      select distinct cast(date_trunc('{{ grain }}', event_day) as date) as period
      from pending
      where scope = 'day' and event_day is not null
    )
    select 'table' as kind, cast(null as varchar) as value
    from pending
    where scope <> 'day' or event_day is null
    union all
    select 'period', cast(period as varchar) from periods
    union all
    select 'day', cast(d as varchar)
    from periods
    cross join unnest(sequence(period, period + interval '{{ span }}' day, interval '1' day)) as t (d)
  {%- endset -%}
  {%- set rows = run_query(query).rows -%}
  {%- set kinds = rows | map(attribute=0) | list -%}
  {%- if 'table' in kinds -%}
    {{ return({'all': true, 'days': [], 'periods': []}) }}
  {%- endif -%}
  {%- set days = [] -%}
  {%- set periods = [] -%}
  {%- for row in rows -%}
    {%- if row[0] == 'day' -%}{%- do days.append(row[1]) -%}{%- endif -%}
    {%- if row[0] == 'period' -%}{%- do periods.append(row[1]) -%}{%- endif -%}
  {%- endfor -%}
  {{ return({'all': false, 'days': days | sort, 'periods': periods | sort}) }}
{%- endmacro %}

{% macro _gold_in_dates(column, dates) -%}
  {%- if dates | length == 0 -%}
    false
  {%- else -%}
    {{ column }} in ({% for d in dates %}date '{{ d }}'{% if not loop.last %}, {% endif %}{% endfor %})
  {%- endif -%}
{%- endmacro %}

{# Filter for a Silver day column: the days of the changed periods. A row with
   no day (its event time did not parse) belongs to no period: the domain's
   findings model reports it as a contract violation (ODP-158). #}
{% macro gold_day_predicate(column) -%}
  {%- set changed = gold_changed_periods() -%}
  {%- if changed['all'] -%}
    {{ column }} is not null
  {%- else -%}
    {{ _gold_in_dates(column, changed['days']) }}
  {%- endif -%}
{%- endmacro %}

{# Filter on the model's own period column (for reading a Gold parent). #}
{% macro gold_period_predicate(column) -%}
  {%- set changed = gold_changed_periods() -%}
  {%- if changed['all'] -%}
    true
  {%- else -%}
    {{ _gold_in_dates(column, changed['periods']) }}
  {%- endif -%}
{%- endmacro %}

{% macro gold_record_applied() -%}
insert into {{ gold_applied_log() }}
select model_name, run_label, source_id, dataset, scope, event_day, current_timestamp
from {{ ref('gold_pending_changes') }}
where model_name = '{{ model.name }}'
{%- endmacro %}

{# The custom incremental strategy (dbt resolves get_incremental_<name>_sql).
   Every unique_key column must be NOT NULL: the MERGE matches keys with `=`,
   so a NULL key never matches and each re-apply would add its row again. A
   model coalesces or filters its keys and declares not_null on each. #}
{% macro get_incremental_replace_periods_sql(arg_dict) -%}
  {%- set period_column = config.require('gold_period_column') -%}
  {%- set changed = gold_changed_periods() -%}
  {%- if not changed['all'] and changed['periods'] | length == 0 -%}
    {# Nothing pending for this model: no statement touches the table. #}
    select 0 as nothing_pending
  {%- else -%}
    {%- set target_scope = 'true' if changed['all'] else _gold_in_dates('dbt_internal_old.' ~ adapter.quote(period_column), changed['periods']) -%}
{{ gold_replace_merge_sql(arg_dict, target_scope) }}
  {%- endif -%}
{%- endmacro %}

{# The MERGE that replaces every target row inside `target_scope` (SQL over
   dbt_internal_old) with the source rows: update changed rows, insert new
   keys, delete keys the source no longer has. One Iceberg commit. Shared by
   replace_periods and replace_days (macros/bioguardia_stream.sql). #}
{% macro gold_replace_merge_sql(arg_dict, target_scope) -%}
  {%- set target = arg_dict['target_relation'] -%}
  {%- set source = arg_dict['temp_relation'] -%}
  {%- set unique_key = arg_dict['unique_key'] -%}
  {%- set dest_columns = arg_dict['dest_columns'] -%}
  {%- set keys = [unique_key] if unique_key is string else unique_key -%}
  {%- if not keys -%}
    {%- do exceptions.raise_compiler_error('a replacing MERGE needs unique_key on ' ~ model.name) -%}
  {%- endif -%}
  {%- set names = dest_columns | map(attribute='name') | list -%}
  {%- set values = [] -%}
  {%- for name in names -%}
    {%- if name not in keys -%}{%- do values.append(name) -%}{%- endif -%}
  {%- endfor -%}
merge into {{ target }} as dbt_internal_dest
using (
  select {% for c in dest_columns %}{{ adapter.quote(c.name) }}, {% endfor %}false as dbt_internal_delete
  from {{ source }}
  union all
  select {% for c in dest_columns -%}
    {%- if c.name in keys -%}dbt_internal_old.{{ adapter.quote(c.name) }}{%- else -%}cast(null as {{ c.data_type }}){%- endif -%}, {% endfor %}true
  from {{ target }} as dbt_internal_old
  where {{ target_scope }}
    and not exists (
      select 1 from {{ source }} as dbt_internal_new
      where {% for k in keys %}dbt_internal_new.{{ adapter.quote(k) }} = dbt_internal_old.{{ adapter.quote(k) }}{% if not loop.last %} and {% endif %}{% endfor %}
    )
) as dbt_internal_source
on {% for k in keys %}dbt_internal_source.{{ adapter.quote(k) }} = dbt_internal_dest.{{ adapter.quote(k) }}{% if not loop.last %} and {% endif %}{% endfor %}
when matched and dbt_internal_source.dbt_internal_delete then delete
{%- if values %}
when matched and ({% for v in values %}dbt_internal_source.{{ adapter.quote(v) }} is distinct from dbt_internal_dest.{{ adapter.quote(v) }}{% if not loop.last %} or {% endif %}{% endfor %})
  then update set {% for v in values %}{{ adapter.quote(v) }} = dbt_internal_source.{{ adapter.quote(v) }}{% if not loop.last %}, {% endif %}{% endfor %}
{%- endif %}
when not matched and not dbt_internal_source.dbt_internal_delete
  then insert ({% for c in dest_columns %}{{ adapter.quote(c.name) }}{% if not loop.last %}, {% endif %}{% endfor %})
  values ({% for c in dest_columns %}dbt_internal_source.{{ adapter.quote(c.name) }}{% if not loop.last %}, {% endif %}{% endfor %})
{%- endmacro %}
