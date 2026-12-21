-- Positive control of the device marts' guard (ODP-175): run
-- bioguardia_devices_scd2_behind on planted manifests, audits and written
-- executions and fail unless each case gives its expected answer. A case
-- with no rows of a kind (none) reads an empty relation. The guard's fail()
-- when behind is proven live: a build after a skipped silver-scd2 step fails
-- the device marts and leaves their days pending.
{% set no_manifest = "(select cast(null as varchar) as \"table\", cast(null as date) as export_date, cast(null as integer) as export_version where false)" -%}
{%- set no_audit = "(select cast(null as varchar) as source_id, cast(null as varchar) as dataset, cast(null as varchar) as execution_id, cast(null as varchar) as outcome where false)" -%}
{%- set no_written = "(select cast(null as varchar) as _written_execution where false)" -%}
{%- set cases = [
  ('caught_up', "('devices', date '2026-10-02', 1), ('zones', date '2026-10-03', 1)", "('bioguardia_ops', 'devices', '2026-10-01-v1', 'applied'), ('bioguardia_ops', 'devices', '2026-10-02-v1', 'applied')", "('2026-10-01-v1')", false),
  ('ahead_of_silver', "('devices', date '2026-10-02', 1)", "('bioguardia_ops', 'devices', '2026-10-03-v1', 'applied')", none, false),
  ('written_without_audit_row', "('devices', date '2026-10-02', 1)", "('bioguardia_ops', 'devices', '2026-10-01-v1', 'applied')", "('2026-10-01-v1'), ('2026-10-02-v1')", false),
  ('no_devices_drop', "('zones', date '2026-10-02', 1)", none, none, false),
  ('empty_silver', none, none, none, false),
  ('version_2_of_latest_date', "('devices', date '2026-10-02', 2)", "('bioguardia_ops', 'devices', '2026-10-02-v1', 'applied')", "('2026-10-02-v1')", true),
  ('a_date_behind', "('devices', date '2026-10-03', 1)", "('bioguardia_ops', 'devices', '2026-10-02-v2', 'applied')", none, true),
  ('never_applied', "('devices', date '2026-10-02', 1)", none, none, true),
  ('behind_outcome_is_not_applied', "('devices', date '2026-10-02', 1)", "('bioguardia_ops', 'devices', '2026-10-01-v1', 'applied'), ('bioguardia_ops', 'devices', '2026-10-03-v1', 'behind')", none, true),
  ('other_dataset_does_not_count', "('devices', date '2026-10-02', 1)", "('bioguardia_ops', 'zones', '2026-10-02-v1', 'applied')", none, true),
  ('versions_compare_as_numbers', "('devices', date '2026-10-02', 10)", "('bioguardia_ops', 'devices', '2026-10-02-v9', 'applied')", "('2026-10-02-v9')", true),
] -%}
with answers as (
{%- for name, manifest_rows, audit_rows, written_rows, expected in cases %}
  {%- set manifest = no_manifest if manifest_rows is none else "(select * from (values " ~ manifest_rows ~ ") as t (\"table\", export_date, export_version))" %}
  {%- set audit = no_audit if audit_rows is none else "(select * from (values " ~ audit_rows ~ ") as t (source_id, dataset, execution_id, outcome))" %}
  {%- set written = no_written if written_rows is none else "(select * from (values " ~ written_rows ~ ") as t (_written_execution))" %}
  {% if not loop.first %}union all{% endif %}
  select '{{ name }}' as case_name, {{ 'true' if expected else 'false' }} as expected, scd2_state.behind
  from {{ bioguardia_devices_scd2_behind(manifest, audit, written) }} as scd2_state
{%- endfor %}
)

select case_name as problem
from answers
where behind is distinct from expected
union all
select 'a case returned no row' as problem
where (select count(*) from answers) <> {{ cases | length }}
