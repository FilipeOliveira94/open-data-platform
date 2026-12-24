{{ gold_table_config('gold_audit', 'gold_bioguardia_export_days') }}

-- The calendar the BioGuardia models read while a build runs (ODP-201). It is
-- written early, so it can name a day the marts do not have yet: readers use
-- mart_bioguardia_export_days, which a build writes last.
--
-- One export date per source, every date from the first to the last landed
-- drop. A drop that failed its manifest checks landed nothing, so its date has
-- no manifest row in Silver and shows here as drop_landed = false. Gold never
-- fills that date (docs/BIOGUARDIA.md, "Data available").
--
-- telemetry_held, the same on every row: the build that wrote these days left
-- a telemetry mart at its last result (ODP-204, macros/
-- bioguardia_telemetry.sql), so the record of loaded days names none of them
-- anew. The telemetry marts read this table, so a build that writes it also
-- reaches them.
with manifest as (
  select 'bioguardia_ops' as source_id, export_date, export_version, table_count, "rows"
  from {{ source('silver', 'bioguardia_ops__export_manifest') }}
  union all
  select 'bioguardia_finance', export_date, export_version, table_count, "rows"
  from {{ source('silver', 'bioguardia_finance__export_manifest') }}
),

landed as (
  select
    source_id,
    export_date,
    max(export_version) as export_version,
    max(table_count) as tables_in_drop,
    count(*) as tables_landed,
    sum("rows") as rows_landed
  from manifest
  group by source_id, export_date
),

bounds as (
  select source_id, min(export_date) as first_date, max(export_date) as last_date
  from landed
  group by source_id
),

spine as (
  select b.source_id, d.export_date
  from bounds as b
  cross join unnest(sequence(b.first_date, b.last_date, interval '1' day)) as d (export_date)
)

select
  s.source_id,
  s.export_date,
  l.export_date is not null as drop_landed,
  l.export_version,
  l.tables_in_drop,
  coalesce(l.tables_landed, 0) as tables_landed,
  coalesce(l.rows_landed, 0) as rows_landed,
  {{ 'true' if bioguardia_telemetry_marts_held() else 'false' }} as telemetry_held
from spine as s
left join landed as l
  on l.source_id = s.source_id
  and l.export_date = s.export_date
