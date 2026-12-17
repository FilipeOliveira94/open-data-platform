{{ gold_table_config('bioguardia_reconciliation', 'mart_bioguardia_fine_reconciliation') }}

-- Reconciliation R3 (ODP-101): infraction notices against finance payments
-- by class, exact BRL. A full table each build: a payment posted today can
-- reclassify a notice issued weeks ago (Filipe, 2026-12-13). The classes
-- and their rules are in dbt/macros/bioguardia_fines.sql. Unmatched
-- payments are one row (notices 0). ops_as_of and finance_as_of are the
-- last export dates landed in Silver for each source, so a reader knows the
-- state the classes describe. No per-notice amount leaves this query.
with {{ bioguardia_fine_classes() }},

as_of as (
  select
    (select max(export_date) from {{ source('silver', 'bioguardia_ops__export_manifest') }}) as ops_as_of,
    (select max(export_date) from {{ source('silver', 'bioguardia_finance__export_manifest') }}) as finance_as_of
)

select
  c.reconciliation_class,
  sum(c.notices) as notices,
  sum(c.payments) as payments,
  sum(c.refunds) as refunds,
  cast(sum(c.due_brl) as decimal(38, 2)) as due_brl,
  cast(sum(c.paid_brl) as decimal(38, 2)) as paid_brl,
  cast(sum(c.refunded_brl) as decimal(38, 2)) as refunded_brl,
  a.ops_as_of,
  a.finance_as_of
from fine_classes as c
cross join as_of as a
group by c.reconciliation_class, a.ops_as_of, a.finance_as_of
