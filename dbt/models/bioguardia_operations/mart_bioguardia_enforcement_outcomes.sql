{{ gold_table_config('bioguardia_operations', 'mart_bioguardia_enforcement_outcomes') }}

-- Infraction notices and their fines per reserve, issued month, infraction
-- type, offender type and current status (ODP-157). fine_amount_brl is the
-- exact decimal sum (P3-18); a flagged fine (a negative amount) stays in it,
-- and the operations findings list it. The reserve comes from the notice's
-- incident; a notice whose incident is not in Silver (deleted as a merged
-- duplicate, or never delivered) counts under reserve unknown
-- (incident_unknown finding). No offender name or document (Gold boundary).
-- A notice whose issued_on did not parse belongs to no month.
with notices as (
  select
    n.incident_id,
    cast(date_trunc('month', n._event_day) as date) as issued_month,
    coalesce(n.infraction_type, 'unknown') as infraction_type,
    coalesce(n.offender_type, 'unknown') as offender_type,
    coalesce(n.status, 'unknown') as status,
    n.fine_amount_brl
  from {{ source('silver', 'bioguardia_ops__infraction_notices') }} as n
  where n._event_day is not null
)

select
  coalesce(i.reserve_id, 'unknown') as reserve_id,
  n.issued_month,
  n.infraction_type,
  n.offender_type,
  n.status,
  count(*) as notices,
  sum(n.fine_amount_brl) as fine_amount_brl
from notices as n
left join {{ source('silver', 'bioguardia_ops__incidents') }} as i
  on i.incident_id = n.incident_id
group by 1, 2, 3, 4, 5
