{#
  Reconciliation R3 of the BioGuardia fines (ODP-101): every Silver
  infraction notice against the finance payments that name it, in exact BRL,
  on the current Silver state. The macro writes CTEs, ending in fine_classes:
  one row per notice and one per payment whose notice_id matches no notice.
  Use it as `with {{ bioguardia_fine_classes() }} select ... from
  fine_classes`. Per-notice amounts exist only inside that query:
  mart_bioguardia_fine_reconciliation sums them by class, and
  fct_bioguardia_reconciliation_findings keeps keys and counts. No offender
  or payer column is read.

  Per notice: due = fine_amount_brl (0 when cancelled); paid = non-refund
  payments; refunded = refunds; net = paid - refunded. Silver keeps one row
  per payment_id, so a re-delivered payment counts once. The class is the
  first rule that holds (Filipe, 2026-12-13 and 2026-12-15):
    invalid_amount            fine NULL or negative (a flagged row)
    cancelled notice:
      no_payment              no payment or refund rows
      paid_after_cancellation net > 0: money held after the cancellation
      refunded                net = 0
      refund_without_payment  net < 0: refunds above the payments on record
    open notice:
      no_payment              no rows and status not paid
      matched                 net = due
      overpaid                net > due (duplicate payments included)
      in_transit              status paid, net < due, and the finance drop of
                              the status day (local date of
                              status_changed_at) has not landed
      partial                 net < due otherwise (open installment plans,
                              and a paid status with short payments once its
                              finance day landed or with no status time)
  Per payment: unmatched_payment when its notice_id matches no notice.
  Amounts compare with = on decimals: no tolerance. A payment with a NULL
  amount counts as a row and adds nothing to a sum.
#}
{% macro bioguardia_fine_classes() -%}
fine_notices as (
  select
    notice_id,
    status,
    fine_amount_brl,
    cast(status_changed_at at time zone '-03:00' as date) as status_day
  from {{ source('silver', 'bioguardia_ops__infraction_notices') }}
  where notice_id is not null
),

fine_payments as (
  select
    payment_id,
    notice_id,
    amount_brl,
    coalesce(is_refund, false) as is_refund
  from {{ source('silver', 'bioguardia_finance__fine_payments') }}
),

fine_finance_days as (
  select distinct export_date
  from {{ source('silver', 'bioguardia_finance__export_manifest') }}
),

fine_by_notice as (
  select
    p.notice_id,
    count_if(not p.is_refund) as payments,
    count_if(p.is_refund) as refunds,
    coalesce(sum(case when not p.is_refund then p.amount_brl end), 0) as paid_brl,
    coalesce(sum(case when p.is_refund then p.amount_brl end), 0) as refunded_brl
  from fine_payments as p
  inner join fine_notices as n
    on n.notice_id = p.notice_id
  group by p.notice_id
),

fine_per_notice as (
  select
    n.notice_id,
    n.status,
    n.fine_amount_brl,
    case
      when n.status = 'cancelled' then cast(0 as decimal(14, 2))
      else n.fine_amount_brl
    end as due_brl,
    coalesce(m.payments, 0) as payments,
    coalesce(m.refunds, 0) as refunds,
    coalesce(m.paid_brl, 0) as paid_brl,
    coalesce(m.refunded_brl, 0) as refunded_brl,
    coalesce(m.paid_brl, 0) - coalesce(m.refunded_brl, 0) as net_brl,
    n.status_day is not null and f.export_date is null as status_day_pending
  from fine_notices as n
  left join fine_by_notice as m
    on m.notice_id = n.notice_id
  left join fine_finance_days as f
    on f.export_date = n.status_day
),

fine_classes as (
  select
    'notice' as item,
    notice_id as business_key,
    case
      when fine_amount_brl is null or fine_amount_brl < 0 then 'invalid_amount'
      when status = 'cancelled' then
        case
          when payments + refunds = 0 then 'no_payment'
          when net_brl > 0 then 'paid_after_cancellation'
          when net_brl = 0 then 'refunded'
          else 'refund_without_payment'
        end
      when payments + refunds = 0 and coalesce(status, '') <> 'paid' then 'no_payment'
      when net_brl = due_brl then 'matched'
      when net_brl > due_brl then 'overpaid'
      when status = 'paid' and status_day_pending then 'in_transit'
      else 'partial'
    end as reconciliation_class,
    cast(1 as bigint) as notices,
    payments,
    refunds,
    due_brl,
    paid_brl,
    refunded_brl
  from fine_per_notice

  union all

  select
    'payment',
    p.payment_id,
    'unmatched_payment',
    cast(0 as bigint),
    cast(if(p.is_refund, 0, 1) as bigint),
    cast(if(p.is_refund, 1, 0) as bigint),
    cast(0 as decimal(14, 2)),
    if(p.is_refund, cast(0 as decimal(14, 2)), p.amount_brl),
    if(p.is_refund, p.amount_brl, cast(0 as decimal(14, 2)))
  from fine_payments as p
  left join fine_notices as n
    on n.notice_id = p.notice_id
  where n.notice_id is null
)
{%- endmacro %}
