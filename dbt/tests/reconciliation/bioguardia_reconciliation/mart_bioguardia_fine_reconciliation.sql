{# R3 (ODP-101): the classes add up to Silver exactly. Every notice is in one
   class; every payment and refund is counted once, matched to a notice or
   unmatched; the fines, payments and refunds sum to Silver's decimals. #}
{% set mart = ref('mart_bioguardia_fine_reconciliation') %}
{% set notices = source('silver', 'bioguardia_ops__infraction_notices') %}
{% set payments = source('silver', 'bioguardia_finance__fine_payments') %}
{{ scalars_differ(
  'mart_bioguardia_fine_reconciliation_notices',
  "select coalesce(sum(notices), 0) from " ~ mart,
  "select count(*) from " ~ notices ~ " where notice_id is not null"
) }}
union all
{{ scalars_differ(
  'mart_bioguardia_fine_reconciliation_payment_rows',
  "select coalesce(sum(payments + refunds), 0) from " ~ mart,
  "select count(*) from " ~ payments
) }}
union all
{{ scalars_differ(
  'mart_bioguardia_fine_reconciliation_due',
  "select coalesce(sum(due_brl), 0) from " ~ mart,
  "select coalesce(sum(fine_amount_brl), 0) from " ~ notices ~ " where notice_id is not null and coalesce(status, '') <> 'cancelled'"
) }}
union all
{{ scalars_differ(
  'mart_bioguardia_fine_reconciliation_paid',
  "select coalesce(sum(paid_brl), 0) from " ~ mart,
  "select coalesce(sum(amount_brl), 0) from " ~ payments ~ " where not coalesce(is_refund, false)"
) }}
union all
{{ scalars_differ(
  'mart_bioguardia_fine_reconciliation_refunded',
  "select coalesce(sum(refunded_brl), 0) from " ~ mart,
  "select coalesce(sum(amount_brl), 0) from " ~ payments ~ " where coalesce(is_refund, false)"
) }}
