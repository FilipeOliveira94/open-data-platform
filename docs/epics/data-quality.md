# Data quality gates

Epic issue: [ODP-114](https://github.com/FilipeOliveira94/open-data-platform/issues/114) · Slug: `data-quality`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Readers rely only on Silver and Gold tables that passed executable contract checks for schema, quality, freshness and volume.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 10 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) had the goal and acceptance this epic keeps, with the BCB SGS source split into `bcb-sgs`.
- One ODCS v3.2.0 contract per Silver and Gold table becomes schema, quality, freshness and volume checks run by [Data Contract CLI](https://github.com/datacontract/datacontract-cli) against Trino, with a queryable result history (`data_quality.check_results`, counts and names only, no row values) and alerts deduplicated by state transition. ADR-0022 records the choice (planned, ODP-81).
- This repository does not build a contract engine: it adds only the calendar table, the result writer and the alert state.
- Freshness and volume for business-day sources count business days from a `br_banking` calendar table.
- Existing source contracts load unchanged: 18 in `config/contracts/` (the phase-era roadmap said 19, a miscount corrected at the migration).
- The Phase 3 quality gate and quarantine stay as they are ([ADR-0013](../decisions/0013-data-contracts.md), [`phase-3-orchestration.md`](../architecture/phase-3-orchestration.md)).

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- The BCB SGS source (`bcb-sgs`) gives the freshness checks data that arrives on a schedule.
- Alerts go to the terminal, e-mail through Mailpit and a fictional Slack payload; the operational alerts of `observability` stay separate.

## Limitations

- Out of scope: `datacontract dbt sync`, `datacontract publish`, `--include-failed-samples`; migrating the existing source contracts; changing the contract loader, record validation, quarantine, the `transform_lakehouse` tasks, reconciliation or `demo_storefront`; replacing dbt tests; dbt `store_failures`; storing failed rows; checks on streams.

## Risks

- A check result or alert carrying row values (`hi:personal-data`).
- A contract change that changes a published number (`hi:published-numbers`).
