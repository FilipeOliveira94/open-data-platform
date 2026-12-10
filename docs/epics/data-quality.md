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
- 2026-12-10 ([ODP-148](https://github.com/FilipeOliveira94/open-data-platform/issues/148)): `stage-quarantine` is incremental.
  - `lakehouse_state.quarantine_stagings` records each staged sidecar: key, ETag of the bytes read, `silver_action`, and finding count.
  - A run lists `quarantine/` (keys and ETags only) and reads only new sidecars and replaced ones: a new ETag, or a contract whose `silver_action` changed.
  - One `MERGE` keyed by `(quarantine_object_key, sidecar_line)` writes them. In the same commit it deletes the findings of sidecars that are gone from raw, and the lines a replacement no longer has.
  - A run with nothing new commits nothing. The registry is written after the Spark commit.
  - `--full-rebuild` restages everything with one `CREATE OR REPLACE`. So does an empty registry, or a findings table that is missing or lacks `sidecar_line`.
  - Both statements end with `assert_true` on the table count against the registry.

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- The BCB SGS source (`bcb-sgs`) gives the freshness checks data that arrives on a schedule.
- Alerts go to the terminal, e-mail through Mailpit and a fictional Slack payload; the operational alerts of `observability` stay separate.

## Limitations

- Out of scope: `datacontract dbt sync`, `datacontract publish`, `--include-failed-samples`; migrating the existing source contracts; changing the contract loader, record validation, quarantine, the `transform_lakehouse` tasks, reconciliation or `demo_storefront`; replacing dbt tests; dbt `store_failures`; storing failed rows; checks on streams.
- Incremental quarantine staging (ODP-148) keeps the findings of an unchanged sidecar as they were staged. A change to how a finding line becomes a row (`quarantine_stage.parse_finding_line`) needs `make live-rebuild`, as a contract version change does. The listing and the registry read still grow with the number of sidecars (metadata only); the `MERGE` scans the unpartitioned findings table. Running `stage-quarantine` from `make` while the DAG runs is not proven safe.

## Risks

- A check result or alert carrying row values (`hi:personal-data`).
- A contract change that changes a published number (`hi:published-numbers`).
