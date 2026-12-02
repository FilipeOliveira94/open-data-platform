# BioGuardia Gold

Epic issue: [ODP-124](https://github.com/FilipeOliveira94/open-data-platform/issues/124) · Slug: `bioguardia-gold`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

BioGuardia Gold answers the agency's use cases from reconciled data.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. It holds the Phase 11 reconciliation, the Gold marts and the BioGuardia live run.
- Gold answers the four use cases (wildfire, watershed, biodiversity, restoration) and field operations, each with a documented grain.
- Reconciliation reports every planted defect, with exact decimal totals, between systems and between batch and stream.
- 2026-12-02: the live run fixes and redeploys any site page that disagrees with its result (absorbs the retired Phase 11 documentation issue #108).

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- Depends on `bioguardia-ingest` for Silver and on `security-privacy` for PII protection before Gold publishes anything about people.

## Limitations

- Aggregates only on the site; no single-person location.

## Risks

- A wrong or unreconciled published number (`hi:published-numbers`).
