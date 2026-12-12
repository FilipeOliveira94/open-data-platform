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
- 2026-12-08 (Filipe, [`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)): batch Gold first. Stage 1 (milestone v0.3.0 BioGuardia batch Gold) holds ODP-103, ODP-101 (R1 and R3) and ODP-138 (deforestation alert response time); Stage 2 (v0.4.0 BioGuardia telemetry in Gold) holds ODP-142 (R2) and ODP-102 (wildfire and watershed). ODP-101 and ODP-102 were split into these batch and stream issues.
- 2026-12-08 (Filipe): PII protection (ODP-97) no longer gates Gold. Gold holds aggregates only and never selects direct identifiers, free text, reporter coordinates, individual tracks, exact sensitive-species coordinates, camera-trap images with people or `human_voice` detections; the BioGuardia Gold boundary test (written by ODP-103, extended by each Gold issue) checks every model. It replaces ODP-103's earlier pseudonym rule.
- 2026-12-11 (Filipe, ODP-103 plan): ODP-103 split into biodiversity and patrol coverage (ODP-103) and restoration and incidents (ODP-157). Marts over BioGuardia append tables are incremental by changed period: one `MERGE` per model over the weeks or days that `silver_audit.changed_days` names, with an applied log in `gold_audit` ([incremental Gold](../architecture/gold-layer.md#incremental-gold-by-changed-period-odp-103)). A week keeps the zone each device had when it was built; a full rebuild restates history with the current zones until ODP-96. Carbon (ODP-157) is computed without wood density. Quarantined rows follow the other sources: flagged rows stay in the marts, and each Gold schema has a quality-findings model. The boundary is one dbt var checked in CI and on the built tables ([boundary](../architecture/gold-layer.md#bioguardia-gold-boundary-odp-103)).
- 2026-12-12 (ODP-103): a row whose event time did not parse has a NULL `_event_day` in Silver, unflagged (ODP-158). Gold leaves it out of the period marts and reports it as an `event_time_unparsed` finding.

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- Depends on `bioguardia-ingest` for Silver. PII protection (`security-privacy`, ODP-97) is deferred; the Gold boundary test stands in for it at the Gold layer.
- `metrics-access` publishes the semantic models and manifests built on these marts for `governed-metrics-mcp`.

## Limitations

- Aggregates only on the site; no single-person location.
- Silver holds the synthetic direct identifiers until ODP-97; only the Gold boundary keeps them out of Gold.
- An incremental week keeps the zone a device had when the week was built; a device that moves zones shows its old weeks under the old zone until a full rebuild (ODP-103, until ODP-96 adds the as-of zone).
- Rows whose event time did not parse are findings, not mart rows, until ODP-158 flags them in Silver.

## Risks

- A wrong or unreconciled published number (`hi:published-numbers`).
