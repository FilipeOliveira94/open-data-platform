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
- 2026-12-12 (Filipe, ODP-157 plan): restoration and incidents are full tables ([gold layer](../architecture/gold-layer.md#incremental-gold-by-changed-period-odp-103)): incident lifecycle and enforcement outcomes in `bioguardia_operations`, planting survival and carbon stock in `bioguardia_restoration`. Planting survival adds the planting month to the zone and species grain. An incident is resolved when closed or dismissed; `referred_to_police` stays open for the agency. A carbon zone-month with one part only has no total, and no month is filled from another. A flagged negative fine stays in the enforcement sum; a lot with `seedlings_count <= 0` stays in the planted counts and leaves the survival weights.
- 2026-12-12 (Filipe, ODP-138 plan): the alert response mart is one row per alert with its incident and notice, and leaves out offender type, fine amount and notice status (ODP-157's enforcement mart aggregates them). Durations from detection are whole local days (the export has the detection date only); validation to incident is in hours. A failed drop shows per alert as `export_gap_days`. The mart is a full table, because an alert row changes when its incident or notice changes on a later day.
- 2026-12-12 (Filipe, after the ODP-138 live check below): a negative alert duration stays as computed and is a `duration_negative` finding; its range test warns instead of stopping Gold, as D-013 keeps data anomalies in findings.
- 2026-12-12 (Filipe, ODP-138 plan): Stage 1 keeps every person out of BioGuardia Gold, which ships the metrics MCP sooner. The person-grain tables (notices per offender, payments per payer, citizen reports per reporter, patrols per ranger) wait for ODP-97's pseudonyms, in their own issue.
- 2026-12-13 (Filipe, ODP-101 plan): R1 and R3 ship as two PRs of ODP-101 (R1 first). R1 lives in `bioguardia_reconciliation` ([gold layer](../architecture/gold-layer.md#bioguardia-reconciliation-odp-101)): control totals and duplicate keys incremental by execution, and a lineage table that explains every Bronze row Silver does not hold by its Silver rule, with version-2 corrections counted under `superseded_by_version` rather than listed per key. R3 is a full table; its classes add `invalid_amount`, `refunded` and `no_payment` to the issue's six, and the finance generator writes its planted `payment_cases`.
- 2026-12-12 (ODP-103): a row whose event time did not parse has a NULL `_event_day` in Silver, unflagged (ODP-158). Gold leaves it out of the period marts and reports it as an `event_time_unparsed` finding.

## Reports

- 2026-12-12 (ODP-103, live check `scripts/odp_103_gold_check.sh` on fresh volumes): rounds r1 to r7 at scale 0.1 (first build, a run into the next week, a late v2 of 10-01, a run with nothing new plus a forced build, six days at once, a day rejected at landing, a dbt build killed during the species `MERGE` then run again) and r8 at scale 1 (10-15) all passed: 80 checks, 0 failed. Each round compares every mart with a reference over Silver, checks that nothing is left pending, and runs the dbt reconciliation tests. In r7 the killed build committed nothing to species activity, the marks stayed pending, and the retry passed. Incremental dbt build: 13 to 29 s at scale 0.1, 32 s at scale 1 (Bronze 361 s, Silver 641 s). The full rebuild of every BioGuardia model from Silver took 46 s and matched the incremental marts, except effort and occupancy inside the zone-weeks of the 3,378 devices that changed zone across the 6 device snapshots, which the incremental marts keep at their build-time zone by design. Silver holds 416,506 acoustic `human_voice` detections and 26,888 camera images with `is_human`; none reach Gold.

- 2026-12-13 (ODP-157, live check `scripts/odp_157_gold_check.sh` on fresh volumes, seed 7): rounds r1 to r5 at scale 0.1 on dates 09-30 to 11-03 (first build, late lab results that restated 14 earlier zone-months, a run with nothing new plus a forced build that gave the same rows, 11-01 rejected at landing so October has no surveys and nothing is filled, a dbt build killed during the enforcement `CREATE TABLE` then run again, and a failed `CREATE OR REPLACE` that left its table as it was), r6 at scale 1 (11-04), and r7 after the review fix: every new mart equals an independent reference over Silver (exact decimals for fines and surviving seedlings), the dbt reconciliation and unit tests pass, and the new schemas hold no personal or free-text column while Silver holds 1,961 incidents with notes, 1,739 with a reporter id and 242 notices with an offender document. At scale 1 the six models build in 6.6 s together (carbon stock 1.8 s, the slowest), inside a 46 s BioGuardia Gold build, so they stay full tables. With non-consecutive test dates, 209 notices name an incident Silver never received (`incident_unknown`).
- 2026-12-12 (ODP-138, `scripts/odp_103_gold_check.sh` on fresh volumes, seed 7): the alert response mart equalled an independent reference over Silver in every round, from r1 (28 alerts) through r7 (337) at scale 0.1, n1 (459, 10-15..10-21, the first 6 alerts linked to an infraction notice) and the r9 rebuild after the scale-1 drop of 10-22 (738). Reconciliation tests passed each round. A forced build with nothing new gave the same rows (r4). After the 10-12 rejection, 113 pending alerts carried a gap day (r6). One alert links to an incident Silver lacks (`incident_unknown`). Build: 0.35 s for 738 rows at scale 1, so the full table stays. Every genuine link is a `satellite_alert` incident at 0 h from validation (79 of 79). The scale-1 drop re-uses incident ids of the scale-0.1 history (`INC-<date>-<n>`), so 5 alerts linked to patrol, citizen and staff incidents reported before their validation. That is an artifact of mixing scales, and it showed that a negative duration is data, not a build failure: the range tests warn, and each negative is a `duration_negative` finding.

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
- The incident lifecycle is each incident's current state: Silver keeps one row per incident, so the times of earlier statuses (verified, under investigation) are not in Gold (ODP-157).
- Carbon stock uses each zone's current area, like the other BioGuardia marts use the current zone (ODP-157).
- The alert response mart (ODP-138) is rebuilt whole on every Gold build that touches alerts, incidents, notices or the export manifest; the incremental pattern cannot key an alert's period from its incident's or notice's change. Revisit when the rebuild gets slow.
- A pending alert whose validation was in a failed drop stays pending, marked by `export_gap_days`; a drop failing after the last landed date is not yet a known gap.

## Risks

- A wrong or unreconciled published number (`hi:published-numbers`).
