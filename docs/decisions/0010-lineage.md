# ADR-0010: Data lineage

| Field | Value |
| --- | --- |
| Status | `approved` |
| Date opened | 2026-10-15 |
| Date decided | 2027-01-01 |
| Owner | Platform architect |
| Index ID | D-010 |
| Related issues | ODP-57 (`P5-04`), ODP-235, ODP-241, ODP-237 |
| Supersedes | — |
| Superseded by | — |

## Context / problem

Lineage must reflect **actual executions**. Static diagrams without emitters are not evidence. Discovery/search UIs are a separate decision ([ADR-0016](0016-data-discovery.md)).

## Decision

Integrate **OpenLineage** only for components with **verified** support, and demonstrate lineage from a real run. Use **dbt** native lineage/docs for analytical models. Optional lineage UIs (Marquez, or DataHub as a lineage consumer) may be evaluated later without blocking Phase 5.

What that came to (Filipe, 2026-12-26 to 28, [epic decisions](../epics/observability.md)):

- **The steps write their own events** in the landing, Bronze, Silver, the Type 2 tables and the quarantine staging, with the official OpenLineage client, from the names in their plans and in Spark's measurements.
- **The official Spark integration is not used.** In a test run, none of its 45 events named an Iceberg table, and a `MERGE` that failed was reported as `COMPLETE`.
- **The official dbt integration names the Gold models**, on a copy of dbt's files without SQL, settings or error texts.
- **There is no lineage server.** The events are JSON objects in a MinIO bucket, kept for 30 days ([lineage events](../architecture/lineage.md)).

## Alternatives considered

| Option | Pros | Cons | Why not (if rejected) |
| --- | --- | --- | --- |
| OpenLineage where verified + dbt lineage (chosen) | Honest, executable evidence; fits open stack | Not all tools emit OpenLineage | — |
| Marquez (OpenLineage backend) | Natural OpenLineage UI/store | Another service to operate | Candidate backend/UI |
| DataHub as lineage UI | Rich graph + discovery overlap | Heavier; overlaps D-016 | Optional later; cross-link discovery |
| Amundsen as lineage UI | Discovery-oriented | Lineage depth varies; overlaps D-016 | Optional later |
| dbt docs / lineage only | Simple for Gold | Misses Spark/ingest/CDC paths | Insufficient alone |
| Static architecture diagrams as “lineage” | Easy | Not tied to real runs | Rejected as evidence |

## Consequences and trade-offs

- Document gaps when a component lacks OpenLineage support instead of faking emitters.
- Discovery platforms (D-016) may consume lineage but do not replace emitters.
- A new step or a new write path has to name its own tables. Nothing finds them by itself, except the Silver inputs that Spark measures and the models of dbt.
- Lineage stops at the table. It does not say which columns or rows.
- The other landings and the telemetry steps have no events yet ([ODP-237](https://github.com/FilipeOliveira94/open-data-platform/issues/237)), and the CDC and telemetry streams are out of scope.

## Evidence / validation

Real runs on fresh volumes, with the checks and their results in [lineage events](../architecture/lineage.md#checks): the landing (ODP-235, 2026-12-27 and 28), Bronze and Silver (ODP-241, 2026-12-28), and one run from the raw objects to Gold, followed back to the landing files through its events (ODP-57, 2027-01-01).

## Revisit when

No supported OpenLineage path for a critical component; narrow the claim and document the gap.
