# What this platform is for

Read this before you ask Filipe a product or scope question. If a principle here answers it, decide, and name the principle in the plan and the PR. Ask when none does, or when two disagree. A plan rated Hi or Lg still stops for his approval.

Rules for the work are in [AGENTS.md](../AGENTS.md), decisions in the [ADRs](decisions/README.md) and the [epic docs](epics), and what comes next in the [roadmap](../ROADMAP.md).

## Purpose

A number in a report should have a path you can follow, from the source to the person who uses it. The platform builds that path in the open, with parts anyone can run on one PC.

## Who it serves, in this order

1. **The AI projects built on it.** `governed-metrics-mcp` answers questions from Gold metrics, and `pipeline-oncall-agent` diagnoses failed runs. Their [interfaces](BIOGUARDIA.md#interfaces-for-the-ai-projects) come first when two uses compete for a milestone.
2. **The reader of the [report site](epics/report-site.md),** who wants to see results and how they were checked.

Whoever operates the platform needs to find out why a run failed ([observability](epics/observability.md)).

## Principles

1. **A published number comes from a recorded run and is checked against its source.** What was not verified is not claimed. ([AGENTS.md §8](../AGENTS.md#8-security-and-cost), [report site](epics/report-site.md#decisions))
2. **A wrong row is never dropped in silence.** It is counted. Where a dataset has a contract, the contract says whether Silver keeps an invalid row with a flag or leaves it out; a row without its key is always left out. Such a row does not stop the build by itself, but a contract that fails the whole file does, and so does a dbt test at error level, such as a unique key. A gap is shown, never filled. ([ADR-0013](decisions/0013-data-contracts.md), [contracts](architecture/data-contracts.md#silver-handling-of-quarantined-records-p3-07), [BioGuardia](BIOGUARDIA.md#data-available), [ODP-138](epics/bioguardia-gold.md#decisions))
3. **Publish only what the source supports.** Each metric decides what a missing part means, and says so. Carbon stock has no total when a part is missing. Drought has no level whose limit was not confirmed. A day the stream did not cover is a finding, not a zero. Fire risk does count only the signals it observed, and shows how many hours were observed. ([ODP-157, ODP-204, ODP-142](epics/bioguardia-gold.md#decisions), [fire risk](architecture/gold-layer.md#wildfire-odp-102))
4. **A day is the day the source counts by.** For BioGuardia that is the agency's local day, for its files and for sensor readings and alerts in Gold. A fine has its issue day, a payment its paid day. Only the check for lost telemetry uses the UTC day, because the device counters do. ([ODP-149](epics/bioguardia-ingest.md#decisions), [ODP-204](architecture/gold-layer.md#telemetry-marts-by-local-day-odp-204), [ODP-142](epics/bioguardia-gold.md#decisions); general since ODP-225)
5. **No person in BioGuardia Gold or on the report site.** This Gold holds aggregates and events, such as one row per incident or fire, and never a person's data. The site shows aggregates only. BioGuardia data is synthetic, and Silver holds its made-up identifiers until ODP-97. Older Gold schemas have tables per customer or order from the public Olist files. ([scope rules](BIOGUARDIA.md#scope-rules), [report site](epics/report-site.md#decisions), [security and privacy](epics/security-privacy.md#decisions))
6. **Measure, then take the simplest design that holds.** If the measurement is unclear, take the one that grows with new data, not with history. ([ODP-102](epics/bioguardia-gold.md#decisions); general since ODP-225)
7. **A limit may cost time or space, or leave something out where people can see it.** Accept it and write it in the epic doc. A new limit that could make a shown number wrong is not accepted without Filipe. (Filipe, ODP-225)
8. **The platform runs locally on open source, and outside tools only read.** The report site and CI are on GitHub. ([ADR-0029](decisions/0029-open-source-only-platform.md), [metrics access](epics/metrics-access.md#decisions))

## What it is not

- A cloud service, or a deployment path to one.
- A service for many users.
- A home for real personal data.
- A claim of exactly-once delivery without a written proof.
- A place to try a tool that has no job here.

## What good looks like

- Running a step again changes nothing, and a full rebuild gives what the incremental runs gave.
- Reconciliation finds every defect planted in the synthetic data.
- A failed run leads to its cause and to the tables it affected.
- A reader never sees a partial table ([lakehouse](epics/lakehouse.md#definition)).
- What was not verified or not covered is written down.

Not all of this holds today: the gaps are under "Known limits" in [PROJECT_STATUS.md](../PROJECT_STATUS.md#known-limits) and in the open issues of the [roadmap](../ROADMAP.md), such as the steps that write no lineage events yet (ODP-237) and wrong causes in failure lines (ODP-227).
