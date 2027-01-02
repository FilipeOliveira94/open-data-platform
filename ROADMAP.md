# Roadmap

Attributes only. Scope and acceptance live in each GitHub issue; order lives in milestones and issue dependencies (within a milestone: dependencies first, then issue number). Rules: `~/.agents/claude/frameworks/epics.md`. The phase-era roadmap, with its legacy IDs (P0-01 … P11-19, R1-01 …), is frozen in [`docs/history/ROADMAP-phases.md`](docs/history/ROADMAP-phases.md). The BioGuardia work order is in [`docs/BIOGUARDIA.md`](docs/BIOGUARDIA.md).

## Epics

| Epic | Issue | Doc |
| --- | --- | --- |
| cdc-streaming | [ODP-113](https://github.com/FilipeOliveira94/open-data-platform/issues/113) | [docs/epics/cdc-streaming.md](docs/epics/cdc-streaming.md) |
| lakehouse | [ODP-116](https://github.com/FilipeOliveira94/open-data-platform/issues/116) | [docs/epics/lakehouse.md](docs/epics/lakehouse.md) |
| data-quality | [ODP-114](https://github.com/FilipeOliveira94/open-data-platform/issues/114) | [docs/epics/data-quality.md](docs/epics/data-quality.md) |
| bcb-sgs | [ODP-115](https://github.com/FilipeOliveira94/open-data-platform/issues/115) | [docs/epics/bcb-sgs.md](docs/epics/bcb-sgs.md) |
| observability | [ODP-117](https://github.com/FilipeOliveira94/open-data-platform/issues/117) | [docs/epics/observability.md](docs/epics/observability.md) |
| footprint | [ODP-118](https://github.com/FilipeOliveira94/open-data-platform/issues/118) | [docs/epics/footprint.md](docs/epics/footprint.md) |
| ci-testing | [ODP-119](https://github.com/FilipeOliveira94/open-data-platform/issues/119) | [docs/epics/ci-testing.md](docs/epics/ci-testing.md) |
| security-privacy | [ODP-120](https://github.com/FilipeOliveira94/open-data-platform/issues/120) | [docs/epics/security-privacy.md](docs/epics/security-privacy.md) |
| exploration-bi | [ODP-121](https://github.com/FilipeOliveira94/open-data-platform/issues/121) | [docs/epics/exploration-bi.md](docs/epics/exploration-bi.md) |
| report-site | [ODP-122](https://github.com/FilipeOliveira94/open-data-platform/issues/122) | [docs/epics/report-site.md](docs/epics/report-site.md) |
| bioguardia-ingest | [ODP-123](https://github.com/FilipeOliveira94/open-data-platform/issues/123) | [docs/epics/bioguardia-ingest.md](docs/epics/bioguardia-ingest.md) |
| bioguardia-gold | [ODP-124](https://github.com/FilipeOliveira94/open-data-platform/issues/124) | [docs/epics/bioguardia-gold.md](docs/epics/bioguardia-gold.md) |
| metrics-access | [ODP-137](https://github.com/FilipeOliveira94/open-data-platform/issues/137) | [docs/epics/metrics-access.md](docs/epics/metrics-access.md) |

## v0.5.0 Traceable pipeline failures

Value: a failed run can be traced from its structured logs and lineage to its cause, its affected tables and a runbook. Decisions for the whole milestone: [`docs/epics/observability.md`](docs/epics/observability.md#decisions).

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-54](https://github.com/FilipeOliveira94/open-data-platform/issues/54) | Structured logging conventions | observability | infrastructure | v0.5.0 Traceable pipeline failures | Hi/- | Md/- | Planned |
| [ODP-55](https://github.com/FilipeOliveira94/open-data-platform/issues/55) | Prometheus and Grafana local stack | observability | infrastructure | v0.5.0 Traceable pipeline failures | Med/- | Md/- | Planned |
| [ODP-56](https://github.com/FilipeOliveira94/open-data-platform/issues/56) | Pipeline metrics and dashboards | observability | infrastructure | v0.5.0 Traceable pipeline failures | Med/- | Md/- | Planned |
| [ODP-57](https://github.com/FilipeOliveira94/open-data-platform/issues/57) | OpenLineage where supported | observability | infrastructure | v0.5.0 Traceable pipeline failures | Hi/- | Md/- | Planned |
| [ODP-59](https://github.com/FilipeOliveira94/open-data-platform/issues/59) | Alerts and runbooks | observability | infrastructure | v0.5.0 Traceable pipeline failures | Med/- | Sm/- | Planned |
| [ODP-217](https://github.com/FilipeOliveira94/open-data-platform/issues/217) | Runbooks for pipeline failures | observability | infrastructure | v0.5.0 Traceable pipeline failures | Lo/- | Md/- | Planned |
| [ODP-218](https://github.com/FilipeOliveira94/open-data-platform/issues/218) | Read-only access for the pipeline on-call agent | metrics-access | security | v0.5.0 Traceable pipeline failures | Hi/- | Md/- | Planned |
| [ODP-219](https://github.com/FilipeOliveira94/open-data-platform/issues/219) | Failure line in landing and telemetry steps | observability | infrastructure | v0.5.0 Traceable pipeline failures | Med/- | Md/- | Planned |
| [ODP-220](https://github.com/FilipeOliveira94/open-data-platform/issues/220) | Stream service log in MinIO | observability | infrastructure | v0.5.0 Traceable pipeline failures | Hi/- | Sm/- | Planned |
| [ODP-221](https://github.com/FilipeOliveira94/open-data-platform/issues/221) | A task stopped from Airflow leaves its step running | lakehouse | fix | v0.5.0 Traceable pipeline failures | Hi/- | Md/- | Planned |
| [ODP-223](https://github.com/FilipeOliveira94/open-data-platform/issues/223) | A stopped dbt step leaves its statement running in Trino | lakehouse | fix | v0.5.0 Traceable pipeline failures | Hi/- | Md/- | Planned |
| [ODP-235](https://github.com/FilipeOliveira94/open-data-platform/issues/235) | OpenLineage events: the writer and BioGuardia landing | observability | infrastructure | v0.5.0 Traceable pipeline failures | Hi/- | Lg/- | Planned |
| [ODP-236](https://github.com/FilipeOliveira94/open-data-platform/issues/236) | Per-task Spark lines out of the kept service log | observability | optimization | v0.5.0 Traceable pipeline failures | Med/- | Sm/- | Planned |
| [ODP-241](https://github.com/FilipeOliveira94/open-data-platform/issues/241) | OpenLineage events for Bronze and Silver | observability | infrastructure | v0.5.0 Traceable pipeline failures | Hi/- | Lg/- | Planned |
| [ODP-255](https://github.com/FilipeOliveira94/open-data-platform/issues/255) | Spark logs of the batch jobs at WARN | observability | fix | v0.5.0 Traceable pipeline failures | Med/- | Sm/- | Planned |
| [ODP-252](https://github.com/FilipeOliveira94/open-data-platform/issues/252) | Trino and Airflow accounts for the pipeline on-call agent | metrics-access | security | v0.5.0 Traceable pipeline failures | Hi/- | Md/- | Planned |

## Later

Unscheduled work, no milestone, by type.

### Fixes

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-129](https://github.com/FilipeOliveira94/open-data-platform/issues/129) | Fresh-stack bootstrap: Olist staged CSVs and the coverage ledger | ci-testing | fix | - | Med/- | Sm/- | Planned |
| [ODP-135](https://github.com/FilipeOliveira94/open-data-platform/issues/135) | Race in the interleaved-transactions CDC integration test | cdc-streaming | fix | - | Lo/- | Sm/- | Planned |
| [ODP-181](https://github.com/FilipeOliveira94/open-data-platform/issues/181) | Work-root prune keeps streaming checkpoints | cdc-streaming | fix | - | Med/- | Sm/- | Planned |
| [ODP-182](https://github.com/FilipeOliveira94/open-data-platform/issues/182) | Manual runs of the CDC DAGs fail to render | cdc-streaming | fix | - | Med/- | Sm/- | Planned |
| [ODP-162](https://github.com/FilipeOliveira94/open-data-platform/issues/162) | Contracts: state that lots, soil results and notices have no hard deletes | bioguardia-ingest | fix | - | Lo/- | Sm/- | Planned |
| [ODP-243](https://github.com/FilipeOliveira94/open-data-platform/issues/243) | Contracts: state that deforestation alerts have no hard deletes | bioguardia-ingest | fix | - | Lo/- | Sm/- | Planned |
| [ODP-191](https://github.com/FilipeOliveira94/open-data-platform/issues/191) | Telemetry Silver accepts a clock 2 hours ahead during a gateway replay | bioguardia-ingest | fix | - | Med/- | Sm/- | Planned |
| [ODP-193](https://github.com/FilipeOliveira94/open-data-platform/issues/193) | Live metric check times out on naive occupancy | metrics-access | fix | - | Lo/- | Sm/- | Planned |
| [ODP-214](https://github.com/FilipeOliveira94/open-data-platform/issues/214) | Gold: telemetry marts build over more than 100 days | bioguardia-gold | fix | - | Hi/- | Sm/- | Planned |
| [ODP-227](https://github.com/FilipeOliveira94/open-data-platform/issues/227) | Failure line names the wrong cause when Trino stops during dbt | observability | fix | - | Med/- | Sm/- | Planned |
| [ODP-230](https://github.com/FilipeOliveira94/open-data-platform/issues/230) | A full rebuild can leave rows of a removed execution in the R1 tables | bioguardia-gold | fix | - | Med/- | Sm/- | Planned |
| [ODP-249](https://github.com/FilipeOliveira94/open-data-platform/issues/249) | dbt unit tests: one test misses an input, so make dbt-unit fails | data-quality | fix | - | Lo/- | Sm/- | Planned |

### Planned Features

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-48](https://github.com/FilipeOliveira94/open-data-platform/issues/48) | Streaming resilience scenarios | cdc-streaming | planned | - | Hi/- | Md/- | Planned |
| [ODP-49](https://github.com/FilipeOliveira94/open-data-platform/issues/49) | Batch path regression check | cdc-streaming | planned | - | Med/- | Sm/- | Planned |
| [ODP-50](https://github.com/FilipeOliveira94/open-data-platform/issues/50) | SCD Type 2 history | cdc-streaming | planned | - | Hi/- | Lg/- | Planned |
| [ODP-69](https://github.com/FilipeOliveira94/open-data-platform/issues/69) | Write-audit-publish for Silver and Gold | lakehouse | planned | - | Hi/- | Lg/- | Planned |
| [ODP-74](https://github.com/FilipeOliveira94/open-data-platform/issues/74) | JupyterLab exploration notebooks | exploration-bi | planned | - | Med/- | Md/- | Planned |
| [ODP-76](https://github.com/FilipeOliveira94/open-data-platform/issues/76) | Dashboards as code on verified Gold marts | exploration-bi | planned | - | Hi/- | Md/- | Planned |
| [ODP-83](https://github.com/FilipeOliveira94/open-data-platform/issues/83) | Source contract in ODCS and adapter | data-quality | planned | - | Med/- | Md/- | Planned |
| [ODP-84](https://github.com/FilipeOliveira94/open-data-platform/issues/84) | Incremental ingestion of BCB SGS | bcb-sgs | planned | - | Hi/- | Md/- | Planned |
| [ODP-85](https://github.com/FilipeOliveira94/open-data-platform/issues/85) | Bronze, Silver, and Gold for BCB SGS | bcb-sgs | planned | - | Hi/- | Md/- | Planned |
| [ODP-86](https://github.com/FilipeOliveira94/open-data-platform/issues/86) | Table contracts | data-quality | planned | - | Med/- | Md/- | Planned |
| [ODP-87](https://github.com/FilipeOliveira94/open-data-platform/issues/87) | `data_quality.check_results` table | data-quality | planned | - | Med/- | Md/- | Planned |
| [ODP-88](https://github.com/FilipeOliveira94/open-data-platform/issues/88) | `check_contracts` DAG | data-quality | planned | - | Med/- | Md/- | Planned |
| [ODP-89](https://github.com/FilipeOliveira94/open-data-platform/issues/89) | Alerts and runbook | data-quality | planned | - | Med/- | Md/- | Planned |
| [ODP-90](https://github.com/FilipeOliveira94/open-data-platform/issues/90) | Failure scenarios | data-quality | planned | - | Med/- | Md/- | Planned |
| [ODP-105](https://github.com/FilipeOliveira94/open-data-platform/issues/105) | Orchestration and outage drills | bioguardia-ingest | planned | - | Hi/- | Md/- | Planned |
| [ODP-134](https://github.com/FilipeOliveira94/open-data-platform/issues/134) | Gold marts over the CDC stream tables | cdc-streaming | planned | - | Hi/- | Md/- | Planned |
| [ODP-160](https://github.com/FilipeOliveira94/open-data-platform/issues/160) | BioGuardia Gold: person-grain tables on ODP-97 pseudonyms | bioguardia-gold | planned | - | Hi/- | Lg/- | Planned |

### Optimizations

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-60](https://github.com/FilipeOliveira94/open-data-platform/issues/60) | Expire Iceberg snapshots and delete orphan Parquet | footprint | optimization | - | Hi/- | Md/- | Planned |
| [ODP-100](https://github.com/FilipeOliveira94/open-data-platform/issues/100) | Data skew: measure and mitigate | footprint | optimization | - | Med/- | Md/- | Planned |
| [ODP-104](https://github.com/FilipeOliveira94/open-data-platform/issues/104) | Telemetry storage maintenance | bioguardia-ingest | optimization | - | Hi/- | Md/- | Planned |

### Infrastructure

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-64](https://github.com/FilipeOliveira94/open-data-platform/issues/64) | CI: Python lint/tests hardening | ci-testing | infrastructure | - | Med/- | Sm/- | Planned |
| [ODP-65](https://github.com/FilipeOliveira94/open-data-platform/issues/65) | CI: dbt checks | ci-testing | infrastructure | - | Med/- | Md/- | Planned |
| [ODP-66](https://github.com/FilipeOliveira94/open-data-platform/issues/66) | Isolated integration test job | ci-testing | infrastructure | - | Med/- | Md/- | Planned |
| [ODP-67](https://github.com/FilipeOliveira94/open-data-platform/issues/67) | Resilience test evidence | ci-testing | infrastructure | - | Med/- | Md/- | Planned |
| [ODP-75](https://github.com/FilipeOliveira94/open-data-platform/issues/75) | Superset in local Compose | exploration-bi | infrastructure | - | Med/- | Md/- | Planned |
| [ODP-127](https://github.com/FilipeOliveira94/open-data-platform/issues/127) | Separate PostgreSQL server for OLTP sources | security-privacy | infrastructure | - | Hi/- | Md/- | Planned |
| [ODP-168](https://github.com/FilipeOliveira94/open-data-platform/issues/168) | Per-worktree Compose stack: container names and host ports | ci-testing | infrastructure | - | Med/- | Md/- | Planned |
| [ODP-225](https://github.com/FilipeOliveira94/open-data-platform/issues/225) | Verify skill and product principles for agents | ci-testing | infrastructure | - | Hi/- | Sm/- | Planned |
| [ODP-226](https://github.com/FilipeOliveira94/open-data-platform/issues/226) | Split an Lg plan only when a part stands on its own | ci-testing | infrastructure | - | Hi/- | Sm/- | Planned |
| [ODP-237](https://github.com/FilipeOliveira94/open-data-platform/issues/237) | OpenLineage events for telemetry and the other landings | observability | infrastructure | - | Med/- | Md/- | Planned |

### Security

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-68](https://github.com/FilipeOliveira94/open-data-platform/issues/68) | Security checks | security-privacy | security | - | Hi/- | Md/- | Planned |
| [ODP-97](https://github.com/FilipeOliveira94/open-data-platform/issues/97) | PII protection | security-privacy | security | - | Hi/- | Lg/- | Planned |
| [ODP-155](https://github.com/FilipeOliveira94/open-data-platform/issues/155) | Bind host-published ports to loopback | security-privacy | security | - | Med/- | Sm/- | Planned |

### Visibility

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-51](https://github.com/FilipeOliveira94/open-data-platform/issues/51) | Site update: Phase 4 | report-site | visibility | - | Med/- | Sm/- | Planned |
| [ODP-61](https://github.com/FilipeOliveira94/open-data-platform/issues/61) | Site update: Phase 5 | report-site | visibility | - | Hi/- | Sm/- | Planned |
| [ODP-70](https://github.com/FilipeOliveira94/open-data-platform/issues/70) | Site update: Phase 6 | report-site | visibility | - | Med/- | Sm/- | Planned |
| [ODP-78](https://github.com/FilipeOliveira94/open-data-platform/issues/78) | Site update: Phase 8 | report-site | visibility | - | Hi/- | Sm/- | Planned |
| [ODP-91](https://github.com/FilipeOliveira94/open-data-platform/issues/91) | Site update: Phase 10 | report-site | visibility | - | Med/- | Sm/- | Planned |
| [ODP-106](https://github.com/FilipeOliveira94/open-data-platform/issues/106) | Site update: Phase 11 | report-site | visibility | - | Hi/- | Sm/- | Planned |

### Maintenance

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-47](https://github.com/FilipeOliveira94/open-data-platform/issues/47) | Semantics documentation (batch vs stream) | cdc-streaming | maintenance | - | Lo/- | Sm/- | Planned |
| [ODP-77](https://github.com/FilipeOliveira94/open-data-platform/issues/77) | Exploration, BI, ops, and site boundaries | exploration-bi | maintenance | - | Lo/- | Sm/- | Planned |

### Research

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-52](https://github.com/FilipeOliveira94/open-data-platform/issues/52) | CDC live run and consistency check | cdc-streaming | research | - | Med/- | Md/- | Planned |
| [ODP-58](https://github.com/FilipeOliveira94/open-data-platform/issues/58) | Local resource footprint and cost to run | footprint | research | - | Med/- | Md/- | Planned |
| [ODP-62](https://github.com/FilipeOliveira94/open-data-platform/issues/62) | Observability and footprint live run and consistency check | observability | research | - | Med/- | Md/- | Planned |
| [ODP-71](https://github.com/FilipeOliveira94/open-data-platform/issues/71) | CI and security live run and consistency check | ci-testing | research | - | Med/- | Sm/- | Planned |
| [ODP-73](https://github.com/FilipeOliveira94/open-data-platform/issues/73) | Notebook and BI compatibility PoC | exploration-bi | research | - | Med/- | Md/- | Planned |
| [ODP-79](https://github.com/FilipeOliveira94/open-data-platform/issues/79) | Exploration and BI live run and consistency check | exploration-bi | research | - | Med/- | Md/- | Planned |
| [ODP-81](https://github.com/FilipeOliveira94/open-data-platform/issues/81) | ADR-0022: Adopt Data Contract CLI and ODCS v3.2.0 for table contracts | data-quality | research | - | Med/- | Sm/- | Planned |
| [ODP-82](https://github.com/FilipeOliveira94/open-data-platform/issues/82) | ADR-0023: Frequently updated open-licensed source for contract SLAs (BCB SGS daily series) | bcb-sgs | research | - | Hi/- | Sm/- | Planned |
| [ODP-92](https://github.com/FilipeOliveira94/open-data-platform/issues/92) | Contracts live run and consistency check | data-quality | research | - | Med/- | Md/- | Planned |
| [ODP-107](https://github.com/FilipeOliveira94/open-data-platform/issues/107) | BioGuardia live run and consistency check | bioguardia-gold | research | - | Med/- | Md/- | Planned |

## Delivered

One table per closed milestone, newest first.

### v0.4.0 BioGuardia telemetry in Gold

Value: the BioGuardia telemetry stream reaches Silver, SCD Type 2 calibration and reconciled Gold for wildfire and watershed (Stage 2). Its last issue, ODP-205, closes with its PR.

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-96](https://github.com/FilipeOliveira94/open-data-platform/issues/96) | SCD Type 2 dimensions from daily snapshots | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-98](https://github.com/FilipeOliveira94/open-data-platform/issues/98) | Telemetry stream to Bronze | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-99](https://github.com/FilipeOliveira94/open-data-platform/issues/99) | Telemetry Silver and hourly aggregates | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-102](https://github.com/FilipeOliveira94/open-data-platform/issues/102) | Gold: wildfire | bioguardia-gold | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-142](https://github.com/FilipeOliveira94/open-data-platform/issues/142) | Reconciliation: stream completeness (R2) | bioguardia-gold | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-158](https://github.com/FilipeOliveira94/open-data-platform/issues/158) | Silver: flag timestamps and dates that do not parse | bioguardia-ingest | fix | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-173](https://github.com/FilipeOliveira94/open-data-platform/issues/173) | SCD Type 2 rules and as-of join | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-174](https://github.com/FilipeOliveira94/open-data-platform/issues/174) | SCD Type 2 Spark writer | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-175](https://github.com/FilipeOliveira94/open-data-platform/issues/175) | Gold device weeks use the as-of zone | bioguardia-gold | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Md | Delivered |
| [ODP-176](https://github.com/FilipeOliveira94/open-data-platform/issues/176) | Generator reserves updated_at never goes backwards | bioguardia-ingest | fix | v0.4.0 BioGuardia telemetry in Gold | Lo/Lo | Sm/Sm | Delivered |
| [ODP-187](https://github.com/FilipeOliveira94/open-data-platform/issues/187) | BioGuardia Gold history at one scale | bioguardia-gold | infrastructure | v0.4.0 BioGuardia telemetry in Gold | Med/Med | Lg/Lg | Delivered |
| [ODP-188](https://github.com/FilipeOliveira94/open-data-platform/issues/188) | Contracts: flag BioGuardia values outside their valid range | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-189](https://github.com/FilipeOliveira94/open-data-platform/issues/189) | Silver: flag BioGuardia references to species or zones that do not exist | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Md | Delivered |
| [ODP-190](https://github.com/FilipeOliveira94/open-data-platform/issues/190) | Carbon stock metrics use each zone's latest measured month | metrics-access | fix | v0.4.0 BioGuardia telemetry in Gold | Med/Med | Sm/Sm | Delivered |
| [ODP-196](https://github.com/FilipeOliveira94/open-data-platform/issues/196) | Contracts: flag BioGuardia dates outside a plausible range | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-199](https://github.com/FilipeOliveira94/open-data-platform/issues/199) | Telemetry producer: backfill past days | bioguardia-ingest | user-requested | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-200](https://github.com/FilipeOliveira94/open-data-platform/issues/200) | Generator: one zone code per BioGuardia zone | bioguardia-ingest | fix | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Sm/Sm | Delivered |
| [ODP-201](https://github.com/FilipeOliveira94/open-data-platform/issues/201) | Gold names a day as loaded before the metric marts have it | bioguardia-gold | fix | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Sm/Md | Delivered |
| [ODP-203](https://github.com/FilipeOliveira94/open-data-platform/issues/203) | Telemetry alerts in Silver | bioguardia-ingest | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Md | Delivered |
| [ODP-204](https://github.com/FilipeOliveira94/open-data-platform/issues/204) | Gold: watershed | bioguardia-gold | planned | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-205](https://github.com/FilipeOliveira94/open-data-platform/issues/205) | Gold: hourly watershed refresh | bioguardia-gold | planned | v0.4.0 BioGuardia telemetry in Gold | Med/Med | Sm/Md | Delivered |
| [ODP-207](https://github.com/FilipeOliveira94/open-data-platform/issues/207) | Telemetry Silver runs out of memory when a run covers many hours | bioguardia-ingest | fix | v0.4.0 BioGuardia telemetry in Gold | Hi/Hi | Sm/Sm | Delivered |

### v0.3.0 BioGuardia batch Gold

Value: the 23 BioGuardia daily datasets reach reconciled Gold marts that `governed-metrics-mcp` reads through dbt semantic models, published build manifests and a read-only Trino user (Stage 1). Its last issue, ODP-101, closes with its R3 PR.

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-94](https://github.com/FilipeOliveira94/open-data-platform/issues/94) | Contracts and landing ingestion of the daily exports | bioguardia-ingest | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-146](https://github.com/FilipeOliveira94/open-data-platform/issues/146) | Devices contract version 2 for the daily exports | bioguardia-ingest | planned | v0.3.0 BioGuardia batch Gold | Med/Med | Sm/Sm | Delivered |
| [ODP-95](https://github.com/FilipeOliveira94/open-data-platform/issues/95) | Bronze for the daily exports | bioguardia-ingest | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-133](https://github.com/FilipeOliveira94/open-data-platform/issues/133) | Incremental MERGE for incremental_window Silver | lakehouse | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-148](https://github.com/FilipeOliveira94/open-data-platform/issues/148) | Incremental quarantine staging | data-quality | optimization | v0.3.0 BioGuardia batch Gold | Hi/Hi | Sm/Lg | Delivered |
| [ODP-149](https://github.com/FilipeOliveira94/open-data-platform/issues/149) | Silver for the daily exports | bioguardia-ingest | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-147](https://github.com/FilipeOliveira94/open-data-platform/issues/147) | Gold refresh per source | lakehouse | optimization | v0.3.0 BioGuardia batch Gold | Med/Med | Md/Md | Delivered |
| [ODP-101](https://github.com/FilipeOliveira94/open-data-platform/issues/101) | Reconciliation: export totals (R1) and fines (R3) | bioguardia-gold | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-103](https://github.com/FilipeOliveira94/open-data-platform/issues/103) | Gold: biodiversity and patrol coverage | bioguardia-gold | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Lg/Lg | Delivered |
| [ODP-157](https://github.com/FilipeOliveira94/open-data-platform/issues/157) | Gold: restoration and incidents | bioguardia-gold | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-138](https://github.com/FilipeOliveira94/open-data-platform/issues/138) | Gold: deforestation alert response time | bioguardia-gold | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Sm/Md | Delivered |
| [ODP-139](https://github.com/FilipeOliveira94/open-data-platform/issues/139) | Publish dbt manifest.json and semantic_manifest.json per Gold build | metrics-access | infrastructure | v0.3.0 BioGuardia batch Gold | Hi/Hi | Sm/Md | Delivered |
| [ODP-140](https://github.com/FilipeOliveira94/open-data-platform/issues/140) | dbt semantic models and metrics for BioGuardia Gold | metrics-access | planned | v0.3.0 BioGuardia batch Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-141](https://github.com/FilipeOliveira94/open-data-platform/issues/141) | Read-only Trino user for BioGuardia Gold | metrics-access | security | v0.3.0 BioGuardia batch Gold | Hi/Hi | Md/Lg | Delivered |
| [ODP-166](https://github.com/FilipeOliveira94/open-data-platform/issues/166) | BioGuardia Gold: camera occupancy publishes NaN when a zone-week has no camera-day | bioguardia-gold | fix | v0.3.0 BioGuardia batch Gold | Hi/Hi | Sm/Sm | Delivered |

### v0.2.0 PostgreSQL changes stream into the lakehouse

Value: PostgreSQL inserts, updates and deletes reach the lakehouse stream tables continuously through logical replication, Debezium and Kafka, with stated semantics, beside the daily and weekly batch. Closed on 2026-12-08 with the rest of the CDC work moved to Later, when BioGuardia batch Gold became the priority ([`docs/epics/cdc-streaming.md`](docs/epics/cdc-streaming.md)).

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-43](https://github.com/FilipeOliveira94/open-data-platform/issues/43) | PostgreSQL logical replication prerequisites | cdc-streaming | planned | v0.2.0 PostgreSQL changes stream into the lakehouse | Hi/Hi | Sm/Md | Delivered |
| [ODP-44](https://github.com/FilipeOliveira94/open-data-platform/issues/44) | Debezium on the shared Kafka broker | cdc-streaming | infrastructure | v0.2.0 PostgreSQL changes stream into the lakehouse | Med/Hi | Md/Md | Delivered |
| [ODP-45](https://github.com/FilipeOliveira94/open-data-platform/issues/45) | CDC path for insert / update / delete | cdc-streaming | planned | v0.2.0 PostgreSQL changes stream into the lakehouse | Hi/Hi | Md/Lg | Delivered |
| [ODP-46](https://github.com/FilipeOliveira94/open-data-platform/issues/46) | Spark Structured Streaming consumer | cdc-streaming | planned | v0.2.0 PostgreSQL changes stream into the lakehouse | Hi/Hi | Lg/Lg | Delivered |
| [ODP-126](https://github.com/FilipeOliveira94/open-data-platform/issues/126) | Site results from a fresh Gold run | report-site | user-requested | v0.2.0 PostgreSQL changes stream into the lakehouse | Hi/Hi | Md/Md | Delivered |

### v0.1.0 Batch lakehouse and report site

Value: the batch lakehouse runs daily and weekly on Airflow with quality gates, and a public site reports its verified results. Phases 0–3 and 9, Refactor R1 and P11-01 to P11-04 shipped before GitHub issues existed; their rows are in [`docs/history/ROADMAP-phases.md`](docs/history/ROADMAP-phases.md) and their summary in [`CHANGELOG.md`](CHANGELOG.md).

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [ODP-109](https://github.com/FilipeOliveira94/open-data-platform/issues/109) | CI: skip heavy jobs on docs-only PRs | ci-testing | infrastructure | v0.1.0 Batch lakehouse and report site | Med/Med | Sm/Sm | Delivered |
