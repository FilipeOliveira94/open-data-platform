# ADR-0009: Observability

| Field | Value |
| --- | --- |
| Status | `approved` |
| Date opened | 2026-10-15 |
| Date decided | 2027-01-02 |
| Owner | Platform architect |
| Index ID | D-009 |
| Related issues | Phase 5 (`P5-01`–`P5-03`, `P5-05`–`P5-09`) |
| Supersedes | — |
| Superseded by | — |

## Context / problem

Without metrics and logs tied to **real runs**, operational diagnosis is guesswork. Invented dashboards are not acceptable evidence. Lineage is a separate decision ([ADR-0010](0010-lineage.md)); business dataviz is ([ADR-0017](0017-dataviz.md)).

## Decision

Add **Prometheus** and **Grafana** for local metrics and ops dashboards. Measure the local resource footprint of the stack and derive the machine cost to run it from stated assumptions (P5-05, [ADR-0029](0029-open-source-only-platform.md))—never invent cost figures. Pair with structured logging and at least one failure runbook.

## Alternatives considered

| Option | Pros | Cons | Why not (if rejected) |
| --- | --- | --- | --- |
| Prometheus + Grafana locally (chosen) | Open-source; reproducible Compose stack | Self-operated | — |
| Datadog | Polished APM/metrics | Vendor lock-in; weaker offline reproducibility | Rejected: hosted vendor service |
| New Relic | Polished APM | Same vendor/reproducibility trade-off | Optional, not local core |
| Amazon CloudWatch | Native AWS logs/metrics/alarms | Not a local substitute for Prometheus/Grafana | Rejected: managed cloud service (ADR-0029) |
| ELK / OpenSearch stack | Log analytics | Heavy for this program’s Phase 5 scope | Deferred |
| Skip metrics | Less work | Cannot diagnose lag/failures systematically | Rejected |

## Consequences and trade-offs

- Stream-specific metrics may wait until Phase 4 exists.
- Grafana here is for **ops**, not Gold mart BI (see D-017).
- Footprint and cost-to-run figures come from measurements and state their assumptions.

## Evidence / validation

2027-01-02, ODP-55, `scripts/odp_55_monitoring_check.sh` on the local Compose stack (project `odp-55`), 46 checks with no failure: both services healthy, Grafana refused a missing, wrong or default login, its Prometheus data source answered with both targets up, neither port answered on the PC's other addresses, data survived removing the containers, and no log held a secret. Grafana used about 270 MiB and Prometheus about 40 MiB, idle, on a 30 GiB PC. Use: [monitoring](../architecture/monitoring.md). Structured logs and runbooks came with ODP-54 and ODP-217; the footprint and cost figures are not measured (ODP-58).

## Revisit when

Hardware cannot run Prometheus/Grafana alongside the data stack; slim the metric set.
