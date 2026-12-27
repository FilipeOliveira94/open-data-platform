# CI and test automation

Epic issue: [ODP-119](https://github.com/FilipeOliveira94/open-data-platform/issues/119) · Slug: `ci-testing`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Every pull request is gated by automated checks, and recovery paths have recorded test evidence.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 6 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) had the goal and acceptance this epic keeps, with security checks split into `security-privacy` and write-audit-publish into `lakehouse`.
- CI needs no cloud credentials; no cloud provisioning or deploy workflows ([ADR-0029](../decisions/0029-open-source-only-platform.md)).
- 2026-12-01 (ODP-109): heavy CI jobs skip on docs-only PRs at job level; `docs-checks` runs on every PR because tests marked `docs` read Markdown.
- 2026-12-02 (#112): the shared PR-text check (`.github/workflows/pr-text.yml`) checks the issue and epic links of every PR.
- 2026-12-27 (Filipe, ODP-225 plan): an agent runs the [`verify` skill](../../.claude/skills/verify/SKILL.md) on its own change before the review gates, and settles a question that a principle in [`docs/PRODUCT.md`](../PRODUCT.md) answers, naming the principle in the plan and the PR. Hi and Lg plans still stop for him. `docs/PRODUCT.md` does not call this a portfolio project. ODP-225 has no milestone and joins v0.5.0 when that closes.
- 2026-12-27 (Filipe, ODP-225 plan): an Lg plan is split when a part is useful or can be checked on its own; line count alone is no reason. The AGENTS.md "Size cap" line changes in [ODP-226](https://github.com/FilipeOliveira94/open-data-platform/issues/226).

## Reports

- ODP-109 runs on GitHub: probe #110 (docs-only) and #111 (code) ([status log](../history/status-log.md)).

## User feedback

None recorded yet.

## Contributing factors

- Integration tests need the Docker Compose stack, which only one checkout runs at a time (AGENTS.md "Shared resources").

## Limitations

- Never weaken tests to force green CI.

## Risks

- A gate that silently stops checking (`hi:agent-ci`).
