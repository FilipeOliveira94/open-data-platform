# Agent workflow prompts

Three prompts drive one issue: plan, implement, close. The rules live in [`AGENTS.md`](../AGENTS.md). Replace the placeholders and run the plan prompt first. An issue rated Hi risk or Lg size waits for Filipe's approval of the plan before any file changes; any other issue goes straight to implementation (the "Plan stops" line in `AGENTS.md` §3 "Agent workflow").

---

## 1. Plan (no file edits)

```text
Follow AGENTS.md.

I want to work on issue: ODP-<N> — <title>.

First inspect the GitHub issue (scope and acceptance), its epic doc in docs/epics/, its milestone and dependencies, the relevant code and documentation, and PROJECT_STATUS.md. Do not edit files yet.

Return:
1. Current state and relevant files.
2. Dependencies and prerequisites.
3. A small, ordered implementation plan.
4. Acceptance criteria and how each will be verified.
5. Risks, assumptions and compatibility concerns.
6. Exact commands to run.
7. Expected files to create or modify.
8. Which items of the AGENTS.md §12 "Issue Close Checklist" this issue will touch, and which §8 "Runtime data exposure" rules it touches.
9. For a pipeline step, one answer per row of docs/pipeline-design-checklist.md, each with the test or live check that proves it. "Not applicable" needs a reason.

Rating: <Sm|Md|Lg> / <Lo|Med|Hi> (the expected half of the roadmap's Risk and Size columns; estimate it in the plan if missing). Answer the plan checklist in the issue-cycle skill, step 1, where an item applies (delivered vs verified, edge inputs, failure paths, secrets, access, size). Say whether this is the milestone's first or last open issue: only those (and a new issue's row) edit ROADMAP.md (AGENTS.md §12). A plan that closes or retitles a milestone lists the site pages whose status labels it changes. Keep the scope limited to this issue. Do not implement other issues or silently change architecture. Rate the risk by the "Hi risk here" line in AGENTS.md: Hi only when the change alters a shared mechanism, not when it uses one. Cite the milestone's decisions in the epic doc and ask me only what they and the issue leave open. Hi risk or Lg size: run po-reviewer on the plan, show its verdict with the plan, and wait for my approval before editing; an Lg plan proposes a split into Sm or Md sub-issues first, or says why it cannot be split. Any other rating: implement after planning. If planning shows more work or risk than the rating, raise it, say why, and follow the new rating.
```

## 2. Implement (after the plan is approved for Hi risk or Lg size; straight away otherwise)

```text
Follow AGENTS.md.

Implement only the plan we just agreed on.
- Keep the diff focused. Explain any necessary deviation before making it.
- Add or update tests for the behavior changed.
- Do not implement tasks from other issues or milestones.
- Do not add dependencies or services outside the approved plan.
- Do not run destructive commands without my explicit approval.
- Run the relevant checks and report the actual output.
- Update documentation and PROJECT_STATUS.md only for work that has actually been verified.
- Work on the issue branch from AGENTS.md §13. Do not commit; the close step commits and opens the PR.

At the end, report changed files, checks run, results, acceptance criteria met and not met, limitations, and the next recommended task.
```

## 3. Close

```text
Follow AGENTS.md.

Review the current diff against the agreed plan and acceptance criteria. Do not add features.
- Check for unrelated changes, secrets, generated files, weak tests, configuration drift and undocumented behavior.
- Run the relevant validation commands and report their actual output.
- Identify acceptance criteria that are not met or not verified.
- Run the review gates in AGENTS.md §3 "Agent workflow": code-reviewer for any code or config change; for an issue rated above Sm + Lo, then po-reviewer in acceptance mode. Fix blocking findings and put each final verdict in the PR.
- Apply the AGENTS.md §12 "Issue Close Checklist".
- Commit with Conventional Commits on the issue branch, push the branch, and open a PR to main with `Closes #<issue>` and `Part of #<epic>`. Never push or merge main (AGENTS.md §13 Git).

Return a concise completion report, the PR link, the last commit SHA, and the next smallest useful task.
```
