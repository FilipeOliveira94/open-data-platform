# Pipeline design checklist

Every issue that adds or changes a pipeline step (ingestion, Bronze, Silver, Gold, a schedule, a trigger, a backfill, a stream) answers each row in its plan and in its acceptance, before code. "Not applicable" needs a reason. A plan that skips a row is not ready for approval. `AGENTS.md` §6 points here.

The 2026-11-20 review found four defects that these rows would have caught: a daily schedule that silently skipped missed days, a refresh that re-read all raw history on every run, a Silver writer that dropped the table readers were using, and `update_pattern` labels with no downstream behavior.

| Question | What the issue must state |
| --- | --- |
| Change type | The contract `update_pattern` and what it means for this step: what a new run of the same data does, and what replaces or adds to what |
| Window and watermark | Where the window comes from, what happens to a window that was missed, late data, and overlapping windows |
| Re-run and backfill | The result of re-running the same run, a new run of the same window, and a full rebuild. Which one is idempotent and how it is proven |
| Deletes | Whether this path sees a deleted source row, and what Silver and Gold do with it |
| What a run reads | Whether the work of one run grows with new data or with total history. A scheduled step does not re-read all history unless the issue says so, with the cost |
| Reader view | Whether a reader (Trino, dbt, a check) can see a missing, empty, or half-written table during or after a failed write. Replacing a table that readers use is atomic |
| Ownership and concurrency | Which process writes each table, what may run at the same time, and which paths (staging, work dirs, caches) are shared |
| Trigger | What starts the step, what it starts downstream, and what happens when N upstream runs land close together |
| Failure | The state a failure leaves: raw, tables, markers, and what a retry does |
| Evidence | The live check exercises the gap, re-run, failure, and no-new-data paths that apply, not only the happy path. Durations and row counts are measured, not estimated. Unit fixtures cover a superseded version, a snapshot delivered on two dates, an empty catalog, and the run state each new leaf task leaves |

Moved from the phase-era `ROADMAP.md` at the epics migration (2026-12-02).
