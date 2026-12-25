# Machine-note drift measurement (task 7118, 2026-12-24)

## 1. Question

Do routine machine-written `details` notes set off 4031's task-text
fingerprint gate often enough to justify a structured channel for them? The
gate is `orchestrator/src/orchestrator/workflow.py::TaskWorkflow._check_plan_text_drift`.
It compares against `shared/src/shared/task_text_fingerprint.py::task_text_fingerprint`,
which hashes description and details. Task 7118's step (1) says to measure this
first, and to close with the measurement if the cost is not material.

## 2. Answer: no

From 2026-10-23 to 2026-12-22 there were **57 `amended` drifts on 57 tasks**.
The architect passes that followed them cost **$136.25** in total, $2.39 and
9.8 minutes on average. **None is attributable to a routine machine note.**
Machine notes account for **$0** of that spend.

The **64 `unstamped` drifts** on 63 tasks (2026-10-19 to 2026-11-23, $191.25)
are a different thing. They are plans written before 4031 started stamping
fingerprints. Each such plan drifted once, the cost was a one-time
transition, and the last one was on 2026-11-23.

## 3. What caused the 57

Apart from the two groups below, every one is text an author meant to
write: Leo's rulings and amendments, fix or scope guidance from an L2
watcher (`MERGE-VERIFY FIX REQUIRED`, `REWORK BEFORE MERGE`, `SCOPE NOTE`), specimens and findings, coordination
notes between tasks, rewritten descriptions, and `PREMISE CORRECTION`
write-backs from a planning architect. That text should trigger revalidation,
and the gate correctly did.

Two groups do not fit that description:

- **Tasks 4589, 6657, 5777 and 9874 ($4.32).** For each of these, the only
  text write in the window was the orchestrator's own `PREMISE CORRECTION`
  write-back (`workflow.py::TaskWorkflow._write_back_premise_corrections`).
  It landed seconds after the architect pass. This is left over from task
  4560's write-back and re-stamp code, not a machine note. The re-stamp in
  `workflow.py::TaskWorkflow._stamp_architect_plan` is meant to absorb that
  write-back, so these four are false triggers and the gate did not act
  correctly on them. Task 15232 tracks the defect.
- **Task 5726.** The journal holds no text write for it since its first
  plan, so this drift has no known cause.

## 4. Routine shapes in the write journal

- `ACCEPTED under the standing rule`: 23 writes on 23 tasks, 2026-09-20 to
  2026-10-13. None since then.
- `recovered from orphaned`: 0 writes.
- After 2026-10-19 some routine-looking notes were still written, for example
  26 `[L2 watcher] Routed from architect info L0 ...` notes and 93
  `re-pended from deferred` notes. None of them came before a drift.
- The cross-check widens each drifted task's window back to its first plan
  and regex-scans for the routine shapes the task named. It finds **zero**
  matches. The shapes scanned: `ACCEPTED under the standing rule`,
  `recovered from orphaned`, `Routed from (architect) info L0`,
  `re-pended from deferred`, `edge wired`, `TASK IDS OF THIS PLAN`, and
  dependency removed / now-depends-on bookkeeping.

## 5. Method and limits

- **Sources.** Two stores in the main checkout, both opened read-only
  (`?mode=ro`): the `events` table in `data/orchestrator/runs.db` and the
  `write_ops` table in `data/reconciliation/write_journal.db`.
- **Drift census.** `plan_text_drift` events, grouped by
  `json_extract(data, '$.drift')`.
- **Cost.** `cost_usd` and `duration_ms` of the first plan-phase architect
  `invocation_end` after each drift.
- **Attribution window.** It opens at the last plan-phase architect
  `invocation_end` before the drift, which is when the plan was stamped
  (`workflow.py::TaskWorkflow._stamp_architect_plan`). It closes at the drift
  timestamp. Inside it the query counts `update_task` write_ops for that task
  whose params carry a description or details value.
- **Cross-check.** The same scan with the window opened at the task's first
  plan-phase architect invocation.
- **Limit.** `write_ops.params` cuts each text value to 201 characters, so
  shapes are matched on prefixes only.
- **Blind spot.** `write_ops` does not see TaskCurator combine rewrites.
  `fused-memory/src/fused_memory/middleware/task_interceptor.py::TaskInterceptor._execute_combine`
  rewrites description and details through the backend `update_task` and
  records the rewrite only in `data/combine_audit.jsonl`. Checked on
  2026-12-24 by matching each audit row's `project_id` and `target_id` to the
  57 drifts: the only applied combines on drifted dark_factory tasks are
  5139 (2026-09-11) and 8031 (2026-11-08T08:53Z). Both came before the
  task's first plan, so neither falls inside a drift window, and no combine
  targets 5726. Matching on `target_id` alone also finds `reify` rows for
  7379 and 7799, which are different tasks. A re-run must repeat this check
  and filter on `project_id`.
- **Where and when.** The planning architect took these measurements on
  2026-12-24 at about 02:30Z, against the live stores on the factory host.
  The implementer re-ran the census, the cost totals (amended, unstamped and
  the four write-back drifts) and the attribution query in the same context
  later that day. All of them came out the same, and no drift was newer than
  2026-12-22. An amendment pass re-ran the cost query in section 6, which
  reproduced every cost and duration figure, and the attribution query with
  the `success` filter, which returned the same 57 rows. The section 4 scans
  come from the planning-time run only.

## 6. Re-runnable queries

Here `<main>` is the main checkout. Run each query with
`sqlite3 -readonly 'file:<main>/data/orchestrator/runs.db?mode=ro' < query.sql`.
Each takes under a minute. The drift census:

```sql
SELECT json_extract(data, '$.drift'), count(*), count(DISTINCT task_id),
       min(timestamp), max(timestamp)
  FROM events WHERE event_type = 'plan_text_drift' GROUP BY 1;
```

Cost of the architect pass after each drift, grouped by drift kind. The
pass is the first plan-phase architect `invocation_end` after the drift. To
get the four write-back drifts' $4.32, add
`AND e.task_id IN ('4589', '6657', '5777', '9874')` after the line
`WHERE e.event_type = 'plan_text_drift'`.

```sql
WITH pass AS (
  SELECT json_extract(e.data, '$.drift') AS drift,
         (SELECT a.id
            FROM events a
           WHERE a.task_id = e.task_id
             AND a.timestamp > e.timestamp
             AND a.event_type = 'invocation_end'
             AND a.phase = 'plan'
             AND a.role = 'architect'
           ORDER BY a.timestamp
           LIMIT 1) AS pass_id
    FROM events e
   WHERE e.event_type = 'plan_text_drift'
)
SELECT p.drift,
       count(a.id) AS passes,
       round(sum(a.cost_usd), 2) AS total_usd,
       round(avg(a.cost_usd), 2) AS mean_usd,
       round(avg(a.duration_ms) / 60000.0, 1) AS mean_min
  FROM pass p
  LEFT JOIN events a ON a.id = p.pass_id
 GROUP BY p.drift;
```

Attribution: one row per amended drift, with the text writes in its window.
A write counts only if it succeeded (`w.success = 1`), because a refused
`update_task` changes no text.

```sql
ATTACH 'file:<main>/data/reconciliation/write_journal.db?mode=ro' AS wj;
WITH drift AS (
  SELECT e.task_id,
         e.timestamp AS ts,
         (SELECT max(a.timestamp)
            FROM events a
           WHERE a.task_id = e.task_id
             AND a.timestamp < e.timestamp
             AND a.event_type = 'invocation_end'
             AND a.phase = 'plan'
             AND a.role = 'architect') AS planned_at
    FROM events e
   WHERE e.event_type = 'plan_text_drift'
     AND json_extract(e.data, '$.drift') = 'amended'
)
SELECT d.task_id,
       substr(d.ts, 1, 16) AS drifted_at,
       count(w.id) AS text_writes,
       group_concat(
         substr(trim(replace(coalesce(json_extract(w.params, '$.description'),
                                      json_extract(w.params, '$.details')),
                             char(10), ' ')), 1, 40),
         ' | ') AS write_prefixes
  FROM drift d
  LEFT JOIN wj.write_ops w
    ON w.operation = 'update_task'
   AND w.project_id = 'dark_factory'
   AND json_extract(w.params, '$.task_id') = d.task_id
   AND w.created_at > coalesce(d.planned_at, '')
   AND w.created_at < d.ts
   AND w.success = 1
   AND (json_extract(w.params, '$.details') IS NOT NULL
        OR json_extract(w.params, '$.description') IS NOT NULL)
 GROUP BY d.task_id, d.ts
 ORDER BY d.ts;
```

## 7. Disposition and re-open trigger

Task 7118 closes without building a channel. Its steps (2) to (4) were a
typed channel, moving the writers onto it, and re-confirming the
fingerprint. This measurement does not justify any of them. The fingerprint
still covers description and details, as 4031's decision 1 set it.

Re-open the question if a later run of the attribution query shows a machine
note as the only cause of a material share of amended drifts, say more than
a handful in 30 days. To re-open, file a new task that cites this report.
