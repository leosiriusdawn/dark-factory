# Leaf-owner trial: pre-registration

Registered 2026-12-17 by task 5372, before any trial task was dispatched.

This document is immutable. The hypothesis, population, sample, metrics and
kill rule below were fixed before the data existed, so the readout can test
them. A change after enablement is a dated addendum at the end of this file,
and it says why. The registered sections are never edited.
`scripts/leaf_owner_trial_report.py` implements these definitions; its
`TRIAL_SAMPLE_SIZE`, `TRIAL_WINDOW`, `YIELD_KILL_MARGIN_PP` and
`REVIEW_ISSUES_KILL_MARGIN_PP` are this document's numbers and move only after
it does.

## Provenance

Ruling D10, from the agent-capacity study
(`plans/agent-capacity-study-2026-09-09.md`, untracked, in the main checkout):

- §4 item 10 proposes the leaf-owner trial: one Opus session plans,
  implements and self-checks a leaf through the `simple_task` code path, with
  a $25 budget, 200 turns and a 4 h cap, on 40 dark-factory tasks assigned by
  task-id parity for three weeks. The kill rule is −10 pp first-enqueue merge
  yield or a higher `review_issues` rate.
- §5 recommends "Yes" for D10.
- §10 (Leo, 2026-09-10) records D10 as pending, with detail requested. Task
  5372 was filed on Leo's 2026-09-10 ruling to supply that detail: the role,
  the path and this pre-registration.

## Hypothesis

A done task averages 1.6 architect and 2.6 implementer invocations, yet the
median plan executes in one iteration. The architect-to-implementer handoff
therefore buys little, while it costs an Opus call, a cache replay and a
restart-vulnerable boundary. One session that holds both the design and the
code should:

- cut invocations per done task from about 9 to about 5;
- cut verify entries per task from about 4 to about 2;
- remove one PLAN-to-EXECUTE boundary per task;
- do so without a worse first-enqueue merge yield or more `review_issues`
  escalations. The kill rule below tests this.

## Population

dark-factory tasks that declare `metadata.execution_path = "leaf_owner"`. In
practice these are the leaves the `/prd` overlay stamps
(`.claude/skills/prd/project.md`, "Task sizing bands"): `task_kind='normal'`
code leaves with expected scope ≤ ~1,500 changed LOC and ≤ 12 declared files.

The analysis is by intention to treat. A task is in the trial when its FIRST
`execution_path_selected` event carries a non-null `trial_arm`, and that
event fixes three things for good:

- the task's arm;
- its assignment time, which is the event's timestamp;
- its declared footprint, which is the event's `declared_files`.

A later dispatch on another path, after a saturation fallback or a requeue,
moves none of them.

## Assignment

While `leaf_owner_path.trial_arms` is `task_id_parity` in
`dark-factory-orchestrator.yaml`, a declaring task with an even integer id is
in the leaf-owner arm and takes the LEAF_OWNER session. One with an odd id is
in the pipeline arm and runs the full architect, implementer and review
pipeline. The rule is defined once, in
`orchestrator/src/orchestrator/execution_path.py::select_execution_path`.

## Sample and duration

The sample is the first 40 trial tasks by assignment time, whether or not
they have an outcome yet. A task has an outcome once it has a
`merge_finalized` event or a terminal `task_results` outcome (`done`,
`blocked`, `escalated` or `cancelled`). Membership depends on assignment
alone, so it is the same at every readout. A slow task still in flight, such
as a long session or a verify and debug loop, is never replaced by a later
task that finished faster.

The trial runs for three weeks from enablement. The enablement instant is the
timestamp of the first `execution_path_selected` event with a non-null
`trial_arm`:

```sql
SELECT MIN(timestamp) FROM events
WHERE event_type = 'execution_path_selected'
  AND json_extract(data, '$.trial_arm') IS NOT NULL;
```

The readout is due once every sampled task has an outcome, or three weeks
after enablement, whichever comes first. Before then the verdict is
`insufficient`. At three weeks, a sampled task without an outcome is a
straggler. It counts as a task whose first enqueue did not land, with the
`review_issues` escalations it has had so far. A readout at three weeks with
fewer than 40 assigned tasks is `insufficient`, and the decision then is
whether to extend the window.

## Metrics

Every metric reads runs.db (`data/orchestrator/runs.db` in the main
checkout), counting only rows at or after the task's assignment time.

| Metric | Source |
|---|---|
| Invocations | `invocations` rows by `task_id`, all roles, each invocation counted once at its returned attempt |
| Cost | `SUM(invocations.cost_usd)` by `task_id` over every attempt, including discarded ones |
| Verify attempts | `SUM(task_results.verify_attempts)` over the task's rows, one per run |
| Review issues | any `escalation_created` event for the task with `data.category == 'review_issues'` |
| First-enqueue landed | the EARLIEST `merge_finalized` event's `data.state` is `done` (`shared.merge_state.MergeState.done`) |
| Dispatch-to-done wall | from the assignment time to the earliest `task_results.completed_at` whose outcome is `done` |
| Cap kills | `invocation_end` events whose `data.subtype` is `error_max_turns` or `error_max_budget_usd`; the `invocations.capped` column is not read |
| Declared footprint | the first `execution_path_selected` event's `declared_files` (the dispatch-time `metadata.files`, which the plan-boundary heal later overwrites) |
| Touched footprint | `git diff --name-only <sha>^1 <sha>`, where `<sha>` is the `merge_sha` of the first `merge_finalized` with state `done` |
| Widened | the touched files minus the declared ones is non-empty; unknown when the merge sha cannot be read |

Two arm rates decide the trial, each computed over the sample:

- first-enqueue yield: the share of the arm's tasks whose first enqueue
  landed. A sampled task that never enqueued counts as one that did not land.
- `review_issues` rate: the share of the arm's tasks with a `review_issues`
  escalation.

Invocations, verify attempts and cost per task, cap kills, dispatch-to-done
wall and widening are reported, but they decide nothing. They test the
hypothesis's size claims and inform the adoption ruling.

## Kill rule

Over the sample of 40, the trial is killed when either holds:

- the leaf-owner arm's first-enqueue yield is at least 10 percentage points
  below the pipeline arm's;
- the leaf-owner arm's `review_issues` rate is at least 10 percentage points
  above the pipeline arm's.

Both comparisons are exact: a gap of exactly 10.0 pp kills, and 9.9 pp does
not. The verdict is `insufficient` in three cases: fewer than 40 sampled
tasks, a sampled task without an outcome while the window is still open, or
an arm with no sampled task.

## Adoption

The adopt or kill decision is a human ruling made on the readout, filed as a
`decision` task.

- **No kill:** the path becomes the default for band leaves on Opus. Flip
  `leaf_owner_path.trial_arms` to `off`, so every declaring task takes it.
  Task 3595, which puts in-session narrow tests through the verify admission
  slot, should land first.
- **Kill:** set `leaf_owner_path.enabled` to `false`, and remove the stamping
  bullet from the `/prd` overlay.

## Analysis command

From the main checkout:

```
uv run --project shared python scripts/leaf_owner_trial_report.py --since <enablement instant> --verdict
```

It is strictly read-only. `--as-of` sets the readout instant (default: now),
which decides whether the three-week window has closed. `--format json` gives
per-arm aggregates and per-task rows. `--verdict` exits 0 for `no_kill`, 1
for `kill` and 2 for `insufficient`.

## Known asymmetries

- Auto-eval redo keys on `optimistic_path` and so fires only for the
  leaf-owner arm: a leaf-owner block, while `auto_eval_enabled` is on,
  dispatches a full-path redo sibling. The pipeline arm has no optimistic path
  to redo. The sibling carries `metadata.auto_eval_redo`, a runtime veto, so
  its first selection has no arm and it is outside the population.
- dark-factory runs `leaf_owner` at effort `xhigh`, not the shipped `max`,
  under Leo's 2026-09-24 ruling that every Opus role here drops max to xhigh.
- A task whose first dispatch meets a runtime veto (`force_full_path`,
  `auto_eval_redo`, an open declared defect while defect tests are in enforce
  mode, or an eval initial plan) gets no arm and is outside the population.
- A leaf owner that hits its turn or budget cap falls through to the
  architect in the same dispatch, and the saturation flag keeps every later
  dispatch on the pipeline. It keeps its arm, so both the same-dispatch
  architect run and the later pipeline dispatches count in the leaf-owner
  arm.
- An odd-id task that declares both `execution_path` and `complexity='simple'`
  runs the full pipeline, not the SIMPLE_TASK session, so the control arm is
  the pipeline throughout.

## Addenda

None yet.
