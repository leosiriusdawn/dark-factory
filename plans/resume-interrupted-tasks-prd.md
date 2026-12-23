# Resume interrupted tasks with their files after an orchestrator restart

**Status: design choices ruled by Leo on 2026-11-15; amended at decompose on 2026-12-13 (gate task 10301) and
decomposed the same day.** Drafts 1 and 2
were each attacked by a fresh critic and each was blocked (reports:
`plans/lock-handoff-study-2026-11-12/reports/round3/resume-plan-critic.md` and `resume-plan-critic-delta.md`).
This text folds in both, Leo's rulings, and a third, gating critic pass (`resume-plan-critic-3.md`, same
directory; verdict: commit after its listed text fixes, which are applied here). Section 13 lists what changed,
including the decompose amendment, which re-cuts sections 5 to 11 against what tasks 10216 and 13821 landed.
Tasks: `plans/resume-interrupted-tasks-prd.capability-manifest.md`.

**Code anchors** verified against main `dc2c55f6d3` (2026-11-15) by the three critics, and re-verified against
main `8523515f07` (2026-12-13) at decompose. Main moves fast: every anchor is a symbol, not a line; re-locate at
implementation time.

**Evidence.** `plans/lock-handoff-study-2026-11-12/reports/round2/restart.md` (untracked study directory).
Window: the 9 dark-factory restarts from 2026-10-26 to 2026-11-14. Figures are **measured** from lock, merge and
task events unless marked as a bound.

## 1. Terms

- **Slot.** One of the `max_concurrent_tasks` places a running task occupies (36 since 2026-11-15; 24 or 18 during the
  window measured).
- **File and lock key.** A task declares files; the scheduler locks a key per file (the path, sometimes
  shortened to a directory). A task that declares no files holds one placeholder key until its plan names them.
- **Single-holder file.** A file only one task may hold at a time (almost all files).
- **Mid-work.** Live at the stop and not waiting in the merge queue: planning, implementing, in verify or in
  review.
- **Owner stamp.** The record on a task of which orchestrator run is working on it.
- **Reservation.** Files set aside for a waiting task (today: for pinned tasks) so that nobody else takes them.
- **Start-up steps 2c and 2d.** Named steps in `orchestrator/src/orchestrator/harness.py::Harness.run`. 2c
  (`_recover_crashed_tasks`) decides which worktrees, plans and agent sessions survive. 2d
  (`_reconcile_stranded_at_startup`) settles each in-progress task that has no live owner: done if its branch is
  on main, blocked if it has an open escalation, otherwise back to `pending`. After an unclean stop that comes
  back within 10 minutes, 2d leaves the task in progress, because the dead run's owner stamp still looks fresh.
- **Clean and unclean stop.** A clean stop runs the shutdown path; an unclean one (a crash or a kill) does not.

## 2. Goal

After a restart, a task that was mid-work when the orchestrator stopped carries on where it stopped:

1. it holds the same files again from the end of start-up, before the scheduler starts anything;
2. it is started before any task that was not running at the stop, with one exception: the main-health-fix pin
   (the task that repairs a red main) is started ahead of it (Leo, 2026-12-13);
3. it keeps its files until it is started. They are not handed to anyone else in between.

What an operator sees: at each start-up one `restart_resume_summary` event lists the tasks whose files were
restored and, for each task that was not, the reason. `get_scheduler_state` shows each restored task as the
holder of the files it held at the stop. No `lock_acquired` by another task appears on a single-holder file while
a restored task holds it.

**Not in the goal, and why.**

- *Skipping the review.* A review killed mid-flight has no verdict, so it runs again. (The reviewer's own agent
  session can be continued, and today sometimes is: 5 times since 2026-10-25, against 11 attempts that fell back
  to a fresh review. Rule: `session_resume` and `session_resume_fallback` events with role
  `reviewer_comprehensive` in `data/orchestrator/runs.db`, read 2026-11-15. Every fallback named a session that
  had not started: it was waiting for an account at the stop, so no transcript existed and no review work was
  lost. Task 4802 owns the telemetry fix; `plans/reviewer-transcripts-study-2026-11-15/REPORT.md` has the
  evidence. It is not part of this plan.)
- *Skipping the verify.* Choice 5 in section 6.
- *Capped agent accounts.* A resumed task whose agent account is capped starts and then waits, holding its
  files, exactly as it would have if there had been no restart. This plan does not change that.

## 3. Background: what a restart does today

A restart already keeps a task's branch, worktree, plan, finished steps and, usually, its agent session
(`Harness._recover_worktree_entry`). It loses two things this plan restores:

- **The files.** Held locks live only in memory (`orchestrator/src/orchestrator/lock_table.py::ModuleLockTable`).
  A clean stop cancels each workflow, which releases them; an unclean stop loses the table.
- **The place in line.** The task goes back to `pending` and competes with all other pending work.

Size of the problem, over the 9 restarts:

| | Count |
|---|---|
| Tasks live at a stop | 181 |
| Of those, waiting in the merge queue (tasks 7277, 10093 and 10216, not this plan) | 54 |
| Of those, mid-work (this plan's population) | 127 |
| Mid-work tasks started again within 1 hour | 40 of 127 |
| Mid-work tasks never started again (as of 2026-11-14) | 8 |
| Mid-work tasks for which another task took a single-holder file before they started again | 51 of 127 |
| Median wait to start again: tasks that lost a file, against the others | 28 h against 0.5 h |
| Conflict before landing: tasks that lost a file, against the others | 10 of 51 (20%) against 4 of 76 (5%) |

The conflict difference is an **association**, not an effect: the tasks that lost a file also waited longer and
were wider. This plan can promise the mechanism. It cannot promise a size for the conflict saving.

Where the mid-work tasks were at the stop: verify (including the wait for a verify slot) 69, review 24, plan 20,
execute 9, merge 3, unknown 2.

How fast tasks are started after a restart, from the last six start-ups: the 18th start came 4 to 24 minutes
after the first scheduler pass. The scheduler starts one task per pass, and the host-load hold paused starts in
up to half of the passes in the first 30 minutes.

## 4. Rulings this plan stands on

- Leo, 2026-11-12: a file lock is never released before its holder's merge lands; whoever takes the file next
  builds on the merged result.
- Leo, 2026-10-04 (task 5371 amendment): a drain does not wait for running agents. Unchanged here.
- Leo, 2026-11-14: write "resume interrupted tasks with their files" as a plan.
- Leo, `plans/one-merge-request-per-task-prd.md`, ruling R5 and decision D19: at start-up the harness launches no
  workflow; a task goes back through the scheduler. A restored hold that waits too long gets one escalation and
  **the hold stays**. This plan takes the same shape for mid-work tasks.
- Leo, 2026-11-14: the trial with the automatic file reservation off runs to about 2026-11-30. This plan does
  not restore reservations.
- Leo, 2026-12-12, escalation esc-10216-5: a restored hold that waits for a start and for nothing else counts as
  "nobody is on it" everywhere. `Scheduler.held_task_ids` (the claimant lease's input) and
  `Scheduler.is_actively_held` leave it out; its locks stay in the lock table. The scheduler keeps the kind of
  each restored hold in one typed record. Task 10216 built that record
  (`orchestrator/src/orchestrator/restored_hold.py::RestoredHold`, kind `RestoredHoldKind`).
- Leo, 2026-12-13: a waiting rejoin task (task 10216) is started first, ahead of everything, pins and critical
  tasks included, obeying every gate. That is this plan's choice 2, and the two share ONE start-first step. Task
  13821 built it: the phase `select_start_first` in `Scheduler._TICK_PHASE_ORDER`, whose members are the restored
  holds whose kind waits for a start (`orchestrator/src/orchestrator/restored_hold.py::start_first_order`).
- Leo, 2026-12-13 (at this plan's decompose gate, esc-10301-1): **the main-health-fix pin stays ahead of the
  start-first step.** With 10 to 20 resumed tasks after a restart, the step ahead of every pin would delay the
  red-main repair by about 10 to 30 minutes when a run slot is free.

## 5. Sketch of approach

Three mechanisms. Each has a named consumer.

### 5.1 The resume record

A durable record with one row per task that holds locks through a workflow: task id, the lock keys held, the
time the attempt first started, a count of unclean stops since the task's last outcome, the setting that shapes
lock keys (`lock_depth`), a mark for "restored, not yet started", and a schema version.

- It is written where the lock table changes, inside `orchestrator/src/orchestrator/scheduler.py`, so that no
  path can change a task's files without changing its row: the dispatch acquisitions, plan refinement
  (`Scheduler.handle_blast_radius_expansion`: 516 acquisitions on 457 tasks since 2026-10-25, by far the
  commonest change), implement-phase widening (`Scheduler.acquire_uncontested`), and `Scheduler.release`
  including the forced release by the terminal-status watcher. Since 2026-12-03 the claim also records what a
  start is built on (`Scheduler._claim`, plans/start-on-queued-work-prd.md, task 12588), and a refused claim
  puts a restored hold back (`Scheduler._unclaim`). Decompose note: the hook is one place every lock change for
  a task passes through, not a call repeated at each site, so a site added later cannot miss it.
- A row is removed on every release **except** one made while the process is shutting down. The one signal is
  `Harness._draining`, set before any workflow is cancelled; the scheduler is told.
- It is a new module, `orchestrator/src/orchestrator/resume_record.py`, with its own table. It is not read back
  from `scheduler_state.json`, which is a snapshot for readers with no version.
- Rows track holds that belong to a workflow, and this plan's own restored holds. Holds taken for a merge
  request with no workflow (tasks 10093 and 10214) get no row, and nor does a hold a rejoin stamp owns (task
  10216): the merge journal and the stamp already restore those.
- Rows are always written, whatever the switch in section 7 says. Every start-up clears the old process's rows
  (5.2), so rows cannot pile up or go stale.

Consumer: the start-up restore step (5.2).

### 5.2 The start-up restore step

The last task-tree step of start-up in `Harness.run`: after step 2d, after task 10093's restore for recovered
merge requests, before the scheduler's first pass.

The step makes no write for a task until tests 1 and 5 below have passed for it. A row's task is a
**candidate** in one of three ways:

- step 2d set it back to `pending` in this start-up (2d is changed to report which tasks it reverted);
- it is still in progress under an owner stamp from an earlier run whose process is gone (the unclean stop that
  restarts within 10 minutes). The step does not decide such a task's fate itself: it asks the same rule 2d uses
  (`orchestrator/src/orchestrator/task_ground_truth.py::TaskGroundTruth.recovery_for`) with the old stamp treated
  as dead, and the task is a candidate only if the answer is "back to `pending`". A task that rule would mark
  done or blocked is marked done or blocked, and nothing is restored;
- its row carries the mark "restored, not yet started" and the task is neither `done` nor `cancelled`: its
  files were restored at an earlier start-up and the orchestrator stopped again before it was started. Its
  files are restored again. This never adds to its count of unclean stops, since it was not running. (A
  restored task set to `blocked` or `deferred` while it waited keeps its hold, in a running process and across
  a restart alike; section 5.3.)

The stop counts as unclean when the previous run's record has no finish written
(`orchestrator/src/orchestrator/run_store.py::RunStore.finish_run` runs in the shutdown path). A run that died
during its own start-up does not count, because no task ran in it.

For each candidate, oldest attempt first, the files are restored only if **all** of these hold:

1. it has no recovered merge request and no rejoin stamp (those belong to tasks 7277, 10093 and 10216);
2. step 2c kept something to continue: a plan with a finished step, a stamped plan, or an agent session;
3. `lock_depth`, the setting that shapes lock keys, is the same as when the row was written;
4. the row's count of unclean stops without an outcome is below the limit (choice 4);
5. it has no pending re-cut ruling (an operator's order to throw the branch away and start again);
6. every key in the row can be acquired under the holder limits the new process loaded. All or nothing;
7. no dependency of it is positively seen as re-opened, by the same rule 5.3 releases on. (Decompose note,
   from the 2026-11-16 note on gate task 10301: restoring such a task only for the first pass to release it is
   wasted work.) A dependency whose status could not be read does not stop the restore.

A task that passes gets the row's keys back through the scheduler's one start-up restore entry,
`Scheduler.restore_hold`, which tasks 10093 and 10216 built and this plan reuses. The hold's kind is a new
value of `RestoredHoldKind`, **resumed**, which waits for a start, and its wait start is the row's first-start
time (section 7). The task keeps its status: `pending`, unless it is a restored task someone blocked or
deferred while it waited. A `pending` one is a normal candidate for starting, and because its kind waits for a
start, it is at once a member of the start-first step (5.3), and the claimant lease and the liveness check
treat it as nobody being on it (ruling esc-10216-5, section 4), with no further change. `restore_hold` today
takes whatever keys are free and names the rest; this plan adds an all-or-nothing form of it (section 7).
A task whose start was built on work waiting in the merge queue (plans/start-on-queued-work-prd.md) is restored
with the edges its stack-base ledger record names
(`orchestrator/src/orchestrator/branch_stack.py::StackBaseLedger`), so the holder count treats it exactly as its claim did
(seam in section 11). Its row is written back with the same first-start time and count and with the mark "restored, not yet
started"; the count goes up by one if the stop was unclean and the task had been running. A task that fails any test keeps its status and holds nothing. The step then emits one
`restart_resume_summary` event naming every task with its outcome and reason, and never fails the start-up: on
any error it releases whatever it restored, clears the rows, and says so.

With the switch off the step still runs, restores nothing, and clears the rows.

Consumer: every task mid-work at a stop; the operator through the summary event and `get_scheduler_state`.

### 5.3 Resumed tasks are started first, by the scheduler, and keep their files until then

*Re-cut at decompose (2026-12-13) against tasks 10216 and 13821 as landed; section 13 lists what moved.*

The harness launches nothing. A resumed task is started by the **start-first step** that task 13821 built for
waiting rejoin tasks: the phase `select_start_first` in `Scheduler._TICK_PHASE_ORDER`, after the host-load hold
is computed and before the pin phase. Its members are the pass's candidates whose restored hold's kind waits
for a start, oldest wait first, then the id tie-break (`restored_hold.py::start_first_order`); it starts the
first member that every gate admits and passes over the rest with no park, reservation or skip count. This plan
adds no second set, list or phase: a resumed task is one more kind of waiting hold (5.2), and the step reads
it from the same record. Its wait start is its attempt's first-start time, so among resumed tasks the oldest
attempt goes first, and a resumed task goes ahead of a rejoin stamped after the stop.

**The main-health-fix pin goes first** (Leo, 2026-12-13). A phase of its own, ahead of `select_start_first` in
`_TICK_PHASE_ORDER`, starts the main-health-fix task (the fix owner of a confirmed main break,
`orchestrator/src/orchestrator/main_health_fix_owner.py::is_main_health_fix`) when it is a pinned candidate of
the pass and every gate admits it. A refusal there changes nothing: the pin phase handles the task as it does
today, its reservation and `pin_blocked` report included. This holds for waiting rejoin tasks too, from the
day it lands, so it is its own task (section 9, T0), not part of T3.

The task is started the ordinary way, so it gets its owner stamp, slot and heartbeat as any task does; the
confirmed claim ends the restored hold, and the workflow's hold carries on from it (the claim is a union with
the restored keys, built by task 10216). A resumed task is started with **exactly its restored keys**: for this
kind, the claim requests the restored keys and nothing more. Any further file the task's declared list names
is taken later by plan refinement, as for any running task.

A member that cannot be started in this pass, for any reason, **waits and keeps its files**: a host-load hold, a
paused scheduler, a cooldown, a busy run slot, a key it lacks held by another task. Only the releases below end
its hold.

**The hold ends**, and **all** its files are released, when:

- it was started (the workflow now holds the files);
- its task is `done` or `cancelled`, or its branch was found on main. This is task 10216's status rule for a
  waiting hold, adopted here so the two kinds agree: a task set to `blocked` or `deferred` while it waits keeps
  its hold, in a running process and across a restart (OPERATIONS.md §"Restart rejoin"). It follows Leo's
  2026-11-12 ruling that a lock is never released before its holder's merge lands. A person ends a hold by
  cancelling the task;
- **a dependency of it was re-opened** while the orchestrator was down, or a delivered check it depends on ran
  and failed. Leo's ruling of 2026-11-15: such a task must lose all its locks, because it may be holding a file
  the task it depends on needs, and the two would block each other. It goes back to being an ordinary pending
  task; its branch and plan are kept for when the dependency lands again.

The dependency release needs **positive evidence**: the scheduler's dependency verdict
(`orchestrator/src/orchestrator/dependency_verdict.py::deps_verdict`) is UNSATISFIED on the local arm or the
delivered-check arm. An UNKNOWN verdict (a status that could not be read, a check that has not run) means wait;
the park GC already acts on UNSATISFIED only, by the same rule. A verdict that names sealed dependencies (a
start on queued work waiting for its base to land, plans/start-on-queued-work-prd.md) is not a re-opened
dependency and means wait. A dependency in another project, and a scheduled deploy, hold no file here, so they
never cause a release; the alert covers them. This rule is the resumed kind's own: a rejoin task keeps 10216's
release rules only (decision D19).

Every pass checks **every** resumed member for these release conditions in a phase of its own, placed in
`_TICK_PHASE_ORDER` before the point where a pass with no candidates ends early (`empty_candidate_gate`). Each
restore emits `lock_acquired` with the reason `restart_resume`, and each release by this rule emits
`lock_released` with its reason, so the goal and the gate can be read from lock events.

Two supporting rules:

- **A reservation must not lock a restored task out of its own files.** Delivered by task 10216: keys a task
  already holds are not contended, by a holder or by a reservation
  (`orchestrator/src/orchestrator/lock_table.py::ModuleLockTable._contended`). This plan only relies on it.
  One gap remains, task 13826: when the allowance reserve refuses a task after its claim was confirmed, the
  put-back (`Harness._put_back_if_reserve_holds`) releases every key, the restored ones included. Every
  start-first member crosses that window, so T3 depends on 13826.
- **An alert, not a release.** The alert files one escalation when restored tasks are still not started
  `restart_resume.hold_alert_secs` after start-up (default 2 hours). It names each task and why it is waiting,
  read from its row at filing time (status, dependency verdict, host-load hold, run slots), as the rejoin-wait
  alarm does for rejoin tasks (`orchestrator/src/orchestrator/rejoin_wait.py::RejoinWaitPass`). It runs as a
  periodic harness service of the same shape, which runs while the scheduler is paused and while every slot is
  busy, not inside the main loop. The holds stay.

Consumer: every restored task; the operator through `get_scheduler_state` (the start-first queue, task 13821)
and the events.

## 6. Design choices (ruled by Leo on 2026-11-15: all five as recommended, with one amendment to choice 3)

**Choice 1. Which tasks are restored.** Recommended: every mid-work task that passes the tests, whatever its
phase. About a third of pending tasks declare no files until their plan names them; such a task stopped in
planning holds only its placeholder, so for it the restore buys the early start and no files.

**Choice 2. Resumed tasks go ahead of everything, pins and critical tasks included, until each has started.**
Recommended: yes. They had the slots before the stop, so this puts back what the restart took away. Without it,
a low-priority restored task would hold its files for days waiting its turn.
**Amended by Leo on 2026-12-13:** the main-health-fix pin stays ahead of resumed tasks (section 4). Waiting
rejoin tasks share the rule and the step (task 13821).

**Choice 3. A restored task that is not started keeps its files; an alert at 2 hours.** Recommended, and changed
from draft 2, which released the files after 30 minutes. Releasing reopens the hole the plan closes and goes
against the 2026-11-12 ruling; the second critic also showed the 30-minute rule would have fired on healthy
start-ups (the host-load hold alone paused starts in up to half the passes, and the 18th start has taken up to
24 minutes). The cost of keeping: a restored task that cannot start for a reason nobody foresaw holds its files
until a person acts on the alert. **Leo's amendment:** a restored task whose dependency was re-opened while the
orchestrator was down is the exception. It loses all its locks at once, because it might otherwise block the
very task it depends on (5.3).
**Decompose note (2026-12-13):** "keeps its files" now follows task 10216's status rule for a waiting hold, so a
restored task set to `blocked` or `deferred` while it waits keeps them too, and cancelling the task is what
ends the hold (5.3).

**Choice 4. A task that keeps being there when the process dies.** Recommended: count only **unclean** stops
with no outcome in between (an outcome is a finished plan step, a verify result, a review verdict or a queued
merge request). At 2 the task is not restored and takes today's path. Clean stops, which are the routine
redeploys, never count, so a healthy task in a long phase is not penalised.

**Choice 5. Whether to save the verify of a task stopped after a green verify.** Recommended: do not build it.
When a kept branch is started again, `orchestrator/src/orchestrator/git_ops.py::GitOps.create_worktree` rebases
it onto main before the record of the earlier green verify is read
(`orchestrator/src/orchestrator/verify_checkpoint.py::green_checkpoint_at_tip`); the rebase changes the branch
tip, the record no longer matches, and the verify runs again. Skipping the rebase would save it, but:
- the saving is at most the 24 tasks stopped in review over 9 restarts (a bound);
- it would accept a green taken against an old main. The merge phase runs no verify of its own after its rebase
  (`pre_merge_reverify: false`, task 6580), so the first check against current main would be the merge queue's
  full verify, on the one lane everything shares.

## 7. Contract

*Re-cut at decompose (2026-12-13): the scheduler half names what tasks 10216 and 13821 landed.*

`resume_record` (new module; names are for the architect, the rules are fixed):

- `record_held(task_id, keys)`: called by the scheduler after any change to a task's held keys. Creates the row
  (first-start time now, count zero) or updates its keys.
- `record_restored(row, *, unclean_stop: bool)`: writes an old row back with the mark "restored, not yet
  started", keeping its first-start time and count, adding one to the count if `unclean_stop`.
- `record_started(task_id)`: clears the mark when the restored task is started.
- `record_released(task_id, *, shutting_down: bool)`: removes the row unless `shutting_down`.
- `record_outcome(task_id)`: sets the count to zero.
- `take_rows_for_restart() -> list[ResumeRow]`: returns every row, oldest first, and clears the table. An
  unknown schema version returns an empty list, clears the table and logs once.

Scheduler and lock table (landed names in code font; this plan's additions marked **new**):

- `Scheduler.restore_hold(task_id, modules, *, reason, kind, waiting_since=None)` is the one start-up restore
  entry (tasks 10093 and 10216). It takes every free key and names the rest. **New:** an all-or-nothing form
  for this plan: when any key is contested, it takes none and reports which. It also records the edges a
  start on queued work was built on, read from the task's stack-base ledger record.
- `RestoredHoldKind` (`orchestrator/src/orchestrator/restored_hold.py`): **new** value `resumed`, which waits for a
  start (a member of `_WAITING_KINDS`). So, with no further change: `Scheduler.held_task_ids` and
  `Scheduler.is_actively_held` leave it out (ruling esc-10216-5), and `start_first_order` makes it a member of
  the start-first step. Its `waiting_since` is the row's first-start time.
- `select_start_first` in `Scheduler._TICK_PHASE_ORDER` (task 13821) starts members. **New:** a phase ahead of
  it that starts the main-health-fix pin (T0); a phase before `empty_candidate_gate` that ends resumed holds by
  the release rules of 5.3 (T3); for the resumed kind, the claim requests exactly the restored keys (T3).
- The own-key rule (`ModuleLockTable._contended`, task 10216): a task is never refused, by a holder or a
  reservation, a key it holds. Reused unchanged.

Invariants:

1. After every change to the lock table made for a task, the task's row has exactly its held keys.
2. A row is removed on every release except one made while the process is shutting down.
3. No row from the old process survives a start-up unless the step wrote it back for a restored task.
4. A restored task holds all of its keys or none.
5. A task with a recovered merge request or a rejoin stamp is never restored by this step.
6. A restored hold ends only when its task starts, is `done` or `cancelled`, lands, or has a dependency
   positively seen as re-opened. Time alone never ends it; neither does a refusal of any kind, a failed read,
   a `blocked` or `deferred` status, a reserve put-back, or another restart.
7. A resumed task passes every dispatch check an ordinary task passes.
8. A task is never refused its own files because of a reservation.
9. The step cannot fail the start-up.
10. The main-health-fix pin, when every gate admits it, is started before any start-first member.

Configuration (new keys): `restart_resume.enabled` (default false until the gate in section 9),
`restart_resume.hold_alert_secs` (7200), `restart_resume.max_unclean_stops_without_outcome` (2). None goes into
a project yaml until every orchestrator runs the code (an old process files an unknown-key escalation on
reload); the gate adds `enabled`.

## 8. Boundary tests (through the start-up sequence and the scheduler, not the lock table's internals)

| Scenario | Before the stop | After the start-up |
|---|---|---|
| Clean stop, task implementing | holds 3 files, plan with a finished step | files restored; started before any other task; a pending task declaring one of the files is not started |
| Unclean stop, restart within 10 minutes | same; the dead run's owner stamp is still fresh | stale stamp cleared; files restored; started first |
| Plan refinement before the stop | the plan swapped one file for another | the restored files are the refined set |
| Widening in the implement phase before the stop | one more file taken | the restored files include it |
| Status changed while down | task set to `deferred` | nothing restored; summary gives the reason |
| Branch already on main | landing raced the stop | step 2d marks it done; nothing restored |
| A dependency was re-opened while down | mid-work | nothing restored (test 7); summary gives the reason; the dependency can take a file they share |
| A dependency is re-opened while a restored task waits | restored, waiting | at the next scheduler pass: not started; all its files released; `pending`; an event names it |
| Built on work waiting in the merge queue, base still queued | mid-work, ledger record with edges | restored with its edges; not released (the verdict names sealed dependencies) |
| Host-load hold after three starts | 6 restored | the other 3 keep their files and start when the hold lifts |
| A pin is blocked by a restored file | pin reserves the file | the restored task still starts; the pin gets the file after it |
| A holder limit was lowered | two live tasks share a two-holder file; new limit is 1 | the older attempt is restored; the other holds nothing |
| Scheduler paused at start-up | 2 restored | both keep their files; one alert after the limit; started on resume |
| Paused at start-up, then another restart | 2 restored, not yet started | both restored again; count unchanged |
| Unclean stop, task had an open escalation | in progress under the dead run's stamp | blocked, as step 2d would; nothing restored |
| Dependency status cannot be read in a pass | restored, in the set | keeps its files; waits |
| Declared files name one the row lacks, and a pin reserves it | restored | started with the row's keys; takes the other file later, after the pin |
| Recovered merge request, or rejoin stamp | task waiting in the merge queue | not touched by this step |
| Two unclean stops, no outcome between | count reaches 2 across the restarts | nothing restored the third time |
| An outcome between two unclean stops | a step finished | count back to zero; restored |
| Any number of clean stops | long plan phase | restored every time |
| Owner stamp | resumed task running | its owner is the new run |
| Switch off | rows present | nothing restored; rows cleared |
| Step raises | corrupt row | start-up completes; nothing held; rows cleared; one event |
| Claimant lease round after the restore | restored, waiting | the row carries no claimant; the task is started (the esc-10216-5 fault, for this kind) |
| Main-health-fix pin and a resumed task, one free slot | both startable | the fix is started; the resumed task on the next pass |
| A waiting rejoin task stamped after the stop, and a resumed task | both waiting | the resumed task is started first (older wait start) |
| Restored task set to `deferred` while it waits | restored, waiting | keeps its files; restored again at the next restart; `cancelled` releases them |
| The allowance reserve refuses a resumed task after its claim | restored, picked | still holds its restored keys, still waiting (task 13826) |

## 9. Decomposition plan

*Re-cut at decompose (2026-12-13). Task ids: `plans/resume-interrupted-tasks-prd.capability-manifest.md`.*

Five tasks and one gate, serialised because each of T0 to T3 edits `scheduler.py` and T1, T2 and T4 edit
`harness.py`.

- **T0. The main-health-fix pin ahead of the start-first step** (Leo, 2026-12-13). One phase in
  `Scheduler._TICK_PHASE_ORDER` ahead of `select_start_first`, named `select_main_health_fix`, starting the
  main-health-fix pin through the shared dispatch loop (`Scheduler._dispatch_first_admitted`); a refusal leaves
  the pin phase to handle it as today; OPERATIONS.md §"Start-first step" and the ARCHITECTURE.md pipeline
  listing; tests through `acquire_next`. Signal: with a startable main-health-fix pin and a waiting rejoin task
  and one free run slot, `acquire_next()` returns the fix, and the tick event names the new phase as terminal;
  on the next pass the rejoin task. Prerequisite: task 13821 (done). It applies to rejoin tasks from the day it
  lands, so it is not folded into T3.
- **T1. The resume record.** `resume_record.py` (new), the one write hook at the scheduler's lock changes
  (`scheduler.py`; section 5.1 lists the sites), the shutdown signal passed to the scheduler (`harness.py`),
  tests. Open question 1 is settled: its own module and its own table. Signal: at a quiet moment the rows
  equal what `get_scheduler_state` reports as held per task; after a clean stop and after a killed process the
  rows are still there. Prerequisite: T0 (same file).
- **T2. Restore at start-up.** Step 2d reports the tasks it reverted; the restore step with its seven tests;
  the all-or-nothing form of `Scheduler.restore_hold`, with edges from the stack-base ledger; the `resumed`
  kind of `RestoredHoldKind`; the three keys (`config.py`); the summary event; `OPERATIONS.md`; tests,
  including a restart through the real claimant-lease step. Signal: the restore rows of section 8; with the
  switch on, a restart emits `restart_resume_summary`, restored tasks appear as holders in
  `get_scheduler_state` and in its start-first queue, and no restored row carries a claimant. Prerequisites: T1
  and task 10216 (done).
- **T3. Resumed first, and the release.** The release phase before `empty_candidate_gate` with its positive
  evidence rule; the start with exactly the restored keys; the release event; tests. Signal: the ordering,
  host-load, pin, dependency, status and put-back rows of section 8. Prerequisites: T2, task 13821 (done) and
  task 13826 (the reserve put-back keeps a restored hold).
- **T4. The alert and the count.** The harness alert service and its escalation; the outcome hooks
  (`orchestrator/src/orchestrator/mcp/plan_tools.py::mark_step_done`, the verify and review results in
  `workflow.py`, the queued merge in `merge_lane/intake.py`); tests. Signal: the pause, count and outcome rows of
  section 8. Prerequisite: T3.
- **Gate. Switch it on and read two restarts** (a human gate). `restart_resume.enabled` goes to true by a yaml
  change after every dark-factory orchestrator has restarted on T0 to T4 (a new key goes into the yaml only once
  the running process knows it). Rows are written whatever the switch says, so the first restart after the
  change is already a real one. For each of two restarts the gate reports, from the `restart_resume_summary`
  events and the lock events: tasks mid-work at the stop; restored; not restored, by reason; minutes until the
  last restored task started; files taken from a restored task by another (expected 0); alerts filed; how long
  the main-health-fix pin, if one was pinned, waited. **Leo's 2026-12-01 addition:** for each restart, the number
  of wide high-priority tasks (8 or more declared files, priority high or critical) that get a first start in
  the 30 minutes after it and in the following 14 days, against the same count before the switch (counting rule
  and scripts: `plans/lock-handoff-study-2026-11-12/option-e-2026-12-01/recount/` and `replay/RESULTS.md`,
  untracked). Restarts were a main route by which such tasks got their files, which this plan closes; Leo should
  see the drop measured. Leo rules keep or switch off. Prerequisite: T4.

## 10. Pre-conditions

As of 2026-12-13, all landed:

- Task 7277 (done): a recovered merge request's task is owned and not set back to `pending`.
- Task 10093 (done): a recovered merge request's task holds its files again.
- Task 10216 (done): the restore entry, the typed restored-hold record, the own-key rule, and the waiting-hold
  rule of esc-10216-5.
- Task 13821 (done): the start-first step.

Open: task 13826 (the reserve put-back), which T3 depends on.

## 11. Cross-plan seams

| Other work | Direction | What crosses | Owner |
|---|---|---|---|
| Tasks 7277, 10093 | beside | tasks with a merge request in the queue; test 1 keeps the populations apart; 10093's restore runs first | those tasks |
| Task 10216 (`plans/one-merge-request-per-task-prd.md`, D18 and D19) | consumes | the restore entry, the typed restored-hold record, the own-key rule, the waiting-hold rule, the status rule for a waiting hold | 10216 built them (done); T2 and T3 add the `resumed` kind and its release rule. Rejoining tasks keep D19's release rules |
| Task 13821 | consumes | the start-first step and its snapshot queue | 13821 built it (done); T2's kind makes resumed tasks members; T0 puts the main-health-fix pin ahead of it |
| Task 13826 | consumes | a reserve put-back keeps a restored hold | 13826; T3 depends on it |
| Task 10941, the claimant lease | beside | a resumed hold is left out of the lease's input by its kind | 10941 (done); T2 tests it through the real start-up step |
| `plans/start-on-queued-work-prd.md` (tasks 12586, 12587, 12588, 12591) | beside | a resumed task built on queued work is restored with its ledger edges and counted as its claim was; the claim is one of T1's hook sites; a sealed dependency is not a re-opened one | T1 and T2 (this plan landed second); 12591 owns a later start of a task with a ledger record |
| Task 10214, a merge submitted for a task holding no files | beside | it may take a free file during start-up before the restore step runs | accepted: whichever comes first holds the file |
| Task 5153, silent running workflows | beside | a resumed task that goes silent after it starts, a capped account included | 5153, for all tasks |
| Task 7736, a failing rebase when a branch is started again | beside | untouched unless Leo takes choice 5 | 7736 (done) |
| Durable fairness state | beside | reservations and skip counts across a restart | task 3824 was cancelled; nothing in this plan restores them |
| Startup-hardening plan | rule | start-up steps are non-fatal | that plan; invariant 9 |

## 12. Out of scope

- Skipping verify or review, and the reviewer-session fallbacks (section 2, choice 5; task 4802).
- Reservations, skip counts and watchdog counts across a restart (task 3824; the trial runs to 2026-11-30).
- Draining running tasks to a phase boundary before a stop (ruled 2026-10-04).
- Re-attaching to a verify that was running at the stop.
- Capped agent accounts (section 2).

## 13. What changed

From draft 1 (first critic):
- The harness no longer launches workflows; it restores files and the scheduler starts the tasks.
- The record is written at every lock change, plan refinement included.
- The restore runs after step 2d.
- "Skip the verify" left the plan (choice 5).
- The shutdown signal is `Harness._draining`.

From draft 2 (second critic, and Leo's question about the 30-minute limit):
- A restored task keeps its files until it starts; time never releases them; an alert replaces the release.
  This removes the cliff the second critic measured and the false claims about capped accounts and paused
  schedulers.
- A check that fails only for now (host load, pause, cooldown) makes the task wait; it no longer loses its files.
- A reservation no longer locks a restored task out of its own files.
- The count survives a restart (draft 2 reset it every time) and counts only unclean stops.
- The step handles the unclean stop that restarts within 10 minutes, and step 2d reports what it reverted.
- The file-list comparison is replaced by "the settings that shape lock keys are unchanged", and the row's keys
  are the one source for what is restored.
- The restore entry is attributed to whichever of tasks 10093 and 10216 lands it.

From draft 3 (third critic, and Leo's rulings):
- A restored task whose dependency was re-opened loses all its locks (Leo), but only on positive evidence; a
  failed read means wait.
- The fast restart after a crash goes through step 2d's own rule, so a landed or escalated task is not restored.
- A restored task that was not started before the next restart is restored again.
- A restored task is started with exactly its row's keys.
- The unclean-stop signal is named; the restore and release emit lock events; T2 depends on task 10216.

From the decompose (2026-12-13, gate task 10301), against main `8523515f07`:
- The "resumed-first set" is gone. Task 13821 built one start-first step for waiting rejoin tasks; a resumed
  task is one more kind of waiting hold in task 10216's typed record and so a member of that step.
- Leo ruled that the main-health-fix pin stays ahead of the step. It is a new task (T0), since it applies to
  rejoin tasks already.
- The restore entry is the landed `Scheduler.restore_hold`; this plan adds an all-or-nothing form and the
  `resumed` kind. The reservation rule was delivered by task 10216; T3 no longer carries it.
- A restored hold now ends on `done` or `cancelled` (task 10216's status rule), not on any status but
  `pending`. A blocked or deferred restored task keeps its files.
- The dependency release reads the three-state dependency verdict (task 6518): UNSATISFIED on the local or
  delivered-check arm. The draft's remark that the verdict cannot tell a missing status from a re-opened
  dependency is no longer true. A sealed dependency (start on queued work) is not a re-opened one.
- The start-up step does not restore a task with a re-opened dependency (test 7), so a restore is not
  followed by an immediate release.
- "The eligibility check says why it refused" is dropped. No refusal releases a hold any more, so the
  distinction served only the alert, which reads its reasons from the row.
- A resumed task built on queued work is restored with its ledger edges (the 12-03 seam).
- The release check is its own phase before `empty_candidate_gate`.
- T3 depends on task 13826 (the reserve put-back).
- The gate also reports wide high-priority first starts (Leo, 2026-12-01) and the main-health-fix wait.
- The four open questions are settled (section 14).

## 14. Open questions (tactical)

Settled at decompose on 2026-12-13:

1. Where the table lives: its own module and its own table, not `run_store.py`.
2. The alert's default: 2 hours, as Leo ruled on 2026-11-15 (choice 3). The rejoin alarm's 6 hours is a
   different hold and a different default.
3. How a restored hold is told apart from a live one: by its kind. `resumed` waits for a start, so
   `held_task_ids` and `is_actively_held` leave it out (ruling esc-10216-5, built by task 10216).
4. Whether to check `lock_depth`: keep the check. A change of `lock_depth` is rare, and a restart after one that
   restores nothing is the safe outcome; the summary names the reason.

No open questions remain.
