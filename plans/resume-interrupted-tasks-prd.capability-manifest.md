# Capability manifest: resume interrupted tasks with their files after an orchestrator restart

**PRD:** `plans/resume-interrupted-tasks-prd.md` · **Sidecar:** `plans/resume-interrupted-tasks-prd.capability-manifest.yaml`
**Code anchors** verified against main `8523515f07` (2026-12-13). Cited by symbol.
**Decompose record** of gate task 10301 (escalation esc-10301-1), 2026-12-13.

This file is rendered from the sidecar; the two carry the same bindings. Every `grep:` pointer was resolved
against main (the path exists; the dotted name was found by an AST walk of the file at main). Every mechanical
`delivered_check` was run with `git grep -E` at main and fails there as written (each expects `present` and is
absent at main).

Legend: `producer:Tn upstream` names a task of this plan in the dependency closure; `producer:task-N` an existing
task. `built here` is delivered by the task itself and carries a `delivered_check`.

**The check patterns are names the tasks must use.** This decompose fixes them; each task's description lists
them: the phase `'select_main_health_fix'` (T0); `take_rows_for_restart` and `record_held` (T1); the kind value
`RESUMED = 'resumed'`, the event `restart_resume_summary` and the key `max_unclean_stops_without_outcome` (T2);
the phase `'release_resumed_holds'` (T3); the agent role `harness-restart-resume-wait` and calls of
`.record_outcome(` (T4).

Signal leaf: Gate.

**Task ids:** T0 = task 13854, T1 = task 13855, T2 = task 13856, T3 = task 13857, T4 = task 13858, Gate = task
13859 (stamped in the sidecar by `commit_planning`). Carrier of this record: task 13853.

---

## T0: The main-health-fix pin ahead of the start-first step

*Leo's ruling of 2026-12-13 at gate 10301. Applies to waiting rejoin tasks from the day it lands. Edits scheduler.py, so T1 is serialised behind it. Prerequisite: task 13821 (done).*

- `tick-phase-order` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._TICK_PHASE_ORDER` the single source of start order; the new phase goes ahead of select_start_first. **PASS**.
- `start-first-step` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._phase_select_start_first` producer:task-13821 (done). **PASS**.
- `shared-dispatch-loop` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._dispatch_first_admitted` the loop the new phase calls; no fifth copy. **PASS**.
- `main-health-fix-predicate` → `grep:orchestrator/src/orchestrator/main_health_fix_owner.py::is_main_health_fix` `grep:orchestrator/src/orchestrator/overrides.py::OverrideStore.pin_main_health_fix` who the fix is and how it is pinned. **PASS**.
- `main-health-fix-phase` → built here; one phase ahead of select_start_first. **PASS**.
  - delivered_check: grep present, pattern `'select_main_health_fix'`, paths `orchestrator/src/orchestrator/scheduler.py`

## T1: The resume record

*Intermediate; consumed by T2's start-up step. Serialised behind T0 (scheduler.py).*

- `lock-change-sites` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.handle_blast_radius_expansion` `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.acquire_uncontested` `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.release` `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._claim` `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._unclaim` the sites one hook must cover. **PASS**.
- `shutdown-signal` → `grep:orchestrator/src/orchestrator/harness.py::Harness.run` Harness._draining is set in the shutdown path before any workflow is cancelled. **PASS**.
- `resume-record-module` → built here; orchestrator/src/orchestrator/resume_record.py with its own table. **PASS**.
  - delivered_check: grep present, pattern `def take_rows_for_restart`, paths `orchestrator/src/orchestrator/`
- `resume-record-write` → built here; the write the scheduler's hook calls. **PASS**.
  - delivered_check: grep present, pattern `def record_held`, paths `orchestrator/src/orchestrator/`

## T2: Restore at start-up

*Intermediate; makes resumed tasks members of the start-first step through their kind. Ships with restart_resume.enabled false.*

- `restore-entry` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.restore_hold` producer:task-10216 (done); T2 adds the all-or-nothing form. **PASS**.
- `restored-hold-record` → `grep:orchestrator/src/orchestrator/restored_hold.py::RestoredHoldKind` `grep:orchestrator/src/orchestrator/restored_hold.py::RestoredHold` `grep:orchestrator/src/orchestrator/restored_hold.py::start_first_order` the typed record; a waiting kind is a start-first member. **PASS**.
- `waiting-hold-rule` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.held_task_ids` `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler.is_actively_held` ruling esc-10216-5, built by task 10216. **PASS**.
- `startup-steps` → `grep:orchestrator/src/orchestrator/harness.py::Harness._reconcile_stranded_at_startup` `grep:orchestrator/src/orchestrator/harness.py::Harness._recover_crashed_tasks` `grep:orchestrator/src/orchestrator/task_ground_truth.py::TaskGroundTruth.recovery_for` `grep:orchestrator/src/orchestrator/run_store.py::RunStore.finish_run` steps 2c and 2d, the fast-restart rule and the unclean-stop signal. **PASS**.
- `stack-base-ledger` → `grep:orchestrator/src/orchestrator/branch_stack.py::StackBaseLedger` the edges a start on queued work was built on. **PASS**.
- `resume-record` → producer:T1 upstream. **PASS**.
- `resumed-kind` → built here; a new RestoredHoldKind value that waits for a start. **PASS**.
  - delivered_check: grep present, pattern `RESUMED = 'resumed'`, paths `orchestrator/src/orchestrator/restored_hold.py`
- `summary-event` → built here; one restart_resume_summary event per start-up. **PASS**.
  - delivered_check: grep present, pattern `restart_resume_summary`, paths `orchestrator/src/orchestrator/`, `shared/src/shared/`
- `restart-resume-config` → built here; the three keys of section 7. **PASS**.
  - delivered_check: grep present, pattern `max_unclean_stops_without_outcome`, paths `orchestrator/src/orchestrator/config.py`

## T3: Resumed first, and the release

*Intermediate; depends on task 13826 so a reserve put-back keeps a restored hold.*

- `dependency-verdict` → `grep:orchestrator/src/orchestrator/dependency_verdict.py::deps_verdict` `grep:orchestrator/src/orchestrator/dependency_verdict.py::DepState` `grep:orchestrator/src/orchestrator/dependency_verdict.py::DepsVerdict` three states; UNSATISFIED is the positive evidence; sealed_dependencies names a start on queued work. **PASS**.
- `empty-candidate-gate` → `grep:orchestrator/src/orchestrator/scheduler.py::Scheduler._phase_empty_candidate_gate` the release phase goes before it. **PASS**.
- `own-key-rule` → `grep:orchestrator/src/orchestrator/lock_table.py::ModuleLockTable._contended` producer:task-10216 (done). **PASS**.
- `reserve-put-back` → `grep:orchestrator/src/orchestrator/harness.py::Harness._put_back_if_reserve_holds` producer:task-13826 upstream (a dependency of T3). **PASS**.
- `resumed-kind` → producer:T2 upstream. **PASS**.
- `release-phase` → built here; the per-pass release of resumed holds. **PASS**.
  - delivered_check: grep present, pattern `'release_resumed_holds'`, paths `orchestrator/src/orchestrator/scheduler.py`

## T4: The alert and the count

*Intermediate; the last code task before the gate.*

- `rejoin-wait-shape` → `grep:orchestrator/src/orchestrator/rejoin_wait.py::RejoinWaitPass` `grep:orchestrator/src/orchestrator/harness.py::Harness._run_rejoin_wait_pass` the periodic service shape the alert follows. **PASS**.
- `outcome-sites` → `grep:orchestrator/src/orchestrator/mcp/plan_tools.py` `grep:orchestrator/src/orchestrator/merge_lane/intake.py` a finished step (the mark_step_done tool) and a queued merge; the verify and review results are in workflow.py. **PASS**.
- `resume-record` → producer:T1 upstream. **PASS**.
- `hold-alert` → built here; the alert's escalation is filed under its own agent role. **PASS**.
  - delivered_check: grep present, pattern `harness-restart-resume-wait`, paths `orchestrator/src/orchestrator/`
- `outcome-hooks` → built here; every outcome site resets the count. **PASS**.
  - delivered_check: grep present, pattern `\.record_outcome\(`, paths `orchestrator/src/orchestrator/`

## Gate: Human gate: switch restart-resume on and read two restarts

*Signal leaf. A human gate; it fires when T4 is done, and the switch waits for every orchestrator to run T0 to T4.*

- `restart-resume-shipped` → producer:T4 upstream. **PASS**.
- `two-restart-readout` → built here; the report of section 9 for two restarts, then Leo's ruling. **PASS**.
  - delivered_check: manual. A human reading of two live restarts; no mechanical check expresses it.
