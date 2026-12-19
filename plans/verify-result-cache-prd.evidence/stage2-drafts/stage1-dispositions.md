<!-- Revision seat, stage-1 drafting, 2026-12-08. For the lead. Files: stage1-amendment-verify-cache-prd-A7.md ("A7"), stage1-amendment-rotating-schedule-prd-14.md ("S14"), stage2-design-record.md ("the record"). Code read at main cd0b610fb3. Drafts 6 and 7 were not touched. -->

# Stage 1: dispositions

## 0. What I could not write as given

1. **"The audit's narrowed confirm re-runs it" is not how a test that fails only under observation is
   handled.** A test the lane's confirm clears is offered to the flake ledger and flake debt by the lane's
   own rule (`offline_lane_episodes.py::LaneEngine._cleared_debts`, then `_record` with
   `FlakeCallSite.offline_lane`). That code is in the deployed orchestrator. Keeping such a test out "under
   its own flag" there needs a new signal from the command's output into the lane engine, and a redeploy.
   So I wrote: when a module's observed run is not a clean green, the audit runner runs that module's test
   leg again unobserved in the same command, and prints the unobserved run's result. A test that failed
   observed and passed unobserved is flagged `failed_only_observed` in the observation store and never
   reaches the lane. The narrowed confirm is unobserved (no observation when node ids are given). Cost:
   one more run of each module not green under observation, on observed passes only.
2. **"The audit's verdict must not change" holds with one stated exception.** A module that is green under
   observation is reported green without an unobserved run. The strict form (an observed run added after
   the unobserved audit) costs 2.9 to 4.2 CPU-hours a day. Written-in item 1 says so.
3. **Length.** A7 is 524 lines, over the 350 to 450 asked. 103 of them are table rows (37 leaves, 25
   boundary rows) and about 40 are headings and blank lines. I cut prose twice; going lower means dropping
   a section. S14 is 71 lines, the record 358.
4. **"No redeploy needed" holds only because of two choices I made.** (a) The observation switch is an
   option on the audit's command line, not a `verify_cache` key: `config.py::VerifyCacheConfig` has
   `extra='forbid'`, so the running orchestrator would refuse a new key there until redeployed. (b) The
   report and the census file their own rows through `curator_submit.py::submit_task_batch`, in place of
   draft 6's background service in the harness. If you want the service, stage 1 needs one redeploy.
5. **The capstone's "fourteen days of data" is written as "at least ten observed passes in the fourteen
   days after the later of the observation switch going live and the second test-environment switch
   landing".** Your wording did not say how many passes make fourteen days of data.
6. **The record assumes the evidence folder's `stage2-drafts/` holds `drafts6-critic-findings.md` and
   `revision5-dispositions.md` beside drafts 6 and 7.** It cites both by name.

## 1. What I decided myself

Each is in A7.11 "written in unless he objects" where it has a price.

1. Items 0.1, 0.2, 0.4 and 0.5.
2. **Every test of an observed pass is observed in full.** No "needs a recording" selection: nothing is
   keyed in stage 1, so there is nothing to select by.
3. **Stage 1 records raw facts apart, so that stage 2 can price both readings** (your constraints from
   findings 6, 7 and 9): other threads' functions apart from the test's set; every load record of one
   content kept, with the worker and the test that triggered the load; a package's records under the
   toolchain identity without the orchestrator's code; what dynamic imports returned; the widest key priced
   over the worker's loaded files and over the test's own imports.
4. **The observer writes after each test** (finding 5), so a session that dies keeps what it had.
5. **The shim is named as built substrate**: source tracked beside the tracer's module, compiled by the
   audit runner at the start of an observed pass into that pass's directory in the store. "A form that
   needs none" is open question 14, not a first step.
6. **The observation store** is under the main checkout's `data/`, found through
   `shared/project_layout.py::main_checkout_of`, as `cli.py::verify_cache_record_run_cmd` finds the registry.
7. **The closure rule** as you specified it, plus two things kept from draft 6: annotations are followed,
   and a function that ran while a module loaded is keyed by body when the closure reaches its name. Say if
   either should be a reported variant instead.
8. **The key's home is a new module, `verify_cache/report_key.py`.** `keys.py`, `per_test.py`, `replay.py`,
   `recorder.py`, `registry.py` and `policy.py` are not edited (I11), so that nothing changes at a verify
   even after the next ordinary redeploy. Draft 6's κ1 changed how the deployed keyer keys a listing; that
   is not in stage 1.
9. **Five fall-back leaves:** the spawn-seam guard, the `fused-memory` helper, the depth-table validator,
   `Mem0RetryPolicy.__post_init__` and `pydantic_spec`. That is the critic's "trivially fixable" (β1, β5,
   the depth-table site) and "fixable" (β7) plus the guard. Their acceptance goes through `source_model`,
   so each depends on K1.
10. **The 10% threshold marks rows in the report; no escalation in stage 1.**
11. **Test-environment leaves** split per the critic's decompose items 2 and 3: W1, H1 and C1 are three
    leaves; σC's signal is mechanical and the waits are predicates. They depend on F1 (filing) and X1
    (yaml order) only. The uv directories are read from the real environment before masking, so no path
    is in a tracked file.
12. **Yaml order** X1, σC, σO, σR, σX. The observation switch therefore waits for the census switch, not
    the other way round.
13. **The schedule's code per file carries two extra facts** for a `VALUE` file (bound-due; on its rotation
    turn). You asked for the run reason only. Without them stage 2 cannot size the safe form from the
    record, because the planner decides `VALUE` first.
14. **Tasks 12825, 12707 and 12738 are parked behind the capstone** (they change the keyer as built);
    12729, 12706, 12735 and 12737 are closed as absorbed; 12710 and 13026 follow X2. I did not read the
    text of 12738: re-read it at decompose.
15. **Open question 8's ticket stays open** and is carried to stage 2.
16. **In the record, positions 15 to 20 and 22 are marked "the lead's recommendation"** although several
    were the revision seat's choices. The four markers you gave have no "author's" class.

## 2. Verified against code, at main `cd0b610fb3`

- `verify_cache/audit_run.py`: `run_audit` runs each module's test leg then the lint and type legs;
  `select_runs` narrows to node ids in the isolated-rerun form; `module_env_overlay` sets the cache off for
  each child; `gate_path`'s docstring says the runner is started under the lane tree's own environment;
  `DEFAULT_LOG_DIR` is inside the tree.
- `dark-factory-orchestrator.yaml`: the `verify-cache-audit` entry runs `uv run --project orchestrator
  orchestrator verify-cache audit-run --config ...` with `confirm_appends_ids: true`, and its comment says
  nothing may follow `--config` (so the new option goes before it); `verify-cache-record` is
  `enabled: false`.
- `offline_lane_confirm.py::narrowing` and `::appended_ids_argv` (the confirm appends ids as arguments);
  `offline_lane_episodes.py::LaneEngine._cleared_debts` and `::_record` (cleared tests go to the flake
  ledger).
- `config.py::VerifyCacheConfig` forbids extras; `config.py::LaneCommand.confirm_appends_ids` is part of
  the hot-reloaded `git.offline_lane_commands` leaf.
- `curator_submit.py::submit_task_batch(base_url, arguments_list, ...)`; `config.py`'s fused-memory block
  has a `url`.
- `cli.py`: `record-run` imports `record_run` lazily; nothing else in the orchestrator imports it.
- `shared/project_layout.py::main_checkout_of` exists.
- `merge_test_schedule/plan.py::_decide` order, `::FileDecision`, `model.py::RunReason` (nine values).
- The five fall-back functions exist by name at their paths (checked in the previous round).
- Schedule plan section 6.5: the `schedule` block as specified has no per-file run reason.
- By script, on the four files: results in section 4.

## 3. Carried over unchecked

- Every measured figure, as quoted in draft 6 and its four reports (checked there, not again).
- The critic's own counts (87 added, 18 removed, 377 landings, about 790 places; 2.9 to 4.2 CPU-hours;
  47% of gate test time; 155 of 161), which the critic marks as unreviewed.
- That eight of the pilot's tests hang or fail without the shim (the pilot's Q1).
- Why each of the fall-back places left to stage 2 cannot be fixed plainly: the critic's reading of the
  docstrings and of the merge-lane quality plan, not re-read by me.
- That a lane command can reach the fused-memory server, and that `strace` works in the lane's command
  environment: both are first steps or predicates in A7.
- Tasks 13010, 12445, 12433 as the forms for the predicates and reload steps: from the schedule plan's
  section 13, not re-read in the task store.
- The 30-day lapse of the old recordings: `RECORDING_MAX_AGE` as draft 5 cites it.
- About 3,250 enumerated files (the earlier drafts' figure).
- Leo's words: from HANDOFF.md section 2, your briefs and `result-successor.md`.

## 4. Script checks, final run

- No home, scratch or fleet path, and no "2026-12-09", in any of the four files.
- A7: every section cited exists (in A7, S14 and the record); rows 26 to 50 contiguous and each carried by
  a leaf; invariants I11 to I19; open questions 9 to 14; 38 leaf rows, no duplicate label, no label used
  without a row; seven written-in items. A7 takes no decision numbers: its top comment says so.
- All task ids in the four files exist in the task store (read-only).
- Every mention of "replay", "skipped" and "merge verify" in A7 was read: each is a negation (nothing is
  observed, skipped or edited there), a description of what the report measures, or stage 2's scope. None
  promises a replay, a stored pass or a change at a merge verify.
