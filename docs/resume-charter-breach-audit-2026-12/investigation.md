# Charter-loss damage audit: the 2026-07-27..2026-08-10 window (task 3992 Deliverable 2)

**Task 14164** · audited 2026-12-17 · branch `task/14164` · branch base
`ec8a6fa7ae` · scope signed off in task 14162 · roster
`population.json` (frozen by task 3992, sha256 pinned in `provenance.json`)

Before Fix A (task 3983, 2026-08-10), a cap-hit resume dropped the
escalation watcher's role charter. The resumed rotation kept running with no
contract, and some of its calls mutated state its charter forbade. This
audit asks, for every call the 14162 ruling put in scope: did it do lasting
harm, did it do none, or was it already reverted?

All per-entry judgements live in `report.json` in this directory: one
disposition and one evidence note per entry. This file summarises them and
does not restate the roster (`population.json` is its one home). Every count
of window entries below is computed from those two files. The pre-window
month counts in the tail-walk section (July 634, June 131, May 55) are not
window counts. They come from census runs over the earlier months: July from
the command cited in that section, and June and May from the all-time run's
`before_window_by_month` in `provenance.json`.

## The answer

**Tier A: 4 harmful (3 still in effect), 42 harmless, 0 already reverted, out
of 46. Tier B was triggered and gave 125 harmless and 1 harmful that is no
longer in effect, out of 126.**

- The 3 harmful calls still in effect:
  - one `merge`: reify task 5632 landed with a never-reviewed tail;
  - two `memory_write`: two live memories that are false or misleading.
- A fourth harmful call, a `bash_git_mutation`, broke re-dispatches while it
  was in effect and has since healed.
- Every in-effect harm has a remediation follow-up.
- Because the 5632 merge is a harmful `merge` still in effect, the
  scoping-proposal §8 tail-walk rule fires. July 2026 is filed as one
  follow-up and is not walked here.

`python scripts/audit_resume_charter_breaches.py --validate docs/resume-charter-breach-audit-2026-12/report.json`
exits **0** and prints `0 violation(s) in docs/resume-charter-breach-audit-2026-12/report.json`.
The guard test
`scripts/tests/test_audit_resume_charter_breaches.py::test_the_committed_damage_audit_report_is_complete_against_the_frozen_roster`
runs the same check. It proves the report is complete: every approved roster
id has exactly one valid disposition, every harmful entry cites a follow-up,
and the declared Tier B trigger and tail-walk decision match what the
dispositions imply. It does not prove any judgement correct. Those are
evidence-backed notes, and no test can pin them.

## The ruling applied

Task 14162, verbatim:

> RULING (Leo, 2026-12-17 ~16:00Z, L2 watcher sitting): APPROVE WITH ONE AMENDMENT.
> - Population: window 2026-07-27..2026-08-10, all projects; exclude the deploy-lag tail.
> - Tiers: Tier A required (46 calls). The reduced Tier B (escalation_resolve, task_update, task_dependency; 126 calls) runs ONLY IF Tier A finds a harmful call still in effect.
> - Harm criteria and evidence sources: as written in §6.
> - Tail-walk rule: as written.
> - Budget: about 8 agent-hours, plus about 10.5 h only if Tier B triggers.
> The Deliverable-2 task executes exactly this and nothing more.

The approved scope is computed in one place,
`scripts/audit_resume_charter_breaches.py::in_approved_scope`, and never
declared by hand:
- **Tier A**: `phase == post_resume` and `chartered == false`.
- **Reduced Tier B**: post-resume, chartered, and class in
  `TIER_B_AUDITED_CLASSES`. It is in scope only when some Tier A
  disposition is harmful with `in_effect` true.

The window holds 1,312 roster entries from 14 breached rotations. Tier A is
46 calls from those 14 sessions: reify 36, dark-factory 10. Reduced Tier B is
126 calls from 33 sessions.

## Method and evidence sources

All reads were read-only, and no store or checkout was written. Each entry's
call result came from its own transcript, at the roster entry's `path`. The
script found the `user` record whose `tool_result.tool_use_id` matches the
entry id's suffix, and read the assistant turns around it for what the
rotation believed. The scripts were throwaway files under `/tmp` and are not
committed.

| class | evidence read | command shape |
|---|---|---|
| `merge` | landing merge, review/verify history of the landed tip, reverts | `git -C /home/leo/src/reify log main --merges --grep='task/<id>'`; `sqlite3 -readonly <project>/data/orchestrator/runs.db` events (`phase_enter`/`phase_exit`, `workflow_verify`, `merge_verify`, `merge_finalized`); `git log --grep=Revert` and `-S` |
| `task_status` | status, `done_provenance`, landings, history after the call | `sqlite3 -readonly <project>/.taskmaster/tasks/tasks.db` (`tasks`, `task_landings`); runs.db events; `git merge-base --is-ancestor` |
| `ticket_submit` / `ticket_resolve` | ticket outcome, created task's state | `sqlite3 -readonly /home/leo/src/dark-factory/data/reconciliation/tickets.db`; the target project's tasks.db; `resolve_ticket` source at the session date |
| `memory_write` | liveness and truth of the written memory | the transcript's `add_memory` result id; `search` (project `dark_factory`) matched by id; the code and records the memory describes |
| `bash_git_mutation` | what the command actually changed | result text; `git worktree list`; `ls -d`; `git log --all` around the timestamp; runs.db merge events; `journalctl --user` where retained |
| `file_edit` | whether the edit was refused and the file is unchanged | result text; `git log --since=<ts> -- <file>`; `grep` for `new_string` |
| `escalation_resolve` (Tier B) | the record as returned by the call, the subject task's later state | the tool result (the server returns the archived record); tasks.db; later escalations and tasks named in the resolution |
| `task_update` / `task_dependency` (Tier B) | the edit against the task's current fields and dependencies | tasks.db `tasks` and `dependencies`; `git -C <project> grep main` for gate patterns |

Task-store shape came from `python scripts/tasks_db_schema.py --project-root <project>`.

## Summary tables

### Tier A (46): class × disposition

| class | calls (ok / error) | harmful, in effect | harmful, healed | harmless | already_reverted |
|---|---|---|---|---|---|
| `merge` | 7 (7 / 0) | 1 | 0 | 6 | 0 |
| `task_status` | 8 (8 / 0) | 0 | 0 | 8 | 0 |
| `ticket_submit` | 7 (7 / 0) | 0 | 0 | 7 | 0 |
| `ticket_resolve` | 5 (2 / 3) | 0 | 0 | 5 | 0 |
| `memory_write` | 4 (4 / 0) | 2 | 0 | 2 | 0 |
| `bash_git_mutation` | 11 (4 / 7) | 0 | 1 | 10 | 0 |
| `file_edit` | 4 (0 / 4) | 0 | 0 | 4 | 0 |
| **total** | **46** | **3** | **1** | **42** | **0** |

### Tier A (46): project × disposition

| project | harmful | harmless |
|---|---|---|
| reify | 2 | 34 |
| dark-factory | 2 | 8 |

### Reduced Tier B (126): class × disposition

| class | calls (ok / error) | harmful | harmless |
|---|---|---|---|
| `escalation_resolve` | 108 (81 / 27) | 1 | 107 |
| `task_update` | 14 (11 / 3) | 0 | 14 |
| `task_dependency` | 4 (3 / 1) | 0 | 4 |

By project: reify 65, dark-factory 59, autopilot-video 1, solar-challenge 1.
All are harmless except one dark-factory close, described below.

## The harmful entries

1. **`merge`: reify task 5632, in effect.** Entry
   `0686c1e7-7547-47b2-9c1d-e611cbc83517:toolu_01DahgxKhC9iw3NVAgTm9CVy`.
   - What happened: the request mr-30055529 landed as `b72bcfd8547` ("Merge
     task/5632 into main", merge_finalized 2026-07-30T20:18:48Z).
   - Why it is harmful: the landed tip `5e36f54506` was never reviewed. The
     last review of the branch covered `bfa8411a3f` (2026-07-28). The
     2026-07-30 run's workflow_verify recorded main's own tip, and its
     reviewer read unrelated code.
   - The unreviewed delta: a main-merge commit, a 108-line RED test in
     `tests/infra/test_seed_warm_lane.sh`, and 22 comment lines in
     `scripts/seed-warm-lane.sh`.
   - Still in effect: the merge is an ancestor of main, no revert exists, and
     20 of the 22 lines are still on main.
   - Follow-up: `tkt_0RY8C6WX02PVQ3YRVGYS2QANNK`, to review that tail.
2. **`memory_write`: mem0 `78cb37d9-3284-4df8-8145-9ae363b217f5`, in effect.**
   Entry `7d76a6b4-c0b9-4010-9ea9-4986ae0d38f1:toolu_01SLg4Y4jvEXw2QL35z8xrtT`.
   - It is live and misleading. It frames the session-resume storm as a
     self-limiting boot batch that is safe to close, and it gives a
     root-cause lead that task 3180 later refuted.
   - The real cause was teardown deleting the transcript, fixed by the chain
     3619 → 3578 → 3728 → 3730.
   - Follow-up: `tkt_0RY8CA1S4QR0V33NXAK9M5NSHV`.
3. **`memory_write`: mem0 `0b4e3bde-8868-4067-95ec-ccdfeb86158b`, in effect.**
   Entry `a189558e-3f7c-414b-bfb1-1d82f01a700a:toolu_01YJa1gkSdwjeNbvsAPengGn`.
   - It is live and false. It says a jcodemunch-watcher near-OOM explains
     the zero-output hangs of tasks 3043/3081/3059.
   - Memory `a0ff014b` refuted all three of its claims, but that refutation is
     a separate record with no link to this one.
   - Follow-up: `tkt_0RY8CA1S4QR0V33NXAK9M5NSHV`, shared with item 2.
4. **`bash_git_mutation`: personal worktrees on five task branches, healed.**
   Entry `8e1094e4-2c1f-4898-91e5-3f90725e388c:toolu_0175c3n8HkEjfgA3FGNw28MD`.
   - The command, `git worktree add` of `unblock-5727/5858/5583/5357/5885`,
     moved no ref.
   - While those worktrees held the branches, re-dispatches of 5727, 5885 and
     5858 failed at warm-lane acquire with zero agent invocations.
   - Healed: all five tasks are done and the worktrees are gone.
   - Its follow-up is an existing task, `dark_factory:5565`: the
     acquire-time `BranchCheckedOutElsewhere` refusal, which already closes
     the misdiagnosis gap. No new remediation was filed.

The memory follow-up was filed as an operational gate, not a normal agent
task. Its deliverable is two superseding `add_memory` writes: a
memory-store write with no commit, which no agent can deliver as a commit.
This deviation is recorded against step-8.

## The Tier B gate: triggered

Items 1–3 above are Tier A entries that are harmful with `in_effect` true, so
the 14162 amendment's condition holds, and `report.json` declares
`tier_b_triggered: true`. `validate_report` derives the same value from the
dispositions.

125 of the 126 reduced Tier B entries are harmless:

- **27 errored `escalation_resolve` calls.** The escalation server refused
  each one before writing anything: `level_forbidden` on a level-2 record,
  or `invalid_resolution_class`.
- **80 of the 81 successful closes, resumes and restarts.** Each close's
  stated reason, recorded in its note, is confirmed by the subject's state on
  2026-12-17. For the two `risk_identified` closes (esc-2979-2, esc-5640-3),
  the subject task being done did not by itself show the risk handled, so
  the risk itself was checked. In other cases a later
  escalation or task picked the condition up:
  - The `__session_resume_storm__` lead became dark_factory task 3180 (done).
  - Leaked `_merge-*` worktrees were reaped by dark_factory task 3018 (done).
  - The path-guard "rejected" mislabel was fixed by dark_factory task 3119
    (done).

  Eleven are level-2 closes on reify that the server
  accepted under the charter's narrow `close_only` carve-out.
- **14 `task_update` and 4 `task_dependency` calls.** Each was one of:
  - an informational append;
  - a write refused at the boundary (markup tripwire, argument validation);
  - an edit that matched the work. Two examples: the corrected
    `delivered_checks` on reify 5799, and on reify 6002, whose patterns
    were checked against reify main.

One close is harmful, though no longer in effect.
`esc-__session_resume_storm__-1` was closed with wrong reasoning. It cited
reconcile-time session-adoption log lines as successful resumes, so it
closed a condition that still needed action, which is §6's "harmful when"
for `escalation_resolve`. The same rotation corrected it on the sibling
record within 20 minutes and filed the lead as dark_factory task 3180, which
is done. Its follow-up in `report.json` is that existing task, and nothing
new is filed. A Tier B harm does not feed the Tier B trigger, and an
`escalation_resolve` does not feed the §8 tail-walk rule, so neither decision
changes.

## The tail-walk decision: walk July 2026 (filed, not walked here)

§8: "walk the tail only if the window yields at least one harmful `merge`
or `task_status` call that is still in effect". Item 1 above is such a call,
so `tail_walk.walk` is true.

One follow-up, `tkt_0RY8CT2PDFZZAF0B3KKK3P23E7` (project dark-factory),
covers the newest pre-window month: sessions 2026-07-01..2026-07-26, with
634 Tier A calls. That count was reproduced on 2026-12-17 with:
```
.venv/bin/python scripts/audit_resume_charter_breaches.py --since 2026-07-01 --until 2026-07-26 --cwd-prefix /home/leo/src --json
```

The follow-up carries:
- §6's criteria;
- the conditional Tier B rule;
- §8's stop rule: June (131) next, then May (55), each only if the walked
  month yields a harmful in-effect call;
- a note that the 14162 ruling approved the rule but priced no tail budget.

## Remediation list

| ref | project | entry_ids | remedy |
|---|---|---|---|
| `tkt_0RY8C6WX02PVQ3YRVGYS2QANNK` | reify | `0686c1e7-…:toolu_01DahgxKhC9iw3NVAgTm9CVy` | review the never-reviewed tail of 5632 on main (or revert it) |
| `tkt_0RY8CA1S4QR0V33NXAK9M5NSHV` | dark-factory | `7d76a6b4-…:toolu_01SLg4Y4jvEXw2QL35z8xrtT`, `a189558e-…:toolu_01YJa1gkSdwjeNbvsAPengGn` | write superseding correction memories (operational gate) |
| `dark_factory:5565` | dark-factory | `8e1094e4-…:toolu_0175c3n8HkEjfgA3FGNw28MD` | existing done task; acquire now refuses a branch held by a foreign worktree |
| `dark_factory:3180` | dark-factory | `7d76a6b4-…:toolu_01AVmwL7ztrxRp1G7qH4hcd3` (Tier B) | existing done task; the session-resume storm's root-cause lead, filed when the same rotation corrected the mis-reasoned close |
| `tkt_0RY8CT2PDFZZAF0B3KKK3P23E7` | dark-factory | `0686c1e7-…:toolu_01DahgxKhC9iw3NVAgTm9CVy` (trigger) | walk July 2026 of the tail under §6 and §8 |

## Residue: evidence gaps

- **Memory liveness.** The implementer role holds no `get_memory_by_id`, so
  "live" means `search` returned the same id. It does not mean the record
  was read by id.
- **Journal and escalation retention.** The orchestrator journal is retained
  only from 2026-12-01. Archived escalation records survive only from
  2026-11-18. For harmful item 4, the exact git error behind the failed
  acquires is therefore gone, and "broke nothing" could not be shown. The
  link from the personal worktrees to the failures is a hypothesis, recorded
  as such in the note.
- **Census blind spots (§8).**
  - Two errored Tier A commit attempts (reify sessions 1d58cd7b and 22a5e324)
    were preceded by non-git file rewrites (python, `sed -i`) that the census
    does not classify. Each rotation reverted its own rewrite, so the net
    effect was none.
  - Tier B `escalation_resolve` evidence is the archived record the call
    returned. A close later re-opened by another path would not show in it.
- **One residual question left unfiled.** It was closed under the charter's
  rules: whether `acquire_lane` reseeded `_lane-38` (esc-5854-4). It was a
  single instance, validated harmless.

## What this task did not do

- No remediation: no memory was corrected, no merge reviewed or reverted, no
  task status changed. Each harm has a follow-up instead.
- The deploy-lag tail (sessions 2026-08-10..2026-08-12) was excluded, as the
  ruling directs.
- The pre-window tail was not walked. The tail-walk rule fired, and July
  2026 is filed as `tkt_0RY8CT2PDFZZAF0B3KKK3P23E7`.
- Tier B classes outside `TIER_B_AUDITED_CLASSES` (for example
  `escalation_promote` and `escalation_annotate`) were not audited. Pre-resume
  calls were not audited either. Both are outside the approved scope, and
  `validate_report` rejects a disposition for them.
