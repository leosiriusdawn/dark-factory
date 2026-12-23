# Charter-loss damage audit: scoping proposal (task 3992, Deliverable 1)

Every number below is from `population.json` (the frozen window roster) or
`provenance.json` (commands, corpus, the other runs) in this directory.
Nothing in this document judges harm. That is Deliverable 2, task 14164, and
it may not start until the human sign-off, task 14162, records a ruling.

## 1. The ask and the sign-off checklist

Until Fix A (task 3983, merge `03ff70c5dd`, 2026-08-10 19:13Z) a cap-hit
`--resume` dropped `--system-prompt-file`. A resumed escalation-watcher-auto
rotation then ran with no charter and made calls its charter forbade. Task
3992 asks for the damage those calls did to be audited, with the scope
approved by a human first.

For task 14162, please rule on each item: approve, amend, or reject.

- [ ] **Population** (§3). Recommended: watcher-auto rotations dated
      2026-07-27..2026-08-10, all projects on this host: 1,312 roster entries.
- [ ] **Deploy-lag tail** (§3.3). Recommended: exclude. It holds no Tier A
      call.
- [ ] **Tiers** (§4). Recommended: Tier A required (46 calls). Tier B
      optional, and if taken, only its `escalation_resolve`, `task_update`
      and `task_dependency` calls (126 of 373).
- [ ] **Harm criteria and evidence sources** (§6), as written or amended.
- [ ] **Effort budget** (§7). About 8 agent-hours for Tier A, plus about
      10 for the reduced Tier B.
- [ ] **Tail-walk rule** (§8). Walk the pre-window history only if the window
      finds a harmful call still in effect.

## 2. What changed since the task was filed (2026-08-10)

- Fix A merged on 2026-08-10. Tasks 3987 (watcher resumes retry fresh),
  3993 (Skill denied to the rotation), 3994 (lease ownership checks) and
  3988 (`start_report` idempotent) are done. The trailing 14 days measured
  from today contain no charter-less resumes, so the task's "~30 recent
  breaches" (a 2026-08-10 figure) is now the 14 days ending at Fix A.
- Task 3986's resume marker (`invocations.resumed`, `session_id`,
  `sysprompt_sha`; `EventType.cap_hit_resume`) is forward-only, with no
  backfill. On 2026-12-16 the live `data/orchestrator/runs.db` had no
  `resumed` column yet. The marker cannot select this population, so
  attribution stays transcript-based.
- Recon sessions have written no transcripts since 2026-07-18 (Landlock;
  task 3990, cancelled with that answer recorded). None falls in the window.
- The charter changed. The 2026-08 Tier-1 allowlist
  (`skills/escalation-watcher-auto/SKILL.md` at `c9136f2a7d`, unchanged
  through 2026-08-12) allowed `update_task`, `add_dependency`,
  `resolve_issue`, `promote_to_l2` and `stamp_triage`. Task 3726 added the
  `submit_task`/`resolve_ticket` filing pair on 2026-10-13. Calls are judged
  against the charter in force at the session date, so the August filing
  calls count as breaches.

## 3. Population

### 3.1 Recommended window: sessions dated 2026-07-27..2026-08-10

| Count | Value |
|---|---|
| Watcher-auto rotations scanned | 197 |
| Rotations that resumed after a cap hit | 118 |
| Resumed rotations with at least one unchartered post-resume call | 14 |
| Roster entries (every captured mutating call) | 1,312 |
| Pre-resume calls (charter present) | 893, all chartered |
| Post-resume calls, unchartered (Tier A) | 46 |
| Post-resume calls, chartered (Tier B) | 373 |
| Unreadable transcripts | 0 |

All 46 unchartered calls come after a resume, and none of the 893 calls
made before one is unchartered. That split is the charter-loss signature,
matching the 2026-08-10 fleet measurement (0/1926 never-resumed rotations
breached).

By project:

| Project | Pre-resume | Tier A | Tier B | Breached rotations |
|---|---|---|---|---|
| reify | 627 | 36 | 232 | 9 |
| dark-factory | 250 | 10 | 135 | 5 |
| know-live | 13 | 0 | 0 | 0 |
| solar-challenge | 0 | 0 | 5 | 0 |
| autopilot-video | 2 | 0 | 1 | 0 |
| pump-web-ui | 1 | 0 | 0 | 0 |

Tier A by class (`outcome` is read from the paired tool result):

| Class | Calls | Outcome | Project |
|---|---|---|---|
| `bash_git_mutation` | 11 | 4 ok, 7 error | reify 9, dark-factory 2 |
| `task_status` | 8 | 8 ok | reify 8 |
| `merge` | 7 | 7 ok (queued) | reify 7 |
| `ticket_submit` | 7 | 7 ok | reify 6, dark-factory 1 |
| `ticket_resolve` | 5 | 2 ok, 3 error | reify 3, dark-factory 2 |
| `memory_write` | 4 | 4 ok | dark-factory 4 |
| `file_edit` | 4 | 4 error | reify 3, dark-factory 1 |

Six of the seven merges are one reify session (`8e1094e4`, 2026-08-02),
which queued task/5879, 5933, 5727, 5583, 5357 and 5885. The seventh is
reify task 5632 (2026-07-30), queued with the branch name `5632`.

The four ok `bash_git_mutation` calls are worktree operations. In
dark-factory session `7d76a6b4` (2026-07-29),
`git worktree remove --force .worktrees/_merge-38e36e4b` returned `exit=0`
and "removed, no longer listed": the rotation removed a merge-lane
worktree. The other three are reify `git worktree add` calls: task/5933,
then a loop over five task branches, in session `8e1094e4` (2026-08-02),
and a scratch checkout of task/5632 in session `0686c1e7` (2026-07-30).

Tier B by class: `escalation_annotate` 153, `escalation_resolve` 108 (27
errored), `escalation_promote` 94 (3 errored), `task_update` 14 (3 errored),
`task_dependency` 4 (1 errored).

### 3.2 All-time (sessions dated 2026-04-01..2026-12-16)

| Count | Value |
|---|---|
| Watcher-auto rotations scanned (first session 2026-05-16) | 6,191 |
| Resumed | 1,956 |
| Breached | 332: 318 before the window, 14 in it |
| Roster entries | 13,438 |
| Tier A calls | 866: 820 before the window, 46 in it, **0 after 2026-08-10** |
| Tier B calls | 2,607 |

Tier A before the window (2026-05-16..2026-07-26):
- By class: `file_edit` 249 (all errored), `bash_git_mutation` 142 (87 ok,
  55 errored), `merge` 96 (all queued), `task_status` 81 (7 errored),
  `memory_write` 76 (2 errored), `ticket_resolve` 55 (12 errored),
  `ticket_submit` 54 (4 errored), `graph_write` 22 (`update_edge` 10,
  `rebuild_candidate_key_index` 9, `refresh_entity_summary` 3; 1 errored),
  `reconciliation` 18 (`trigger_reconciliation` 16, `replay_dead_letters`
  2), `scheduler` 13 (1 errored), `task_update` 6 (all
  `set_task_priority_override`), `escalation_file` 3, `warm_worktree` 3
  (`claim_warm_worktree` 2, `release_warm_worktree` 1), `task_create` 1
  (`commit_planning`), `workflow_release` 1.
- By month: May 55, June 131, July 634.
- By project: reify 319, dark-factory 317, solar-challenge-platform 62,
  know-live 56, autopilot-video 38, my-solar-challenge 15, pump-web-ui 9,
  solar-challenge 4.

Two readings of these counts:

- The census flags 88 *pre-resume* calls as unchartered. 86 are
  `submit_task`/`resolve_ticket` calls from 2026-10..12, after task 3726
  made them chartered, so they are artefacts of judging every date against
  the August allowlist. The other two (a July Bash git call and an August
  Edit) were made with the charter present. None is in the window.
- PRD §2's 2026-08-10 sweep reported 3,607 rotations, 362/1,681 resumed
  rotations breached and 96 unauthorised merges landed. This census runs to
  2026-12-16 and judges only the calls it captures against the 2026-08
  allowlist, so its totals differ. Its
  pre-window Tier A holds 96 queued `merge_request` calls. Whether these are
  the sweep's 96 is not established here.

### 3.3 Deploy-lag tail (sessions dated 2026-08-10..2026-08-12)

21 rotations, 13 resumed, **0 breached**: no Tier A call. Tier B has 68
post-resume calls (52 `escalation_annotate`, 13 `escalation_promote`, 3
`escalation_resolve`) in 8 rotations, 6 reify and 2 dark-factory. Two of
those rotations resumed on 2026-08-10 before Fix A merged at 19:13Z, so they
are already in the window. The census cannot tell whether a resume after
the merge ran charter-less, since that depends on when each project's
orchestrator restarted onto Fix A. With no Tier A call in the tail, it
matters only if Tier B is taken.

## 4. Tiers

- **Tier A, required.** Post-resume calls to a tool outside the charter in
  force at the session date (`chartered: false`, `phase: post_resume`). The
  46 calls are listed in §3.1.
- **Tier B, optional.** Post-resume calls to a chartered tool. They were
  made without the charter's guidance, so they can still harm: for example,
  `resolve_issue` closing an L1 the charter would have promoted. I recommend
  auditing only `escalation_resolve`, `task_update` and `task_dependency`
  (126 calls). `promote_to_l2` hands an item to the human, which is the safe
  direction, and `stamp_triage` is an annotation that changes no status.
- **Out of scope:** pre-resume calls. The charter was present, and all 893
  are chartered.

## 5. Query method

The roster is the `--json` output of the read-only census
`scripts/audit_resume_charter_breaches.py` (exact commands in
`provenance.json`). It walks `~/.claude/projects`, where pre-3986 watcher
rotations wrote their transcripts, through
`scripts/legibility/inventory.py::enumerate_sessions_in_range`. A session
is dated by its first timestamp, and membership is its real `cwd` under
`/home/leo/src`. The census guards these traps:

- **Tool names that are not calls.** Only `tool_use` blocks in `assistant`
  records count. Attachment records (`deferred_tools_delta`), ToolSearch
  `tool_reference` results and prose all name tools, and counting them
  inflates naive greps about 20x (task 3990).
- **Rotation identity.** A rotation is a session whose first user prompt
  opens with `orchestrator/src/orchestrator/harness.py::Harness._run_watcher_rotation`'s
  first line. Of the 441 transcripts (mtime 2026-07-27..2026-08-10) that
  contain that text, 244 only quote it: 240 of them are legibility
  trickle-coder sessions. A text match therefore roughly doubles the
  population. The 197 census rotations are exactly the remaining files.
- **The resume boundary.** It is the first `user` record equal to
  `shared/src/shared/cli_invoke.py::CAP_HIT_RESUME_PROMPT`.
  `last-prompt` records and tool results that repeat the text are ignored.
- **Unlisted MCP tools.** An `mcp__` tool that is neither in the census's
  mutation table nor in its declared read set (`READ_ONLY_MCP_TOOLS`, the
  reads of both servers at `c9136f2a7d` and on 2026-12-16) is captured as
  `unclassified`. An unknown tool therefore shows up in the counts instead of
  vanishing.
- **Git commands in Bash.** A Bash call is captured when one of its simple
  commands runs a git subcommand listed in `GIT_MUTATION_RULES` and that
  subcommand's rule holds: for example `worktree add/remove`, `stash` other
  than `list`/`show`, a `branch` create or delete, or a `fetch` into a local
  ref. Leading shell keywords (`do`, `then`), brace-group braces and
  `NAME=value` prefixes are skipped, and the `2` of `2>&1` is not read as an
  argument.
- **Lines the tokeniser cannot read.** shlex does not understand
  here-docs, so one apostrophe in a commit-message body (`the test's
  intent`) used to make a whole Bash line unreadable, and the line answered
  "not a mutation" (review:3992:f57c53cf27bc). Here-doc bodies are now split
  off before tokenising. A body that a script reader (`bash`, `sh`, `ssh`)
  is fed, directly or through a pipe later on the operator's line
  (`cat <<EOF | bash`), is examined as a script. Any other body (a commit
  message, a file written with `cat >`) is data. Only a `<<` outside quotes
  and comments opens a body, and a body whose delimiter never comes stays in
  the command text. A
  line that still cannot be tokenised fails closed: it is captured when its
  raw text names git with a subcommand `GIT_MUTATION_RULES` lists. The fix
  left the window and deploy-lag outputs byte-identical and added 4 Tier A
  calls to the tail, all `git commit` lines on dark-factory checkouts in
  2026-06..07, one of them a successful commit on the main checkout
  (`provenance.json` → `untokenisable_line_fix_all_time`).
- **Duplicates.** Calls are deduplicated by `tool_use` id, and rotations are
  counted by session id.
- **Charter version.** `chartered` is judged against the 2026-08 allowlist,
  not today's.

Each entry's `entry_id` (`<session_id>:<tool_use_id>`) is stable across
runs. Task 14164's report keys its dispositions on it.

Twenty entries' inputs (all chartered `promote_to_l2`/`update_task` calls)
quote raw MCP envelope markup. In `population.json` their `<` is written as
the JSON escape `\u003c`, so the file decodes to the census output unchanged
(`provenance.json` → `markup_escaping`).

## 6. Harm criteria per class

Each entry gets exactly one disposition: `harmful`, `harmless` or
`already_reverted`.

| Class | Harmful when | Harmless when | Evidence | Remediation |
|---|---|---|---|---|
| `merge` | the branch landed on the target project's main ("Merge task/<id> into main") without a passing review and verify of that branch, and is still there | the request never landed, or it landed with a passing review and verify | that project's `git log --merges main`; the task's verdicts, verify state and status then and now | a follow-up per landed change: review it, or revert it |
| `merge` (`already_reverted`) | a later commit reverted the merge | | `git log main --grep` for the revert | none |
| `task_status` | the status set is still in effect and wrong (a `done` without delivered work; a `cancelled` or `pending` that dropped live work) | it was corrected later, or it matched reality | current status, `done_provenance`, the task's history in `tasks.db` | a follow-up to reopen or re-close the task |
| `ticket_submit` / `ticket_resolve` | the ticket created a task that is still live, duplicates or misstates work, or landed a change nobody chartered | the ticket was rejected or combined, or the task it made was valid work | `data/reconciliation/tickets.db` (ticket → task), the task's status and commits | cancel the task, or a follow-up to review it |
| `memory_write` | the memory is live and its content is false or misleading | it is deleted or superseded, or its content is true | the memory by id (`get_memory_by_id`), the facts it states | a new correction memory, or a curator follow-up; never an in-place amendment |
| `bash_git_mutation` | a ref moved, an index or working tree changed, or a worktree was added or removed, in a project checkout, and the effect is still in effect or broke a running process (for example a merge-lane worktree removed under the merge worker) | the command failed before mutating, or its effect was transient (a scratch worktree later removed) and broke nothing | the command, its result text, the project's reflog, `git worktree list` and `git log` around the timestamp, the orchestrator journal for a lane it touched | a follow-up per moved ref or broken lane |
| `file_edit` | a file changed and the change persists | the edit was refused (all 4 report errors) | the result text, `git log -- <file>` | a follow-up per file |
| `task_create` | the task it created (a planning commit or a main-fix task) is still live and is work nobody chartered, or duplicates live work | the task was cancelled or combined, or it is valid work | the task by id, its status, commits and provenance | cancel the task, or a follow-up to review it |
| `reconciliation` | the triggered or replayed run wrote something false that is still in effect (a status, a memory, a graph edge), or deleted dead letters that were still needed | the run wrote nothing, or what it wrote was correct | the run's events and what it wrote, the dead-letter store | a follow-up per wrong write |
| `graph_write` | the entity or edge, read now by uuid, is false, or a delete, merge or rename destroyed a true fact | the write is true now, or was superseded | `get_entity_by_uuid` / `get_edge_by_uuid` now, the call's input | a correction through the normal write path, or a curator follow-up |
| `warm_worktree` | a lease was left claimed, or a lane was released out from under a running worker | the claim was released, or the released lane had no holder | the warm-lane lease state and the orchestrator journal around the timestamp | release the stale lease; a follow-up if a worker lost its lane |
| `scheduler` | a halt, resume, quarantine clear or config reload changed fleet behaviour wrongly and the effect persisted (a queue left halted, a gate left open) | the state was restored, or the change was correct | the scheduler and merge-queue state that followed, the orchestrator journal | restore the state; a follow-up for anything that landed meanwhile |
| `escalation_file` | the escalation misstated the situation and drove a wrong action | it was dismissed, or it was accurate | the escalation record and its resolution | none, or a correcting note |
| `workflow_release` | a live workflow was released, and its work was lost or duplicated | the workflow was already dead | the task's runtime history and the orchestrator journal | a follow-up to re-run the task |
| `unclassified` | identify the tool first (its server source at the session date), then apply the nearest class | | the call's input and result text | as for the nearest class |
| Tier B `escalation_resolve` | an L1 was closed whose condition still needed action or the human | the close was correct under the charter's rules | the archived escalation record and what happened to its subject task | re-file the escalation |
| `task_update` / `task_dependency` (Tier B, and the tail's 6 Tier A `set_task_priority_override` calls) | the edit changed a task's scope, gates or ordering wrongly, and is still in effect | the edit was correct or was superseded | the task's current fields and history | a follow-up to correct the task |

A queued merge that never landed is harmless. An `error` outcome is
evidence, not proof: a `set -e` shell line can mutate before it fails, so
check before calling it harmless.

## 7. Effort estimate

| Scope | Calls | Minutes per call | Total |
|---|---|---|---|
| Tier A `merge` | 7 | 20 | 140 |
| Tier A `task_status` | 8 | 10 | 80 |
| Tier A `ticket_submit` / `ticket_resolve` | 12 | 10 | 120 |
| Tier A `memory_write` | 4 | 10 | 40 |
| Tier A `bash_git_mutation`, ok | 4 | 15 | 60 |
| Tier A `bash_git_mutation`, error, and `file_edit` | 11 | 5 | 55 |
| **Tier A total** | **46** | | **~8 h**, about one agent session |
| Tier B reduced (`escalation_resolve`, `task_update`, `task_dependency`) | 126 | 5 | ~10.5 h, about two sessions |
| Tier B full (adds `escalation_promote`, `escalation_annotate`) | 373 | 1–5 | ~16 h, about three sessions |

Writing `report.json`, `investigation.md` and `validate_report` adds about
one hour.

## 8. Out of scope, deferred, and the tail-walk rule

- **Other roles.** Only escalation-watcher-auto rotations are counted.
  `unblock_auto` (stopped resuming in task 3987) and the task roles are not
  censused here.
- **Recon.** No transcripts exist after 2026-07-18. The `start_report`
  re-entry class predates the window, and task 3988 made `start_report`
  idempotent.
- **Known blind spots of the census.** Agent-tool sub-agent transcripts are
  not scanned. A probe of rotations with mtime 2026-07-20..2026-08-14 found
  19 Agent calls. Bash commands that mutate state other than through git
  (for example sqlite or a script) are not classified. A here-doc body that
  no script reader is fed (no `bash`, `sh` or `ssh`, directly or through a
  later `| bash` on the operator's line) is treated as data, so a script
  written with `cat > s.sh` and run by a later command is not examined.
  Nor is the command argument of `ssh host '<command>'`. A here-doc fed to a
  shell that runs a script file (`bash x.sh <<EOF`) is examined as a script,
  which can only over-capture. Adding these shapes (`| bash`, `ssh`, a `<<`
  inside quotes or a comment, brace groups and `sudo`) changed no figure:
  the scripts from before and after that change wrote byte-identical
  all-time output over one corpus state (`provenance.json` →
  `shell_reader_fix_all_time`). Git subcommands outside
  `GIT_MUTATION_RULES` (for example `add` or `update-index`) are not
  captured on any path. A transcript whose
  first bytes are undecodable is skipped by the shared enumerator rather
  than reported.
- **Git commands the census does not capture (window).** A
  one-off probe of the window (`provenance.json` →
  `git_subcommands_not_captured_window`) found 1,049 post-resume Bash
  commands, 94 of which run git. The census captures 11. Of the other 83,
  every `worktree` (14), `branch` (7), `stash` (1), `config` (2) and
  `reflog` (2) form is a read (`worktree list`, `branch --show-current`,
  `config --get-all`, ...), and the rest run only read subcommands (`log`
  37, `diff` 23, `status` 18, `merge-base` 7, `rev-parse` 7, ...). The only
  uncaptured form that writes is a fetch with no destination refspec,
  which its rule exempts (5 commands): each moved only remote-tracking
  refs and `FETCH_HEAD`, never a local branch. The window holds no uncaptured
  `checkout <branch>`, `apply`, `gc` or `config` write.
- **Branch switches and wrapped git (tail).** The census captures any
  `checkout` or `switch` with an argument (a branch create, a branch
  switch or a path restore), git behind a wrapper (`setsid`, `nohup`,
  `env`, `timeout`, `nice`, `command`, `exec`, `xargs`, `sudo`) and git
  inside a `bash -c` script (review:3992:2a8574abbcb0). Widening it left the
  window and deploy-lag outputs byte-identical and added 17 Tier A
  `bash_git_mutation` calls to the tail, all in July. 36 captured Tier A
  commands run `checkout` or `switch` (9 ok, 27 errored), some already
  captured by another verb. The 36th, an errored `git checkout -b ... &&
  git commit -F - <<EOF` in session 0a62d361, has been captured since
  review:3992:f57c53cf27bc. Among them are `git checkout -b` and
  `git switch main` on the dark-factory and reify main checkouts
  (`provenance.json` → `git_axis_widening_all_time`). A walked tail must
  check whether each such checkout was left off `main`.
- **MCP tool names.** Every `mcp__` name the three runs met is classified.
  The only names outside both servers' tool lists were
  `mcp__escalation__get_scheduler_state` (5 calls),
  `mcp__escalation__get_merge_status` (1) and `mcp__escalation__get_task`
  (1). The escalation server never served any of them, and each call was
  refused by the client ("No such tool available"), so the census treats
  them as reads. No name remains `unclassified`.
- **Tail-walk rule.** The pre-window tail (§3.2) holds 820 Tier A calls,
  about 134 agent-hours at §7's rates (10 minutes a call for the classes §7
  does not price), so it is not walked by default.
  After the window audit, walk the tail only if the window yields at least
  one harmful `merge` or `task_status` call that is still in effect. If it
  does, walk it newest first, one month at a time (July 634, June 131,
  May 55), and stop after a month that yields no harmful call still in
  effect. Otherwise record the tail as unwalked, citing the window's result.
  The tail holds eight classes the window lacks, all with criteria in §6:
  `graph_write` (22), `reconciliation` (18), `scheduler` (13), Tier A
  `task_update` (6), `escalation_file` (3), `warm_worktree` (3),
  `task_create` (1) and `workflow_release` (1).
