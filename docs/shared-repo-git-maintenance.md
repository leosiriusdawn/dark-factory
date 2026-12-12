# Shared-Repo Git Maintenance

Operator note on why git's background auto-gc and auto-maintenance are
**disabled** on orchestrator-managed shared repos (e.g. the Dark Factory
main repo at `project_root`), why gc ownership is now the operator's /
orchestrator's out-of-band responsibility, and why rerere is off inside
sandboxed agent sessions. Applies under the OS-sandbox
worktree-containment model — see
`plans/os-sandbox-worktree-containment-prd.md` task **α5** (the **D2**
narrow-shared-`.git`-write-set corollary).

## What is disabled

On every orchestrator-managed shared repo the orchestrator sets, repo-locally
(in `.git/config`):

| Key                | Value   | Effect                                           |
|--------------------|---------|--------------------------------------------------|
| `gc.auto`          | `0`     | Disables automatic `git gc --auto` runs          |
| `maintenance.auto` | `false` | Disables the automatic `git maintenance` trigger |

Both are set **idempotently** (`git config` overwrites in place), at two
sites, so the setting is present before the first dispatch and reasserted on
any config drift or re-clone:

1. **Orchestrator startup** — `Harness.run()` calls
   `GitOps.disable_shared_repo_auto_maintenance()` as an early best-effort
   step (right after the singleton lock), so the config is in place before any
   task is dispatched.
2. **Worktree-create path** — `GitOps.create_worktree()` reasserts it (right
   after the idempotent `core.hooksPath` block), covering every dispatch.

The write is **best-effort/loud**: a non-zero `git config` return code is
logged at `WARNING` but never raised, and the startup call is additionally
wrapped so a git fault can never block orchestrator startup or a dispatch. A
failure merely leaves auto-gc enabled — itself only a benign-but-noisy
failure — rather than crashing the orchestrator (loud-over-silent-degradation).

## Why

Under the OS-sandbox model the shared `.git` write-set is deliberately
**narrow**: task lanes may write `objects/`, `worktrees/<name>/`,
`refs/heads/task/`, and `logs/refs/heads/task/`, but the `.git` root,
`packed-refs`, `refs/heads/main`, and all non-task refs stay **read-only**
(PRD D2). Background auto-gc/maintenance wants to rewrite `packed-refs` and
other read-only paths, so — were it left enabled — it would fire during an
ordinary `git commit` and **fail benignly but noisily** (EROFS / gc warnings
cluttering task output), even though the commit itself succeeds.

Disabling it removes that noise (enforcement-matrix row 12: `git commit` with
auto-maintenance disabled → succeeds with zero gc/EROFS noise). The trade-off
is that repository maintenance no longer happens on its own.

## gc ownership is now out-of-band

Because auto-gc no longer runs, packing an orchestrator-managed shared repo is
the **operator's** responsibility, scheduled out-of-band. This is a deliberate
ownership move, not an oversight. The job that carries it is a systemd user
timer (task 8076):

| Piece | Path |
|---|---|
| Units | `scripts/shared-repo-git-maintenance.service`, `scripts/shared-repo-git-maintenance.timer` (daily at 02:00) |
| Wrapper | `scripts/shared-repo-git-maintenance.sh` |
| Job | `scripts/shared_repo_git_maintenance.py` |
| Installer | `scripts/install-shared-repo-git-maintenance-timer.sh` |

**Installing.** Run `scripts/install-shared-repo-git-maintenance-timer.sh` on
the host. An agent cannot: `~/.config/systemd/user/` is outside the sandbox
write-set, so the deploy is task 8087. The units carry the same names as the
2026-11-01 hand install, so the installer replaces it in place; after that
`~/bin/shared-repo-git-maintenance.sh` is no longer referenced.

**What it runs.** Per repo:

```bash
nice -n 19 ionice -c3 git repack -d -q -n \
  && nice -n 19 ionice -c3 git commit-graph write --reachable
```

Every git call the job makes runs under the same `nice -n 19 ionice -c3`,
including the `rev-parse` and the `count-objects -v` walks around the repack.

Repos are maintained one at a time, under a per-user flock. Its path comes from
the uid alone, never from the environment, so the timer, a cron job and a
`sudo -u leo` shell all use the same file: `/run/user/<uid>/shared-repo-git-maintenance.lock`,
or `/tmp/<uid>-shared-repo-git-maintenance.lock` on a host with no runtime dir
for the user. A run that finds the lock held does nothing and exits 0.

Each root first gets one of these outcomes:

- `unresolved`: git could not resolve the root at all. It is missing, sits in
  no repository, is refused as dubious ownership, or git itself is absent.
  git's stderr, relayed above the record, says which.
- `not-a-repo`: the root resolves, but inside an enclosing repository. It is
  skipped, so git discovery can never walk up into that repo and repack it.
- `busy`: a live gc or `git maintenance` run holds the repo, and it is left
  alone. Liveness follows git gc's own rule (`builtin/gc.c::lock_repo_for_gc`).
  A `gc.pid` or `objects/maintenance.lock` older than 12 h is stale. So is a
  `gc.pid` that does not parse, or one naming a pid that is dead on this host.
  A stale marker is logged and the repo is maintained anyway, so a crashed
  by-hand gc cannot switch maintenance off for good.

**The roster.** Every root an installed `orchestrator-*.service` runs, read by
`scripts/orchestrator_projects.py::targets_from_args`. Those are exactly the
repos whose auto-gc an orchestrator disabled. It is not
`DASHBOARD_KNOWN_PROJECT_ROOTS`, which also names projects with no
orchestrator. `--project-root` (repeatable) replaces the roster for a by-hand
run.

**Reading the journal.** `journalctl --user -u shared-repo-git-maintenance`
shows one JSON record per repo (`root`, `outcome`, `loose_before`,
`loose_after`, `repack_rc`, `commit_graph_rc`, `seconds`), then
`shared-repo-git-maintenance: done (maintenance=<rc>)`. The wrapper always
exits 0; `<rc>` is the job's own code:

- 0: every repo was `maintained` or `busy`, or another run held the lock.
- 1: some repo was not maintained. Its record says `failed`, `unresolved` or
  `not-a-repo`.
- 2: the roster was empty.

### What the timer may and may not run

- Plain `git repack -d` touches no refs (zero `reference-transaction` hook
  calls), deletes only loose objects already in a pack, and takes no lock a
  lane's git takes. `git commit-graph write` takes only
  `objects/info/commit-graph.lock`. Verified 2026-11-01 by strace, a hook
  trace, and a 146-round concurrent-commit stress.
- **Never `git repack -a -d`.** It deletes packed unreachable objects outright,
  and the evals' `git clone --shared` scratch clones (alternates) and the
  git-ref ledger depend on them.
  `scripts/tests/test_shared_repo_git_maintenance.py` pins this with a packed
  unreachable commit that must survive a run.
- A consolidating step, if one is ever wanted, is `git repack -A -d` or
  `git repack --cruft -d`. On reify (~37 GB of packs) that is a full rewrite,
  to be scheduled deliberately and never from this timer.
- Plain repack packs only REACHABLE loose objects, so a high loose count after
  a run is expected. Journal 2026-11-14: dark-factory went from 358346 loose
  objects to 349305. Reclaiming the unreachable rest is the prune/cruft
  decision tracked by task 8088.
- `git gc` stays out of scope. It would fire each repo's
  `hooks/reference-transaction` through `pack-refs`. Both hooks tolerate the
  zero old oid (measured 2026-10-24), but nothing here needs gc.

## Verification

After orchestrator startup, on the shared repo:

```bash
# git ≥ 2.46 subcommand form (the PRD signal):
git config get gc.auto            # → 0

# Portable form (all git versions):
git config --get gc.auto          # → 0
git config --get maintenance.auto # → false
```

`gc.auto` reading `0` on the DF main repo after startup is the user-observable
α5 signal.

## rerere is off inside sandboxed agent sessions

**What.** Every agent invocation that requests the OS sandbox runs with
`rerere.enabled=false` and `rerere.autoupdate=false`, supplied as
`GIT_CONFIG_COUNT` entries appended after any inherited ones. Unsandboxed git
(the merge lane, unsandboxed roles, operator shells) keeps the repo's own
rerere setting.

**Why.** rerere records resolutions in `rr-cache/` under the common `.git`
dir, which the sandbox write set leaves read-only. Half-on rerere wrote a
MERGE_RR record without its rr-cache entry: the concluding commit landed and
then died with SIGSEGV (rc 139), and the leftover `MERGE_RR.lock` made every
later commit in that worktree exit 128.

**Why not grant `rr-cache/`.** It is shared by every task. With
`rerere.autoupdate=true`, one task's recorded resolution would be replayed and
auto-staged into another task's merge with no conflict raised (e.g. on
`orchestrator/tests/merge_lane_ratchet_baseline.json`).

**Verify.** Inside an agent session,
`git config --show-origin --get rerere.enabled` prints `command line:` and
`false`.

## The ratchet-baseline merge driver, and the rerere hazard it leaves

**What.** `.gitattributes` maps `orchestrator/tests/merge_lane_ratchet_baseline.json`
to `merge=ratchet-baseline`, and `python3 scripts/merge_lane_ratchet_merge.py install`
writes `merge.ratchet-baseline.driver` into the shared `.git/config` (every
linked worktree reads it; `scripts/setup-host.sh` step 9 runs it on a new host).
The driver composes the two sides' moves of each count instead of conflicting on
the row (task 7298). Never leave a `merge.ratchet-baseline` section without its
`driver` key: git then DIES on every merge of the baseline (exit 128, "lacks
command line") instead of falling back to a conflict. Remove the whole section
(`git config --remove-section merge.ratchet-baseline`) to uninstall.

**Where it acts.** git reads the attribute from the WORKING TREE of the checkout
it merges in, never from the trees being merged. So the lane's probe
(`git merge-tree` at `project_root`) composes only once `.gitattributes` is on
main and `project_root` has re-synced; a `_merge-*` worktree and a task
worktree's rebase read their own checkout's copy. While the driver runs under the
probe, git leaves transient `.merge_file_*` files in `project_root`; they are
untracked, and `advance_main` parks only on tracked dirty files.

**The rerere hazard stays wherever the driver does not compose.** rerere is ON
in this repo's `.git/config` (`rerere.enabled` and `rerere.autoupdate`), and
unsandboxed git -- the merge lane included -- keeps it. A clean driver merge
leaves no conflict, so rerere has nothing to record or replay. But on a host
where the driver is not installed, or where it refuses a pair and writes git's
own text merge with markers, the baseline conflicts as it always did, and
`rerere.autoupdate` can replay and stage a recorded resolution of an earlier,
unrelated baseline conflict without a conflict being raised. A replayed
baseline is a stale measurement: the gate's
`test_baseline_matches_a_fresh_measurement` goes red on it, so it is loud, but
only at verify. Resolve a baseline conflict by regenerating, never by accepting
what rerere staged.

**Verify.** `git config --get merge.ratchet-baseline.driver` prints
`python3 -B scripts/merge_lane_ratchet_merge.py merge %O %A %B`, and
`git check-attr merge -- orchestrator/tests/merge_lane_ratchet_baseline.json`
prints `ratchet-baseline`.

## Pseudo-refs a sandboxed git cannot delete

**What.** On git 2.43, deleting any ref goes through the files backend, which
takes `<common>/packed-refs.lock` for every deletion, pseudo-refs included.
The sandbox write set keeps the common `.git` root read-only, so that lock
cannot be taken. A replaying `git rebase`, a `git cherry-pick`, or a
cherry-pick or revert finished with `--continue`, prints
`error: Unable to create '<common>/packed-refs.lock': Permission denied`,
exits 0 with its commits landed, and leaves `CHERRY_PICK_HEAD` or
`REVERT_HEAD` in the per-worktree git dir (task 6852, measured under real
Landlock with `compute_write_set`'s grants). A clean `git revert` leaves
nothing.

**Effects inside the session.** `git status` reports a cherry-pick or revert
in progress. The next `git commit` exits 0 but takes its author name, email
and date from the picked commit, and the marker survives that commit, because
the commit's own deletion attempt fails the same way. `git merge` refuses with
rc 128.

**Effects on the harness.** Each of these reads the marker as "a pick
stopped" or "an operation is in progress":

- `orchestrator/src/orchestrator/own_work_replay.py::_range_to_replay`, through
  `orchestrator/src/orchestrator/rebase_recovery.py::operation_still_in_progress`,
  refuses the settle's replay;
- `orchestrator/src/orchestrator/rebase_recovery.py::guarded_abort` logs a
  false "STILL THERE" warning;
- `orchestrator/src/orchestrator/rebase_recovery.py::quarantine_interrupted_operation`
  moves the marker aside as a specimen at lane handover;
- `orchestrator/src/orchestrator/merge_lane/unmeasured_delivery.py::_STOPPED_PICK_HEADS`
  misdiagnoses a stopped pick.

A leftover `AUTO_MERGE` is harmless, because the next commit unlinks it, and
so is the `REBASE_HEAD` that `git rebase --apply` leaves, because nothing
outside a rebase reads it.

**Remedy.** `orchestrator/src/orchestrator/stale_pick_markers.py::clear_stale_pick_markers`
deletes `CHERRY_PICK_HEAD` and `REVERT_HEAD` only when nothing is left to
conclude: no `rebase-merge`, `rebase-apply` or `sequencer` dir in the
per-worktree git dir, and `git diff-index --cached --quiet HEAD --` exits 0.
A genuinely stopped pick always has unmerged entries, a staged resolution or
one of those dirs, except a pick that stopped as empty, where clearing equals
`git cherry-pick --skip`. A conflicted single cherry-pick creates no `sequencer`
dir, so the index condition is what keeps its marker. Deletion is
`git update-ref --no-deref -d <marker> <oid>`, a compare-and-swap in git's
own ref API. The unsandboxed orchestrator runs it before every sandboxed
invocation, and after each one that returns, from
`orchestrator/src/orchestrator/workflow.py::TaskWorkflow._invoke`. It logs
each clear as event `stale_pick_markers_cleared`, and a clear that git
refused as a warning with event `stale_pick_markers_clear_refused`. Inside a session, nothing
outside the agent can reach the marker, so the agent guidance in
`orchestrator/src/orchestrator/agents/sandbox_git_guidance.py::SANDBOX_PICK_MARKER_GUIDANCE`
tells it how to recognise a stale marker and remove it. `roles.py` splices
that unit into the sandboxed roles.

**Why not widen the sandbox.** Landlock create rights are directory-granular,
so granting `packed-refs.lock` would mean granting the whole common `.git`
root. `plans/os-sandbox-worktree-containment-prd.md`'s "agents never delete
refs" did not account for git's implicit pseudo-ref deletion.

**Retiring it.** Matrix row
`orchestrator/tests/test_sandbox_enforcement_matrix.py::TestSandboxEnforcementMatrix::test_row28_sandboxed_rebase_marker_cleared_outside_sandbox`
asserts that the marker is present before it asserts the clear. If that
first assert fails after a host git upgrade, git no longer leaves the marker
and the clear may be retirable.

## See also

- `plans/os-sandbox-worktree-containment-prd.md` — task α5 (Shared-repo git
  maintenance discipline) and decision D2 (narrow shared-`.git` write-set).
- `orchestrator/src/orchestrator/stale_pick_markers.py` — the stale
  `CHERRY_PICK_HEAD`/`REVERT_HEAD` clear and its staleness rule (task 6852).
- `orchestrator/src/orchestrator/agents/sandbox_git_guidance.py` — the
  in-session guidance for the same markers.
- `orchestrator/src/orchestrator/git_ops.py` —
  `GitOps.disable_shared_repo_auto_maintenance()` and its `create_worktree()`
  call site.
- `orchestrator/src/orchestrator/harness.py` — the `Harness.run()` startup
  call.
- `scripts/merge_lane_ratchet_merge.py` — the ratchet-baseline merge driver,
  its rules and its `install` verb (task 7298).
- `scripts/shared_repo_git_maintenance.py` — the nightly repack + commit-graph
  job; `scripts/shared-repo-git-maintenance.sh`, its `.service` and `.timer`,
  and `scripts/install-shared-repo-git-maintenance-timer.sh` (task 8076).
- `scripts/git_env.py::scrubbed_git_env` — the ambient-redirection scrub every
  git call of that job runs under.
- `orchestrator/src/orchestrator/agents/sandbox_git_config.py` — the sandbox
  git-config policy; `orchestrator/tests/test_sandbox_enforcement_matrix.py::TestLandlockSandboxedConflictedMerge`
  — its real-kernel regression test.
