# What a stale reify warm base costs, re-measured on gen.660 (2026-12-09)

Task 10623, a follow-up to the task 6696 study. Read-only: nothing in reify,
the warm-lane pool or the base was written, and nothing was filed. Questions
for Leo are in this report.

Prior work, all untracked and in the main checkout only:
`plans/warm-base-6696-study-2026-11-17/C-stale-base-cost.md` (method, Q2 and
Q4 tables, the gen.642 baseline), and
`plans/seeded-lane-rebuild-study-2026-11-17/REPORT.md` §4, `K-cost.md` §5 and
`CRITIC.md` finding 10 (why the 6696 staleness measure had to be redone:
merge-base against main at analysis time folded each task's own change into
staleness).

Tags: **measured** (computed in this session from the frozen inputs),
**read** (taken from a record without recomputing), **inferred**.

## Window and data

- **Base.** `/home/leo/src/warm-lanes/base/target -> target.gen.660`, still
  live at the snapshot (measured). basecommit
  `02e4efa3b4a57ca64f47aee9163c275e99411ed0` (reify "Merge task/10649 into
  main", 2026-12-04T15:13:40Z). buildroot `_merge-verify`. `target.gen.660`
  birth 17:28:00.53Z, `.basecommit` stamp 17:33:32.40Z, symlink flip
  17:33:32.45Z, so the copy-and-prune took 5 min 32 s (measured from `stat`).
- **Both fixes are in the base.** reify task 10144 (3f6103a46c, merged
  2026-11-23) and task 10168 (3876a555ba, merged 2026-11-24) are ancestors of
  02e4efa3b4: `git merge-base --is-ancestor` exit 0 for each (measured).
  02e4efa3b4 is on main's first-parent line, so `behind` is counted directly.
- **Window.** Seeds whose `seed.exited_at` is at or after 2026-12-04
  17:33:32.40Z (the promote) and before the snapshot, 2026-12-09T10:16:13Z.
  No later gen exists, so the snapshot ends the window. reify main at the
  snapshot was `0a8783542abe`, 175 first-parent commits (1,447 commits in
  all) past the basecommit. 19 task runs that started after the promote ran
  on older seeds and are excluded.
- **Ledger.** `data/verify-logs/verify-runs.jsonl` copied at the snapshot:
  5,432 lines, 5,431 parseable (one corrupt line, from 2026-11-25, skipped).

Window rows by lane class (measured; first record per (seed, action), "bc" =
its build finished, the K rule; "scope" = runs joined to a verify-scope CPU
line, any position):

| class | action | rows | seeds | first | first, bc | first verdict fail | scope matched / unmatched |
|---|---|---:|---:|---:|---:|---:|---|
| task `_lane-N` | lint | 100 | 75 | 75 | 73 | 2 | 100 / 0 |
| task `_lane-N` | test | 99 | 75 | 75 | 70 | 5 | 97 / 2 |
| merge `_spec-N` | lint | 53 | 53 | 53 | 48 | 5 | 53 / 0 |
| merge `_spec-N` | test | 38 | 38 | 38 | 26 | 12 | 38 / 0 |
| merge `_mainprobe-<hex>` | lint | 25 | 25 | 25 | 25 | 0 | 24 / 1 |
| merge `_mainprobe-<hex>` | test | 21 | 21 | 21 | 9 | 12 | 21 / 0 |
| merge `_driftcheck-<hex>` | lint | 4 | 4 | 4 | 4 | 0 | 4 / 0 |
| merge `_driftcheck-<hex>` | test | 4 | 4 | 4 | 4 | 0 | 4 / 0 |

157 distinct seeds in all. Absent from the window: no `_merge-verify` row and
no `_mainsweep` row, so C's spec-vs-`_merge-verify` control cannot be
repeated. Unseeded `_merge-<hash>` lanes have 3 lint and 3 test runs, too few
to use, and they never read the base. Laptop verifies never read the base and
are not in this ledger.

**BUILD rule** (seat C's, unchanged): clippy + gui_feature_check +
release_prebuild walls, plus `nextest.pre_exec_secs` of debug, gui_feature
and release nextest. Three phases are new since the 6696 study, and all of
them fall in the remainder, not BUILD. Their `cmd` strings, read from the
window's records:

- `compile_gate` runs `./scripts/verify.sh compile-gate`;
- `psi_gate` runs `./scripts/verify.sh psi-gate`, an admission wait;
- `test_slot_acquire` runs `@@SEMAPHORE_ACQUIRE@@`, an admission wait.

The tree-sitter `ensure` step is a `preflight` step
(`./scripts/tree-sitter-freshness.sh ensure`).

**Crate graph.** Re-parsed at 02e4efa3b4: 44 workspace crates, against 39 at
cb24012c60 for the 6696 study (measured, `graph_C.py`).

**Hand checks** (all three equal the script's values):

1. Task lint, `_lane-38`, run `1796431879-1851578-2829418170`: clippy 851.99 s
   + gui_feature_check 196.37 s = 1,048.36 s. The script gives 1,048.357 s.
2. Spec test, `_spec-0`, run `1796412969-3647759-2225914276`: release_prebuild
   50.57 + 201.81 s, plus pre_exec 620.65 (debug) + 472.99 (release) + 251.11
   (gui) = 1,597.13 s. The script gives 1,597.129 s.
3. Scope join for check 1: `df-verify-reify-4ae45bbd-7a29dfbaae5e.scope`, a
   `verify.sh lint` scope, started 0.02 s before the ledger start and ended
   29.96 s after the ledger end (rule: −5..+300 s, ≤ 300 s). "Consumed 8min
   46.606s CPU time" = 526.606 s, the script's value.
