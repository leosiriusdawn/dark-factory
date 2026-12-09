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

## Is the forced rebuild gone?

This section decides how the staleness result below may be read. Per run,
"units" are `fingerprint.units_written_since_seed − unattributed_writes.units`.
The fingerprint scan runs at finalize. `unattributed_writes` covers units
written after the seed and before this run's first cargo step, so for a
lane's second leg it already holds the first leg's writes. The difference is
therefore a per-run count for either leg, with no cumulative correction
(reify `docs/notes/verify-instrumentation-ledger.md`, "The block"). Task
lanes run test then lint. `_spec`, `_mainprobe` and `_driftcheck` lanes run
lint then test.

**(a) Units per leg** (measured; first record per (seed, action), build
finished; p50 [bootstrap 95% CI]). "Wide" = own-diff closure 0 or 20+, so
the verify spans the workspace. "Leaf" = own closure 1–19, a scoped verify.
gen.642 = seeds exited 11-14 to 11-17 13:04:51Z.

| class, action | gen.642 | gen.660 |
|---|---|---|
| task test, wide | n=75, 678 [676, 686] | n=57, 725 [708, 733] |
| task lint, wide | n=81, 664 [662, 703] | n=60, 736 [713, 744] |
| task test, leaf | n=11, 38 [30, 61] | n=13, 25 [19, 85] |
| task lint, leaf | n=11, 85 [72, 94] | n=13, 84 [81, 87] |
| spec lint | n=25, 733 [733, 753] | n=48, 783 [781, 872] |
| spec test | n=20, 1,133 [770, 1,134] | n=26, 1,196 [1,172, 1,219] |
| mainprobe lint, behind ≥ 1 | — | n=24, 783 [776, 872] |
| mainprobe test, behind ≥ 1 | — | n=8, 1,173 [820, 1,214] |
| **mainprobe lint, behind 0** | — | **n=1, 57** |
| **mainprobe test, behind 0** | — | **n=1, 54** |

The ~700-per-leg figure did not fall; it rose by about 50, in line with the
graph growing from 39 to 44 crates. The plan-time probe (task lint 714 vs
663, test 708 vs 677, spec lint 782 vs 733, any build state) agrees. But one
seed, `_mainprobe-122d2386`, built the basecommit itself (behind 0, own
change empty). It wrote 57 units in lint and 54 in test, with build walls of
97 s and 246 s. The next probes, at behind 1 and 2, wrote 763 lint units.
The first commit past the base (1ff45cb74f) changes `reify-core/src/kernel.rs`,
and `reify-core`'s reverse closure is 33 of 44 crates. The stale closure is
33–35 crates in every first record from behind 1 onwards; only the two
behind-0 records have 0 (measured, `stale.py`).

**(b) Lane mtimes.** No lane qualifies at the snapshot. Every task lane was
reseeded between 2026-12-09 09:44Z and 10:31Z, and none had verified since
(measured from the `.seed-stamp.json` files against the ledger). The
plan-time observation stands as read: in `_lane-16`, seeded 12-09 01:13Z
and verified 03:15Z, `grammar.js` and `scanner.c` still read 2020-01-01
after the verify.

**(c) `ensure` and logs** (measured). The `ensure` preflight wall is p50
0.50 s for lint and 0.58 s for test (max 4.3 s) on gen.660, against 0.47 s and
0.55 s on gen.642. `ensure` was always cheap; its cost landed downstream. The
window has 68 local attempt logs, 26 lint and 21 test among them:

- none prints "forcing rebuild", "Re-forcing" or "force was already
  applied";
- 76 local and laptop logs print "FRESH — every built archive matches";
- 19 of 26 lint logs and 2 of 21 test logs still contain
  `Compiling tree-sitter-reify`.

`tree-sitter-reify` depends only on `workspace-feature-union` and
`reify-exec-lookup`, and it is outside the closure of a reify-core change.
Its source and those two crates are unchanged from 02e4efa3b4 to main except
one test file. So these lines come from a rebuild that is not source
staleness. Hypothesis: they are the ~55 units the behind-0 seed wrote.

**(d) Base.** `target.gen.660` holds 10 debug and 4 release
`tree-sitter-reify-*` dirs. 11 of them are build-script *compile* dirs. The
other 3 (2 debug, 1 release) are run dirs, and each one's
`out/tree_sitter_inputs.stamp` holds the basecommit's grammar.js
(`cfb2a9d6…`) and scanner.c (`fad058ab…`) hashes. So no run dir is stale;
listing and `sha256sum` only. The script's `check` mode removes its
run-window epoch file, so it was not run.

**Verdict.**

- Trigger A (`ensure` re-forcing after a seed) is gone.
- Trigger B (the infra test touching the lane's `grammar.js`) is gone. Task
  10144 moved those cases onto fixture crates (read from its diff), and the
  behind-0 merge-role test leg wrote 54 units.
- What remains of the ~700 per leg is **not a floor from another source. It
  is the staleness itself.** Nearly every landing touches `reify-core` or a
  crate near it, so one commit of staleness already dirties 33 of 44 crates.
  Staleness cost is therefore a **step at behind ≥ 1, not a slope per
  commit**. A flat slope below shows that the step saturates. It does not
  show that staleness costs nothing.
- A residual of about 55 units per leg, cause unknown, is present even at
  behind 0. It includes the `tree-sitter-reify` build script in lint. It was
  not investigated, per the brief.
- Caveat: the behind-0 contrast rests on one seed.

## Build cost against staleness, by lane class

Rules (measured; `step3.py`, `fit3.py`):

- Rows are the first build-finished record per (seed, action), with failed
  verdicts kept.
- `behind` is the first-parent count from basecommit to the staleness tip.
  The tip is merge-base(head, main as of the run's start) for task lanes,
  head^1 for `_spec`, and head for `_mainprobe` and `_driftcheck`.
- `stale_only` is the stale closure minus the own closure. Own is
  tip..head, so it is empty for probes.
- Slopes are OLS on behind ≥ 1, ± SE, with a bootstrap 95% CI. "Ctrl" adds
  own closure as a regressor.
- "Step" is the behind-0 probe against behind ≥ 1. Behind bins are 0 /
  1–19 / 20–49 / 50–99 / 100+, as n/p50.

Task lanes start at behind 4 (no task forked closer to the base). Task own
closure p50 is 27 and stale_only p50 is 8. Spec has the same own closure
p50; probes have none. `stale_root` (Cargo.lock or root Cargo.toml changed
since the basecommit; the first such landing was e4bcb0c8a5 on 12-05
12:10Z) holds for 57 of 73 task lint, 54 of 70 task test, 39 of 48 spec
lint, 20 of 26 spec test and 16 of 25 probe lint records. It is collinear
with behind ≥ 20 and cannot be separated from it.

**Build-phase wall (s)**

| class | n | 0 | 1–19 | 20–49 | 50–99 | 100+ | slope s/commit | ctrl own | 100+ − 1–19 [CI] |
|---|---:|---|---|---|---|---|---|---|---|
| task test | 70 | – | 14/958 | 10/913 | 22/1393 | 24/813 | −3.00 ± 1.77 [−5.70, −0.35] | −1.64 ± 1.63 | −145 [−570, +138] |
| task lint | 73 | – | 14/403 | 11/363 | 24/768 | 24/308 | −0.61 ± 0.94 [−2.13, +1.16] | +0.10 ± 0.88 | −95 [−495, +123] |
| spec test | 26 | – | 4/1529 | 4/1231 | 8/1488 | 10/1417 | −0.01 ± 2.32 [−2.30, +2.62] | −0.24 ± 2.36 | −113 [−285, +116] |
| spec lint | 48 | – | 5/260 | 8/215 | 17/205 | 18/201 | −0.04 ± 0.54 [−0.58, +0.70] | −0.04 ± 0.55 | −59 [−113, −9] |
| probe test | 9 | 1/246 | 3/1503 | 1/1471 | 1/1890 | 3/1385 | +0.77 ± 2.22 [−3.58, +4.96] | – | −118 [−568, +671] |
| probe lint | 25 | 1/97 | 6/256 | 4/226 | 6/1082 | 8/437 | +3.57 ± 1.46 [+1.71, +6.17] | – | +181 [+72, +466] |

**Matched verify-scope CPU (CPU-s)**

| class | 0 | 1–19 | 20–49 | 50–99 | 100+ | slope CPU-s/commit | ctrl own | 100+ − 1–19 [CI] |
|---|---|---|---|---|---|---|---|---|
| task test | – | 14/10527 | 10/10363 | 22/10280 | 22/10518 | +2.55 ± 10.08 [−17.5, +24.5] | +10.5 ± 9.5 | −8 [−2,910, +306] |
| task lint | – | 14/537 | 11/530 | 24/542 | 24/543 | −0.24 ± 0.35 [−0.91, +0.45] | +0.16 ± 0.29 | +5 [−93, +38] |
| spec test | – | 4/24140 | 4/21211 | 8/18175 | 10/24710 | +17.9 ± 13.0 [−1.3, +42.7] | +12.3 ± 10.0 | +570 [−1, +1,520] |
| spec lint | – | 5/579 | 8/578 | 17/563 | 18/587 | +0.16 ± 0.08 [+0.04, +0.29] | +0.16 ± 0.07 | +8 [−5, +36] |
| probe test | 1/18677 | 3/23923 | 1/24272 | 1/24543 | 3/19035 | −22.4 ± 16.7 [−51.7, +10.2] | – | −4,888 [−6,082, +1,484] |
| probe lint | 1/175 | 6/570 | 4/571 | 6/569 | 7/589 | +0.38 ± 0.14 [+0.10, +0.68] | – | +19 [−5, +92] |

**Units written** rise by about 1 per commit in spec and probe lint (+1.01 ±
0.08 and +0.97 ± 0.10; 763 at 1–19, 874 at 100+). They are flat in task
lanes (+0.33 ± 0.67 lint, −0.47 ± 0.68 test). The probes' 57/54 at behind 0
are the step.

**gen.642, from C's Q2 (read):**

| class | build min/commit | scope CPU-min/commit |
|---|---|---|
| task test | −0.020 ± 0.012 | −0.22 ± 0.15 |
| task lint | −0.0085 ± 0.0076 | +0.003 ± 0.005 |
| spec test | +0.011 ± 0.020 | −0.71 ± 0.37 |
| spec lint | +0.0005 ± 0.0035 | +0.001 ± 0.002 |

In the same units, gen.660 gives task test −0.050 build min/commit and
+0.04 CPU-min/commit, and spec lint +0.003 CPU-min/commit. All are within
noise of gen.642: no per-commit cost then or now.

**Second method (sign agreement).** The OLS slope and the high-minus-low bin
difference agree in sign for every build-wall row except probe test, n=9,
where both CIs span 0. They disagree in sign for task test and probe test
scope CPU, and both CIs span 0 there. Where both methods put the CI on one
side of 0 (probe lint build, spec lint scope CPU), the effect is a few
seconds per run.

**The step, n=1 at behind 0 (measured).** A probe lint leg at behind 0 used
175 CPU-s, 97 s of build wall and 57 units. At behind ≥ 1 the p50 was 570
CPU-s, 256 s and 763 units, so the step is about +395 CPU-s and +160 s per
lint leg. Test-leg scope CPU is dominated by test execution: the 100+ bin,
19,035, sits below behind ≥ 1's 23,923. So the test step cannot be read
from CPU. It shows in build wall (246 s against 1,503 s) and in units (54
against 1,172).

**sccache-server CPU** is Δcompiler_write_duration summed over cargo steps,
× calibration, kept only where max other_verify_runs ≤ 1 (ruling D10). The
calibration measured now is 1.69 CPU-s per compile-second over the server's
lifetime: CPUUsageNSec 6,895,219 s ÷ compiler_write_duration 4,083,636 s, at
10:42:18Z. K's was 1.7 (range 1.0–2.2). The two-sample window ratio is in
"Re-measure". The window runs mostly 2–4 concurrent verifies, so few records
qualify:

- task test, n=11 (1–19: 1, 50–99: 1, 100+: 9), p50 697 CPU-s at 100+,
  slope −4.3 ± 4.0;
- task lint, n=8, all at 100+, p50 146;
- spec lint, n=6, 55 → 97;
- probe lint, n=1;
- spec, probe and driftcheck test, n ≤ 1.

These are too few to fit or to compare against the step.

**stale_root.** There is no separate effect to report: dependency drift
starts on 12-05 and every later record carries it. The `on_change_paths` arm
(below) exists for correctness, not for build cost.

Hand check (git, by hand): task lint `_lane-38`, head 2d8c623d3a, started
12-05 00:51Z. Main then was 7b829c6112 and the merge-base fc3a33e449, 4
first-parent commits past the basecommit. The stale diff touches 7 crates
(closure 33), the own diff touches `reify-solver-elastic` (closure 27), and
stale-only is 6. All three equal `step3.csv` (4, 6, 27).

## Does promote by need hold, and what N

Promote by need is already implemented. Task 6696's ruling 2 is
`orchestrator/src/orchestrator/warm_base_promote.py::decide_promote`, with
`git.warm_base_promote_max_landings_behind` (default 50; reify does not set
it) and `git.warm_base_promote_on_change_paths` (Cargo.lock, toolchain and
cargo config: promote at once).

**Inputs** (measured over the 4.696-day window unless marked):

| input | value | rule |
|---|---|---|
| L | 37.3 landings/day | 175 first-parent commits on reify main in the window |
| S | task 16.0, spec 11.3, probe 5.3 seeds/day | distinct seeds reaching a verify (driftcheck 0.9, left out) |
| P, stall | 332 s (5 min 32 s) | gen.660 birth to `.basecommit` stamp. The journal shows only "warm-base promote: 02e4efa3b4… due (behind, landings_behind=150, build_inputs_changed=False); refresh succeeded" at 17:34:57Z (read). The 6696 samples were 8 min 08 s and 9 min 25 s (read). Promote CPU is not measurable: the refresh runs in the orchestrator's cgroup. |
| s, point | task +2.3, spec +18.0, probe −22.0 CPU-s per seed per commit | step-3 scope-CPU slopes, test + lint legs; s·S = 123 CPU-s/day per commit |
| s, 95% upper | task 25.0, spec 43.0, probe 10.9 | bootstrap upper ends; s·S = 942 |

**Exchange assumption.** One second of merge-lane stall costs k CPU-s: the
merge-side verify capacity left idle while the promote is awaited inline.
k = 8 is the default here (C's assumed cores per build), and the range shown
is 1–32.

**Model:** C(N) = s·S·N/2 + P·k·L/N, so N* = sqrt(2·P·k·L / (s·S)).

| k | N*, upper s (conservative) | N*, point s | C_upper(N*) | C_upper(50) | stall at N* |
|---:|---:|---:|---:|---:|---:|
| 1 | 5.1 | 14.2 | 1.3 CPU-h/day | 6.6 | 40 min/day |
| 8 | **14.5** | 40.1 | 3.8 | 7.1 | 14 min/day |
| 32 | 29.0 | 80.3 | 7.6 | 8.7 | 7 min/day |

The slower 6696 promotes (488 s and 565 s) give N* of 17.6 and 18.9 at
k = 8. Plug-back check: sqrt(2 × 332 × 8 × 37.27 / 942) = sqrt(210.2) =
14.5.

**The step is outside this model.** Step 2 shows the dominant staleness
cost is a step at behind ≥ 1: about +395 CPU-s per lint leg, and a test-leg
build of 1,503 s against 246 s. No N above 0 avoids it. From a base at tip,
27 or more crates are dirty after a mean of 2.0 landings (p50 1, max 9;
measured over the 175 landings). Only N = 0 avoids it, and then only for
probe lanes: task and spec lanes rebuild their own closure (p50 27 crates)
anyway. N = 0 means 37 promotes a day, or 3.4 h/day of merge-lane stall at
332 s each. Against that it saves at most the probe step on 5.3 seeds/day:
about 0.6 CPU-h/day of lint, plus an unmeasured test step. That is not worth
it at any k ≥ 1.

**Verdict.**

- Promote by need holds. The linear slope is not distinguishable from 0 in
  four of six classes, and the step cannot be bought down at any N > 0.
- The conservative N is about 15 (k = 8). The upper-bound model says N = 50
  costs at most 3.3 CPU-h/day more than N = 15 (0.4% of 32 cores). The
  point estimate puts N* at 40 at k = 8 and at 50 for k ≈ 12. So keeping
  **N = 50** is supported for k ≥ 12 at the point estimate, and costs at
  most 3.3 CPU-h/day if the true slope is at its 95% upper end.
- Below k ≈ 1 or above k ≈ 95, the upper-bound N* leaves the 5–50 band. N
  is otherwise set by evidence reach (the largest behind observed is 171)
  and by the at-once dependency trigger, not by build cost.
- This holds on present evidence only. The behind-0 baseline is one seed,
  and the test-leg step is unmeasured in CPU.

**The rule never ran in the window (inferred from code and ledger).**
`orchestrator/src/orchestrator/git_ops.py::GitOps::promote_warm_base_if_due`
offers a build only from the persistent `_merge-verify` lane. The window has
no `_merge-verify` verify row, so no landing was offered. That is why the
base is still gen.660:

- it is 175 commits behind, well past N = 50;
- Cargo.lock has differed from it since 12-05 12:10Z, which should have
  promoted it at once.

So for now N is moot. Whether the policy runs at all decides freshness.
