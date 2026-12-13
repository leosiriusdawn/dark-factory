# What a stale reify warm base costs, re-measured on gen.660 (2026-12-09)

Task 10623, a follow-up to the task 6696 study. The work was read-only:
nothing in reify, the warm-lane pool or the base was written, and nothing
was filed. Questions for Leo are at the end.

Prior work, all untracked and in the main checkout only:

- `plans/warm-base-6696-study-2026-11-17/C-stale-base-cost.md`: the method
  and the gen.642 baseline;
- `plans/seeded-lane-rebuild-study-2026-11-17/REPORT.md` §4, `K-cost.md` §5
  and `CRITIC.md` finding 10, which say why the 6696 staleness measure had
  to be redone.

Tags: [m] measured in this session from frozen inputs, [r] read from a
record, [i] inferred.

## Bottom line

- **The forced tree-sitter rebuild is gone** [m]. Of 68 window attempt logs,
  none prints a force or re-force message, and the base's 3 run dirs carry
  the basecommit's input hashes. On gen.660 itself, the one seed built at the
  basecommit wrote 57 units in lint and 54 in test, while gen.660 seeds at
  behind ≥ 1 wrote 725 or more per wide leg. So the ~700 tracks staleness, not a
  floor. A residual of about 55 units per leg at behind 0 is unexplained; it
  includes a `tree-sitter-reify` compile in 19 of 26 lint logs, which is not
  source staleness.
- **Staleness now costs a step, not a slope** [m]. One commit past the base,
  33 of 44 crates are dirty, and a lint leg writes about 763 units. Scope CPU
  goes from 175 to 570 CPU-s (+395, n=1 at behind 0). Test build wall goes
  from 246 s to 1,503 s. Above behind 1 the per-commit slopes are small:
  every CI either spans 0 or bounds the effect to under a CPU-second or a few
  build-seconds per commit. Examples: task test +2.55 ± 10.1 CPU-s/commit
  [−17.5, +24.5], spec test +17.9 ± 13.0 [−1.3, +42.7], spec lint +0.16 ±
  0.08 [+0.04, +0.29], probe lint build +3.57 ± 1.46 s [+1.71, +6.17].
- **Promote by need holds** [m]. No N > 0 avoids the step. N = 0 would cost
  3.4 h/day of merge-lane stall to save at most about 0.6 CPU-h/day of probe
  lint plus an unmeasured test step.
- **N: keep 50** (the conservative N* is 14.5 at k = 8). At the slopes' 95%
  upper ends and k = 8, N = 50 costs at most 3.3 CPU-h/day more than N = 15.
  For any k from 0 to 95 the excess over the model's N* is at most 6.5
  CPU-h/day (upper slopes) or 2.7 (point). N* reaches 50 at k ≈ 12 (point)
  and k ≈ 95 (upper); above 95, evidence reach sets N, not build cost.
- **Biggest caveat** [i]. The promote rule is only ever offered a
  `_merge-verify` build, and no `_merge-verify` verify ran in the window. So
  the base sat 175 commits behind, with Cargo.lock changed, and was never
  promoted. N is moot until that changes. The behind-0 baseline is also one
  seed.

## Window and data

- **Base** [m]. `warm-lanes/base/target -> target.gen.660` was live at the
  snapshot.
  - basecommit `02e4efa3b4a57ca64f47aee9163c275e99411ed0` (reify "Merge
    task/10649 into main", 12-04T15:13:40Z), buildroot `_merge-verify`;
  - dir birth 17:28:00.53Z and `.basecommit` stamp 17:33:32.40Z, so the
    copy-and-prune took 5 min 32 s.
- **Fixes** [m]. reify 10144 (3f6103a46c, 11-23) and 10168 (3876a555ba,
  11-24) are both ancestors of the basecommit (`merge-base --is-ancestor`
  exit 0). The basecommit is on main's first-parent line.
- **Window** [m]. Seeds exited from 12-04 17:33:32Z (the promote) to the
  snapshot at 12-09T10:16:13Z; no later gen exists. reify main at the
  snapshot was `0a8783542abe`, 175 first-parent commits past the base. 19
  runs on older seeds are excluded. The ledger had 5,432 lines, 5,431 of
  them parseable (one corrupt line, from 11-25).
- **Crate graph** [m]: 44 crates at 02e4efa3b4, against 39 at cb24012c60.

| class, action | rows | seeds | first, build finished | first, verdict fail | scope matched / unmatched |
|---|---:|---:|---:|---:|---|
| task `_lane-N` lint / test | 100 / 99 | 75 / 75 | 73 / 70 | 2 / 5 | 100/0, 97/2 |
| merge `_spec-N` lint / test | 53 / 38 | 53 / 38 | 48 / 26 | 5 / 12 | 53/0, 38/0 |
| merge `_mainprobe-<hex>` lint / test | 25 / 21 | 25 / 21 | 25 / 9 | 0 / 12 | 24/1, 21/0 |
| merge `_driftcheck-<hex>` lint / test | 4 / 4 | 4 / 4 | 4 / 4 | 0 / 0 | 4/0, 4/0 |

The window has no `_merge-verify` row and no `_mainsweep` row, so C's
spec-vs-`_merge-verify` control cannot be repeated. Unseeded `_merge-<hash>`
lanes have 3 + 3 runs, and laptop verifies never read the base.

The BUILD rule is seat C's: clippy + gui_feature_check + release_prebuild,
plus nextest `pre_exec_secs`. Three new phases go to the remainder, read from
their `cmd`:

- `compile_gate` runs `verify.sh compile-gate`;
- `psi_gate` runs `verify.sh psi-gate`;
- `test_slot_acquire` runs `@@SEMAPHORE_ACQUIRE@@`.

`ensure` is a `preflight` step.

Hand checks (each equals the script):

1. `_lane-38` lint, run `1796431879-1851578-2829418170`: clippy 851.99 +
   gui_feature_check 196.37 = 1,048.36 s.
2. `_spec-0` test, run `1796412969-3647759-2225914276`: 50.57 + 201.81 +
   620.65 + 472.99 + 251.11 = 1,597.13 s.
3. Check 1's scope, `df-verify-reify-4ae45bbd-7a29dfbaae5e` (a
   `verify.sh lint` scope), started 0.02 s before the run and ended 29.96 s
   after it, and consumed "8min 46.606s" = 526.606 CPU-s.

## Is the forced rebuild gone?

"Units" means `units_written_since_seed − unattributed_writes.units`.
`unattributed_writes` spans the seed up to this run's first cargo step, so a
second leg's window already holds the first leg's writes. The difference is
per-run for either leg (reify `docs/notes/verify-instrumentation-ledger.md`,
"The block"). Rows are the first build-finished record per (seed, action),
p50 [bootstrap 95% CI] [m]. "Wide" means own closure 0 or 20+; "leaf" means
1–19.

| class, action | gen.642 (seeds 11-14 – 11-17 13:04Z) | gen.660 |
|---|---|---|
| task test / lint, wide | 678 [676, 686] n=75 / 664 [662, 703] n=81 | 725 [708, 733] n=57 / 736 [713, 744] n=60 |
| task test / lint, leaf | 38 [30, 61] n=11 / 85 [72, 94] n=11 | 25 [19, 85] n=13 / 84 [81, 87] n=13 |
| spec lint / test | 733 [733, 753] n=25 / 1,133 [770, 1,134] n=20 | 783 [781, 872] n=48 / 1,196 [1,172, 1,219] n=26 |
| probe lint / test, behind ≥ 1 | — | 783 [776, 872] n=24 / 1,173 [820, 1,214] n=8 |
| **probe lint / test, behind 0** | — | **57 / 54, n=1** (`_mainprobe-122d2386`) |

- The ~700-per-leg figure rose by about 50, in step with 39 → 44 crates
  [m].
- The behind-0 probe built the basecommit with no own change and wrote 57
  and 54 units. Probes at behind 1 and 2 wrote 763 lint units. The first
  commit past the base (1ff45cb74f) edits `reify-core/src/kernel.rs`, whose
  reverse closure is 33 crates.
- From behind 1 onwards, every first record has a stale closure of 33–35
  crates [m].
- Over the window's 175 landings [m]:
  - 51% each dirty 20 or more crates;
  - from a base at tip, 27 or more crates are dirty after a mean of 2.0
    landings (p50 1, max 9).
- **Lane mtimes.** No lane qualifies: every task lane was reseeded 12-09
  09:44–10:31Z, and none had verified since [m]. At plan time, `_lane-16`
  (seeded 01:13Z, verified 03:15Z) still read 2020-01-01 for `grammar.js`
  and `scanner.c` [r].
- **`ensure` and logs** [m].
  - `ensure` wall p50 is 0.50 s for lint and 0.58 s for test (gen.642: 0.47
    and 0.55).
  - Of 68 local attempt logs (26 lint, 21 test, 21 type), none prints "forcing
    rebuild", "Re-forcing" or "already applied". 76 logs, laptop ones
    included, print "FRESH".
  - 19 of 26 lint logs and 2 of 21 test logs still compile
    `tree-sitter-reify`. It depends only on `workspace-feature-union` and
    `reify-exec-lookup`, all three are unchanged since the base except one
    test file, and it lies outside a reify-core change's closure. So this is
    not source staleness.
- **Base dirs** [m]. `target.gen.660` holds 10 debug and 4 release
  `tree-sitter-reify-*` dirs:
  - 11 are build-script compile dirs;
  - the 3 run dirs' `tree_sitter_inputs.stamp` files hold the basecommit's
    grammar.js (`cfb2a9d6…`) and scanner.c (`fad058ab…`) hashes.

  This was checked by listing and `sha256sum`. `check` mode removes an epoch
  file, so it was not run.

**Verdict.**

- Trigger A (`ensure` re-forcing after a seed) is gone.
- Trigger B (the infra test touching `grammar.js`) is gone. 10144 moved
  those cases onto fixture crates [r], and the behind-0 merge-role test leg
  wrote 54 units.
- The remaining ~700 per leg is the stale closure itself, not a floor from
  another source. So a flat slope below means the step saturates, not that
  staleness is free.
- A ~55-unit residual per leg remains even at behind 0. Hypothesis: it
  includes the lint-leg `tree-sitter-reify` rebuild. Not investigated.

## Build cost against staleness, by lane class

Rules [m]:

- `behind` is the first-parent count from the base to the staleness tip:
  merge-base(head, main at run start) for task lanes, head^1 for `_spec`,
  head for probes.
- Own closure is tip..head (empty for probes); `stale_only` is the stale
  closure minus own.
- OLS on behind ≥ 1, ± SE, with a bootstrap 95% CI; "ctrl" adds own closure.
- Task lanes start at behind 4. Own closure p50 is 27 for task and spec;
  stale_only p50 is 8.
- `stale_root` (Cargo.lock or root Cargo.toml changed; the first such
  landing was e4bcb0c8a5, 12-05 12:10Z) holds for 64–81% of records and is
  collinear with behind ≥ 20.

Cells are n/p50 per behind bin.

| class | metric | 0 | 1–19 | 20–49 | 50–99 | 100+ | slope per commit | ctrl own | 100+ − 1–19 [CI] |
|---|---|---|---|---|---|---|---|---|---|
| task test | build s | – | 14/958 | 10/913 | 22/1393 | 24/813 | −3.00 ± 1.77 | −1.64 ± 1.63 | −145 [−570, +138] |
| task test | CPU-s | – | 14/10527 | 10/10363 | 22/10280 | 22/10518 | +2.55 ± 10.08 | +10.5 ± 9.5 | −8 [−2,910, +306] |
| task lint | build s | – | 14/403 | 11/363 | 24/768 | 24/308 | −0.61 ± 0.94 | +0.10 ± 0.88 | −95 [−495, +123] |
| task lint | CPU-s | – | 14/537 | 11/530 | 24/542 | 24/543 | −0.24 ± 0.35 | +0.16 ± 0.29 | +5 [−93, +38] |
| spec test | build s | – | 4/1529 | 4/1231 | 8/1488 | 10/1417 | −0.01 ± 2.32 | −0.24 ± 2.36 | −113 [−285, +116] |
| spec test | CPU-s | – | 4/24140 | 4/21211 | 8/18175 | 10/24710 | +17.9 ± 13.0 | +12.3 ± 10.0 | +570 [−1, +1,520] |
| spec lint | build s | – | 5/260 | 8/215 | 17/205 | 18/201 | −0.04 ± 0.54 | −0.04 ± 0.55 | −59 [−113, −9] |
| spec lint | CPU-s | – | 5/579 | 8/578 | 17/563 | 18/587 | +0.16 ± 0.08 | +0.16 ± 0.07 | +8 [−5, +36] |
| probe test | build s | 1/246 | 3/1503 | 1/1471 | 1/1890 | 3/1385 | +0.77 ± 2.22 | – | −118 [−568, +671] |
| probe test | CPU-s | 1/18677 | 3/23923 | 1/24272 | 1/24543 | 3/19035 | −22.4 ± 16.7 | – | −4,888 [−6,082, +1,484] |
| probe lint | build s | 1/97 | 6/256 | 4/226 | 6/1082 | 8/437 | +3.57 ± 1.46 | – | +181 [+72, +466] |
| probe lint | CPU-s | 1/175 | 6/570 | 4/571 | 6/569 | 7/589 | +0.38 ± 0.14 | – | +19 [−5, +92] |

Bootstrap slope CIs for scope CPU [m]:

| class | slope CI, CPU-s/commit |
|---|---|
| task test | [−17.5, +24.5] |
| task lint | [−0.91, +0.45] |
| spec test | [−1.3, +42.7] |
| spec lint | [+0.04, +0.29] |
| probe test | [−51.7, +10.2] |
| probe lint | [+0.10, +0.68] |

Units rise by about 1 per commit in spec and probe lint (+1.01 ± 0.08). They
are flat in task lanes.

gen.642, from C's Q2 [r]:

| class | build min/commit | scope CPU-min/commit |
|---|---|---|
| task test | −0.020 ± 0.012 | −0.22 ± 0.15 |
| task lint | −0.0085 ± 0.0076 | +0.003 ± 0.005 |
| spec test | +0.011 ± 0.020 | −0.71 ± 0.37 |
| spec lint | +0.0005 ± 0.0035 | +0.001 ± 0.002 |

Converted to the same units, gen.660 is in the same noise band: task test
−0.050 build min/commit and +0.04 CPU-min/commit, spec lint +0.003
CPU-min/commit.

- **Second method.** OLS and the bin difference agree in sign for every
  build row except probe test (n=9, both CIs span 0). They disagree for task
  test and task lint scope CPU, where both CIs span 0. Where both put the CI
  on one side of 0, the effect is seconds per run.
- **The step** (n=1 at behind 0): about +395 CPU-s and +160 s of build per
  lint leg. The test step shows in build wall (246 → 1,503 s) and in units
  (54 → 1,172). It cannot be read from CPU, because test execution swamps it:
  the 100+ bin, 19,035 CPU-s, sits below 1–19's 23,923.
- **sccache-server CPU** is Δcompiler_write_duration × calibration, at
  other_verify_runs ≤ 1 (ruling D10).
  - Calibration [m]: 1.69 CPU-s per compile-second over the server's
    lifetime (6,895,219 / 4,083,636 s), and 1.37 over the 3,623 s between
    the two samples (2,468.9 CPU-s / 1,806.2 s). K's was 1.7 (1.0–2.2).
    The values below use 1.69; at 1.37 they scale by 0.81.
  - Most records ran beside 2–4 other verifies, so few qualify: task test
    n=11 (p50 697 CPU-s at 100+), task lint n=8 (all at 100+), spec lint n=6,
    others n ≤ 1. That is too few to fit.
- **Hand check (git).** `_lane-38` (head 2d8c623d3a, 12-05 00:51Z): main
  was 7b829c6112, the merge-base fc3a33e449, behind 4. The stale diff
  touches 7 crates (closure 33), and the own diff touches
  `reify-solver-elastic` (closure 27), so stale_only is 6. All equal
  `step3.csv`.

## Does promote by need hold, and what N

Promote by need is implemented (6696 ruling 2):
`orchestrator/src/orchestrator/warm_base_promote.py::decide_promote`, with
`git.warm_base_promote_max_landings_behind` (default 50; reify does not set
it) and `git.warm_base_promote_on_change_paths` (Cargo.lock, toolchain and
cargo config: promote at once).

| input | value | rule |
|---|---|---|
| L | 37.3 landings/day [m] | 175 first-parent commits over 4.696 days |
| S | task 16.0, spec 11.3, probe 5.3 seeds/day [m] | distinct seeds reaching a verify |
| P (stall) | 332 s [m] | gen.660 copy-and-prune; the 6696 samples were 488 s and 565 s [r] |
| s, point | task +2.3, spec +18.0, probe −22.0 CPU-s per seed per commit [m] | scope-CPU slopes, test + lint; s·S = 123 CPU-s/day per commit |
| s, 95% upper | task 25.0, spec 43.0, probe 10.9 [m] | bootstrap upper ends; s·S = 942 |

The journal holds only one line for the gen.660 promote: "warm-base promote:
02e4efa3b4… due (behind, landings_behind=150, build_inputs_changed=False);
refresh succeeded" [r]. Promote CPU is in the orchestrator's cgroup and is
not measurable.

**Exchange assumption:** one stall-second costs k CPU-s (k = 8, range
1–32).

**Model:** C(N) = s·S·N/2 + P·k·L/N, so N* = sqrt(2·P·k·L/(s·S)).

| k | N*, upper s | N*, point s | C_upper(N*) CPU-h/day | C_upper(50) | stall at N* |
|---:|---:|---:|---:|---:|---:|
| 1 | 5.1 | 14.2 | 1.3 | 6.6 | 40 min/day |
| 8 | **14.5** | 40.1 | 3.8 | 7.1 | 14 min/day |
| 32 | 29.0 | 80.3 | 7.6 | 8.7 | 7 min/day |

Plug-back: sqrt(2 × 332 × 8 × 37.27 / 942) = sqrt(210.2) = 14.5. With P =
488 s or 565 s at k = 8, N* is 17.6 or 18.9.

**The step is outside this model.** Only N = 0 avoids it, and then only for
probe lanes, since task and spec lanes rebuild their own closure (p50 27)
anyway. N = 0 means 37 promotes a day, 3.4 h/day of stall. It saves at most
5.3 × 395 CPU-s ≈ 0.6 CPU-h/day of probe lint plus an unmeasured test step.

**Verdict.**

- Promote by need holds.
- Keep N = 50. N = 15 would save at most 3.3 CPU-h/day (0.4% of 32 cores).
- Robustness, by one criterion, the excess C(50) − C(N*) [m, from the
  model]:
  - The model's own N* reaches 50 at k ≈ 12 (point slopes) and k ≈ 95
    (upper slopes). Below those, 50 is above N*, and it rests on the step
    argument and on that excess.
  - At the upper slopes the excess is at most 3.3 CPU-h/day for k from 8 to
    95, and at most 6.5 CPU-h/day (0.85% of 32 cores) for any k from 0 to
    95. At the point slopes it is at most 2.7 CPU-h/day over the same 0–95.
  - At k < 1, stall is valued below one CPU-s per second, and the
    upper-slope N* falls below 5. The excess then nears its 6.5 CPU-h/day
    ceiling (s·S·25), so whether to cut N there is a ruling on k
    (Question 3), not a measurement.
  - At k > 95, N* is above 50 even at the upper slopes. N is then set by
    evidence reach (no slope is observed beyond behind 171) and by the
    at-once dependency arm, not by build cost.
- This rests on present evidence only: a one-seed step baseline, and no
  test-step CPU.

**The rule never ran in the window** [i, from code and ledger].
`orchestrator/src/orchestrator/git_ops.py::GitOps::promote_warm_base_if_due`
offers only the persistent `_merge-verify` lane's build. The window has no
`_merge-verify` row. So gen.660 was never replaced, though it was 175
commits behind and Cargo.lock had changed since 12-05.

## What could not be measured

- **A behind-0 baseline beyond one seed**, and the test-leg step in CPU.
- **Per-run sccache-server CPU.** It is a host-global window, and few
  records ran at low concurrency.
- **Promote CPU.**
- **The ~55-unit residual's cause.**
- **Agent builds**, which have no scope.
- **A warm `_merge-verify` control.** There were no rows.
- **stale_root as its own effect**, being collinear with behind ≥ 20.
- **Laptop verifies.** Excluded by construction: they never read the base.

## Questions for Leo

1. The promote rule only sees `_merge-verify` landings, and none happened
   from 12-04 to 12-09. Should another lane class offer builds, or should
   merge verifies return to `_merge-verify`? Until then N has no effect.
2. Is the ~55-unit per-leg residual at behind 0 worth a look? It includes a
   lint-leg `tree-sitter-reify` compile in 19 of 26 logs.
3. Does k = 8 match how you value merge-lane stall? N* moves with sqrt(k).

## Re-measure

Inputs were frozen in volatile `/tmp/wb10623/` at 2026-12-09T10:16:13Z,
reify main `0a8783542abe`, window 12-04 17:33:32Z to the snapshot:

- copy `data/verify-logs/verify-runs.jsonl`;
- one day at a time, `journalctl --user --since D --until D+1 -o short-unix
  SYSLOG_IDENTIFIER=systemd`, filtered to `df-verify-reify-4ae45bbd-`;
- `systemctl --user show sccache.service -p CPUUsageNSec` and
  `sccache --show-stats --stats-format json`, sampled at 10:42:18Z and 11:42:41Z.

The scripts are copies of seat K's
(`plans/seeded-lane-rebuild-study-2026-11-17/scratch-K/`), edited as
follows:

- the ledger path points at the copy, and corrupt lines are skipped;
- `_mainprobe-<hex>` and `_driftcheck-<hex>` lane classes were added;
- the graph is parsed at 02e4efa3b4.

`units.py`, `join.py`, `stale.py`, `step3.py`, `fit3.py` and `model4.py`
were added. The added scripts, and the intermediate CSVs such as
`step3.csv`, were left in volatile `/tmp/wb10623/` and are not preserved.
Once `/tmp` is cleared, sections 2–4 can be re-derived only by rewriting
them from the rules stated above, starting from seat K's scripts.
