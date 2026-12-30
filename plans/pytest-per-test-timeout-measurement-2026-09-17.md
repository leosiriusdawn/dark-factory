# Per-test pytest timeout: the measurement, and the value derived from it

Task 5442, measured 2026-09-17 on branch `task/5442` at base `832d6faf16`.

This file is the PROVENANCE every `[tool.pytest.ini_options].timeout` in this
repo cites. It exists so the next agent never has to re-derive or re-guess the
number. The canonical rationale for *why* the cap exists at all — what it
catches, and why `timeout_method` and `--max-worker-restart=0` are deliberately
left alone — is `shared/pyproject.toml`'s `timeout` block and is not restated
here.

**Superseded by the task 15558 addendum: the value is now 1980.** The 540 derived
below is history, and so is the 420 of "Re-derivation addendum (task 5581,
2026-10-09)"; see "Task 15558 addendum (2026-12-27)" at the end.

## What this replaces

Until this measurement, every config carrying the setting said the same thing:
"300 IS INTERIM AND JUDGEMENT-PICKED, NOT MEASURED. Nobody has yet measured the
real test-duration distribution under load; a follow-up task owns that
measurement and owns replacing this with a data-driven value." This is that
measurement. Three configs — the repo root, `cockpit` and `sampler` — carried no
`timeout` at all, so their runs had no per-test wall-clock cap whatsoever.

## The derivation rule

    derived = max(_ABSOLUTE_FLOOR_SECONDS, round_up_to_multiple_of_60(worst_unmarked_wall_clock * 8))

Superseded by the task 6556 addendum: the rule is now
`round_up_to_multiple_of_60(worst_unmarked_wall_clock * 8)`, with no floor term.

Adopted wholesale from what this repo already justifies, rather than invented:

- The **8x headroom factor** is
  `shared/src/shared/testing_timeout_headroom.py::UNDER_LOAD_HEADROOM_FACTOR`
  (moved from `orchestrator/tests/_orch_helpers.py` by task 6555).
  8x rather than 2x because the xdist worker deaths the cap exists to avoid were
  observed at loadavg 250-423 — one inflation step PAST the load at which
  measurements can be taken — so the value has to clear a figure nobody has
  managed to measure directly.
- The **floor** is
  `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`,
  which is itself anchored to an independent measurement of the whole-tree-scan
  family. It was 300 when this sweep ran (`_MEASURED_UNDER_LOAD_WORST_CASE =
  30.75` at loadavg 120-176, x8 = 246, rounded up); task 5572 re-anchored it to
  **420** (51.87 x 8 = 414.96, rounded up — see the addendum at the end).
  Re-evaluating the rule with the 420 floor leaves the ini value at 540:
  max(420, 540) = 540 (superseded by the task 5581 addendum: the value is now
  420). It is a never-narrow term: taking the max of two measured
  anchors can only validate or raise the number, never discard the older
  evidence and re-open the CPU-starvation false-red that the 60 -> 300 raise
  closed. (Superseded by the task 6556 addendum: the floor term is dropped.)
- **Rounding to a multiple of 60** keeps the value readable as whole minutes,
  matching how the existing 60 and 300 read.

**Marked tests are excluded from the governing set by design.** A
`@pytest.mark.timeout(N)` OVERRIDES the ini default in both directions rather
than raising a floor under it (`orchestrator/tests/_orch_helpers.py`'s
`VERIFY_CLI_PER_TEST_TIMEOUT` block is the single home of that reasoning), so
the ini default only ever has to cover UNMARKED tests. Every table below reports
the worst marked and the worst unmarked separately, and only the unmarked column
feeds the arithmetic.

## Host shape and load

32 cores. Real fleet load throughout — this is not a synthetic soak and not a
quiet host, which matters because the defect the cap exists to survive is CPU
STARVATION, not a hung test. Loadavg is recorded per run in the table below;
across the sweep the 1-minute figure ranged from 67 to 365, and the orchestrator
run in particular landed inside the **loadavg 250-423 band in which the xdist
worker deaths that justify the 8x factor were originally observed**.

## Method

Two inifile-resolution modes, because pytest reads exactly ONE inifile — the
rootdir's — and never merges across `pyproject.toml` files.

Per-member (each member's own `pyproject.toml` is the inifile, so its own
`addopts`/xdist apply):

```
cd <member> && env -u VIRTUAL_ENV uv run --project . pytest tests -q --durations=0 --timeout=0 -p no:cacheprovider
```

Root-bound (the ROOT `pyproject.toml` is the inifile — the mode with the
coverage gap), run from the repo root:

```
env -u VIRTUAL_ENV uv run --project shared pytest <targets> -q --durations=0 --timeout=0 -p no:cacheprovider
```

`--timeout=0` disables the cap so true durations are observed rather than
truncated at 300. `-p no:cacheprovider` keeps the runs from writing a
`.pytest_cache` into the tree. `env -u VIRTUAL_ENV` matters because an agent Bash
session inherits the MAIN checkout's `VIRTUAL_ENV` and would otherwise resolve
main's code rather than this worktree's. Runs were **sequential**, never
concurrent: parallel runs would be self-inflicted load rather than the real fleet
load this measurement is about.

`-n auto` resolved to **32 workers** in these runs, not the fleet's 8: the worker
count normally comes from `PYTEST_XDIST_AUTO_NUM_WORKERS` in
`dark-factory-orchestrator.yaml`, which a bare agent shell does not set. That is
the correct shape to measure — `dashboard/pyproject.toml` already records that the
ini default "governs bare local/agent invocations", which is exactly the
invocation class that resolves `auto` to the core count.

### Reading the distribution tables

pytest's `--durations=0` HIDES every entry below 0.005s and reports only their
count. The percentiles below fold those hidden entries back in at the bottom of
the distribution rather than computing over the visible tail alone, which would
bias every quantile upward — in the `shared` run, for instance, 14873 of the
16509 phase entries were hidden and only 1636 printed. The practical consequence is that p50 and most p90
figures are uninformative (the majority of entries really are sub-5ms), so the
tables report p99 upward and the derivation uses the max.

## Per-suite distributions

All figures in seconds. `worst unmarked` is the largest single phase duration of
a test carrying no `@pytest.mark.timeout`; `worst marked` is the largest carried
by one that does, shown only to make the exclusion auditable. `loadavg` is the
1-minute figure immediately before and after each run.

### Per-member mode

| suite | execution | result | loadavg | call p99 / p99.9 / max | setup max | teardown max | worst unmarked | worst marked |
|---|---|---|---|---|---|---|---|---|
| `sampler` | serial | 52 passed, 3.13s | 73.8 → 74.5 | 0.40 / 0.66 / **0.66** | 0.01 | – | 0.66 call | none |
| `cockpit` | `-n auto` (32) | 447 passed, 34.52s | 74.5 → 83.3 | 2.40 / 3.45 / **4.85** | 0.15 | 0.33 | 4.85 call | 3.45 call |
| `shared` | serial | 5495 passed, 236.94s | 83.3 → 92.2 | 0.31 / 1.98 / **7.12** | **14.01** | 0.20 | 14.01 setup | 4.13 call |
| `dashboard` | `-n auto` (32) | 2471 passed, 112.11s | 92.2 → 85.9 | 0.88 / 2.76 / **6.03** | 0.55 | 4.63 | 6.03 call | none in top 80 |
| `escalation` | `-n auto` (32) | 1841 passed, 31.73s | 85.9 → 75.3 | 0.46 / 1.24 / **3.12** | 0.88 | 0.06 | 1.59 call | 3.12 call |
| `fused-memory` | `-n auto` (32) | 21038 passed, 427.12s | 75.3 → 89.5 | 0.57 / 11.62 / **42.63** | 6.89 | 0.29 | **42.63 call** | 18.97 call |
| `orchestrator` | `-n auto` (32) | 21428 passed / 4 failed, 2668.71s | 89.5 → 67.7 (peak 365 mid-run) | 2.61 / 12.08 / **45.36** | **51.87** | 10.36 | 27.13 call | 51.87 setup |

### Root-bound mode

| targets | execution | result | loadavg | call p99 / p99.9 / max | setup max | teardown max | worst unmarked |
|---|---|---|---|---|---|---|---|
| `tests/scripts/` + `scripts/tests/` | serial | 5498 passed / 1 failed, 795.90s | 67.7 → 75.8 | 1.81 / 7.97 / **20.17** | **25.27** | 0.46 | 25.27 setup |
| `fused-memory/tests/test_check_bare_magicmock_config.py` + `orchestrator/tests/test_hard_v2_fixture_pool.py` | serial | 212 passed, 204.42s | 80.9 → 100.6 | – | – | – | **61.52 call** |

The second row is a targeted re-measurement of the two worst unmarked tests the
per-member sweep found, run under the ROOT inifile. It is the row that decides
the value — see below.

## The slowest unmarked test per suite

| suite | test | worst phase |
|---|---|---|
| `fused-memory` | `tests/test_check_bare_magicmock_config.py::TestAllScannedTestDirsClean::test_every_scanned_tests_directory_exits_zero` | **61.52 call** (root-bound); 41.76 (per-member) |
| `fused-memory` | `tests/test_check_bare_magicmock_config.py::TestWallClockDeadlineBaselineIntegrity::test_no_scanned_file_outside_the_baseline_carries_a_violation` | 54.52 call (root-bound); 42.63 (per-member) |
| `orchestrator` | `tests/test_hard_v2_fixture_pool.py::TestMintedPool::test_reference_unavailable_only_when_no_landing_merge_exists` | 45.48 call (root-bound); 27.13 (per-member) |
| root dirs | `tests/scripts/test_pyright_version_pin.py::test_npx_in_a_fresh_worktree_does_not_resolve_the_pin_on_its_own` | 25.27 setup |
| `shared` | `tests/test_config_dir_archival_gate.py::TestEverySiteIsAudited::test_every_construction_site_is_audited` | 14.01 setup |
| `dashboard` | `tests/test_escalation_analytics.py::TestBuildEscalationAnalyticsPerf::test_cold_10k_archive_cpu_budget` | 6.03 call |
| `cockpit` | `tests/test_priority.py::TestDroppedBelowOpen::test_dropped_scores_below_open` | 4.85 call |
| `escalation` | `tests/test_watcher_rearm.py::test_explicit_level_still_filters` | 1.59 call |
| `sampler` | `tests/test_load_store.py::TestTrailingWindow::test_caps_at_window_minus_one_prior_rows` | 0.66 call |

The two governing tests are both whole-tree scans that shell out to
`fused-memory/scripts/check_bare_magicmock_config.py` over every scanned
`tests/` directory in the repo. They are structurally the same family that task
4215 marked with `WHOLE_TREE_SCAN_TEST_TIMEOUT` inside `orchestrator/tests/`, but
in `fused-memory/tests/` they carry no marker at all (verified: that file
contains zero `pytest.mark.timeout` occurrences), so they sit squarely on the ini
default. That is what makes them governing rather than excludable.

### Why the scan-family carve-out was not applied to these two

This is the sharpest objection to the value below, so it is answered here rather
than left for a reader to find. `orchestrator/tests/test_whole_tree_scan_timeout_guard.py`'s
module docstring carves the family out of exactly this arithmetic: widening the
global `timeout` is "NOT ... the remedy for THIS hazard ... doing it for that
reason would blunt the hang-catching ceiling for the other ~16000 tests to buy
headroom only ~13 modules need." Two members of that same family are what drive
the 540 derived below. The tension is real and is not dissolved by observing
that the global raise answers a different hazard.

It is nonetheless derived from the tree AS MEASURED, for three reasons.

**The ini default's job is defined over the tests that do not opt out.** What the
default must be is a question about the repository as it stands, not about a
repository in which an edit that was never made had been made. A number derived
from a hypothetically-marked tree would be justified by nothing a later reader
could reproduce from the code.

**Marking them is not this task's to do.** `pytestmark = pytest.mark.timeout(...)`
in `fused-memory/tests/test_check_bare_magicmock_config.py` is an edit to a test
module, outside the scope that governs this work ("every module
`pyproject.toml`"). This task could not both mark them and derive from the
marked tree in one commit, and deriving from a tree it had not actually produced
would be worse than deriving from the one in front of it.

**What changes if they are marked is arithmetic, not another measurement.** With
those two excluded, the worst unmarked figure in the corpus becomes 45.48s
(`orchestrator/tests/test_hard_v2_fixture_pool.py`, root-bound) — which is NOT a
tree scan: it performs no `glob`/`rglob` at all, so the next-worst figure is a
genuinely different kind of test rather than the same family one rung down.
45.48 x 8 = 363.84, rounded up to a whole minute and floored at 300, gives
**420** rather than 540. That is the better end state — ~16000 tests under a
tighter hang-catching ceiling, and the ~13+2 modules that need the headroom
carrying it explicitly — and reaching it needs only the marker edit plus a
re-derivation, no re-measurement. Filed as a follow-up, which owns both halves;
until it lands the value stands at 540 and the corpus above is what justifies it.

### What was excluded, and why

Every test named in the `worst marked` column above carries
`@pytest.mark.timeout`, almost all of them
`pytestmark = pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)` at module level.
Verified by AST rather than by grep — module-level `pytestmark`, class
decorators and function decorators each counted. The two largest figures in the
entire corpus are both marked and both excluded:
`orchestrator/tests/test_merge_lane_ratchet.py` (51.87s setup) and
`orchestrator/tests/test_steward_scaffolding_guards.py` (45.36s call). A marker
OVERRIDES the ini default rather than raising a floor under it, so the default
never governs them.

## THE FINDING THAT DECIDES THE VALUE: root-bound is SLOWER, not faster

The intuitive expectation — that a serial run contends with itself less than a
32-worker one and so yields smaller per-test durations — is FALSE here, measured
rather than assumed. The same three unmarked tests, re-run under the ROOT inifile
serially at loadavg 80-100, came in **1.3x to 1.7x SLOWER** than under their own
member's `-n auto`:

| test | per-member (`-n auto`, 32) | root-bound (serial) |
|---|---|---|
| `test_every_scanned_tests_directory_exits_zero` | 41.76 | **61.52** |
| `test_no_scanned_file_outside_the_baseline_carries_a_violation` | 42.63 | **54.52** |
| `test_reference_unavailable_only_when_no_landing_merge_exists` | 27.13 | **45.48** |

This matters twice over. It means the mode that until this task had NO cap at all
is also the mode that produces the LARGEST per-test wall clock in the corpus — so
measuring only per-member mode would have under-derived the value. And it means
the root config could not simply have copied a member's number.

### Run-to-run spread

Two further samples of the governing file, taken minutes apart on the same tree
at loadavg 100-114, resolved their own member inifile serially and gave
39.00 / 43.13 for `test_every_scanned_tests_directory_exits_zero` and
37.38 / 45.38 for `test_no_scanned_file_outside_the_baseline_carries_a_violation`
— a ~1.6x band on byte-identical input, matching the 2.91x band
`tests/scripts/orchestrator.yaml` records for its own suite. The derivation
therefore takes **the worst run, never the mean and never the freshest**, which is
this repo's existing convention for exactly this reason.

## The arithmetic

    worst unmarked wall clock, any suite, any phase, any mode  =  61.52s
    x UNDER_LOAD_HEADROOM_FACTOR (8)                           = 492.16s
    round up to a multiple of 60                               = 540s
    max(300, 540)                                              = 540s
      (300 was the floor on 2026-09-17; with task 5572's 420, max(420, 540) = 540s)
      (superseded: see "Re-derivation addendum (task 5581, 2026-10-09)" below, now 420s)

## THE RESULT: 540 seconds. The measurement RAISES the value; it does not validate it.

**Superseded by the task 15558 addendum: the value is now 1980.**

300 was too small. It is only 4.9x the worst unmarked wall clock this sweep
measured, against the 8x the repo's own worker-death evidence demands, and a
single honest whole-tree scan run under the root inifile already consumes a fifth
of it. **540** is the first value for this setting that is derived rather than
picked, and it is the same value in all eight configs so that the cap a test runs
under no longer depends on which directory pytest happened to resolve its rootdir
from.

The cost of the raise is unchanged in kind from the 60 -> 300 raise and is stated
plainly: a genuinely hung test now takes 9 minutes to surface rather than 5.
That is the price of not false-redding a healthy test starved of CPU, and the
`@pytest.mark.timeout(N)` escape hatch remains available for any test that wants
to surface faster.

## Residue, recorded rather than left silent

1. **RESOLVED by task 5572** — the anchor is now 51.87s and the floor 420; see
   "Re-anchoring addendum (task 5572, 2026-10-08)" below. The original record
   follows.
   **The whole-tree-scan family's measurement anchor is stale, though its value
   is no longer binding.** `_ABSOLUTE_FLOOR_SECONDS = 300` is justified by
   `_MEASURED_UNDER_LOAD_WORST_CASE = 30.75` (task 4215, loadavg 120-176) times
   the same 8x factor. This sweep measured a MARKED member of that family at
   **51.87s** setup (`orchestrator/tests/test_merge_lane_ratchet.py`) and another
   at 45.36s call — 1.7x the figure the floor rests on, which would derive 420
   rather than 300. The family ceiling itself is NOT left short: the never-narrow
   rule forbids `WHOLE_TREE_SCAN_TEST_TIMEOUT` sitting below the ini default, so
   it moves to 540 and clears 414.96 comfortably. What remains stale is the
   ANCHOR under the floor, and re-anchoring it is deliberately not done here —
   `_ABSOLUTE_FLOOR_SECONDS` exists precisely to be independent of the ini
   default, so a task that measured the ini default is the wrong place to move
   it. Filed as a follow-up.

2. **The CLI `--timeout=300` on every verify `test_command` is now TIGHTER than
   the ini default.** A CLI `--timeout` overrides the ini, and `--timeout=300`
   appears on every per-module `*/orchestrator.yaml`, on
   `tests/scripts/orchestrator.yaml`, on `scripts/orchestrator.yaml` and in
   `dark-factory-orchestrator.yaml`'s fan-out, pinned by
   `tests/scripts/test_fallback_verify_config.py::test_per_module_merge_verify_raises_per_test_timeout`.
   So the merge gate now enforces a cap this measurement says is too small, while
   bare local/agent invocations get 540. That inversion is real and is named here
   rather than discovered later; the yaml knob is outside this task's scope ("every
   module pyproject.toml") and is filed as a follow-up.

3. **RESOLVED by task 5581** — see "Re-derivation addendum (task 5581,
   2026-10-09)" below. The original record follows.
   **The two governing tests are an unmarked branch of the whole-tree-scan
   family.** Marking them the way `orchestrator/tests/` marks its own members
   would re-derive this value as 420 rather than 540, putting ~16000 tests under
   a tighter hang-catching ceiling. The full argument for why this task derived
   from the tree as measured instead is above, under "Why the scan-family
   carve-out was not applied to these two", and is not restated here. Filed as a
   follow-up owning both halves: the marker edit in
   `fused-memory/tests/test_check_bare_magicmock_config.py`, and the
   re-derivation that follows from it.

4. **Root-bound mode was measured over the repo-root-owned test directories in
   full, and over the member trees only by targeted re-measurement of the worst
   unmarked tests the per-member sweep found.** A full serial root-bound run of
   every member tree was not attempted: `orchestrator` alone took 44 minutes at
   32 workers. The targeted form is what the value rests on, and it is the
   conservative direction — the measured member-to-root inflation factor is
   1.3-1.7x, so applying the largest of it to the next-worst unmarked figure in
   the corpus (25.27s) yields ~43s, still comfortably below the 61.52s the value
   is derived from. (25.27s is the root dirs' figure, not a per-member one; the
   task 5581 addendum restates the bound per member tree.)

## Re-anchoring addendum (task 5572, 2026-10-08)

Task 5572 re-derived two marked-test ceilings in `orchestrator/tests/` by the
rule above: the whole-tree-scan family's floor
(`test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`) and
`test_merge_queue_concurrent_verify.py::HEAVY_BARRIER_TEST_TIMEOUT`.

### Method

Base `057aeed7d0`, cwd `orchestrator/`, `-n auto` = 32 workers, started
2026-10-08T04:03:50Z and finished 04:06:04Z:

```
env -u VIRTUAL_ENV uv run --project . pytest \
  tests/test_archive_sole_locator_gate.py tests/test_cited_test_class_drift.py \
  tests/test_eval_boundary_suite.py tests/test_event_loop_antipattern_guard.py \
  tests/test_info_l0_mechanical_roles.py tests/test_killpg_frozen_pgid_guard.py \
  tests/test_lane_lifecycle_gitops.py tests/test_local_repo_seeder_guard.py \
  tests/test_lock_release_single_writer_guard.py tests/test_marker_registration_drift.py \
  tests/test_mcp_post_transport.py tests/test_merge_lane_alias_names.py \
  tests/test_merge_lane_ratchet.py tests/test_merge_worker_retired.py \
  tests/test_prune_chokepoint_guard.py tests/test_raw_semaphore_access_guard.py \
  tests/test_scheduler_hold_history.py tests/test_steward_scaffolding_guards.py \
  tests/test_timeout_marker_inversion_guard.py tests/test_whole_tree_scan_timeout_guard.py \
  tests/test_workflow_factory.py \
  tests/test_merge_queue_concurrent_verify.py tests/test_merge_speculation.py \
  tests/test_concurrent_verify_boundary.py tests/test_multihost_verify_integration.py \
  -q --durations=0 --timeout=0 -p no:cacheprovider
```

The first 21 modules are the whole-tree-scan family; the last four carry the
`HEAVY_BARRIER_TEST_TIMEOUT` and capstone marks.

Result: **980 passed in 127.82s**.

Load, 1-minute: 455.06 a few minutes before launch, 152.34 at start, 101.37 at
end. 5-minute: 277.59 at start, 214.06 at end. This was a TARGETED run of two
families, not the full suite, so its contention is lower than task 5442's
full-suite run above.

### Per-family worst

| Family | Test | Phase / per-test total |
|---|---|---|
| whole-tree scan | `test_merge_lane_ratchet.py::TestLanePatchTargets::test_real_tree_union_anchor` | 37.61 setup |
| whole-tree scan | `test_merge_lane_alias_names.py::test_no_tracked_file_reaches_a_missing_name_through_an_alias` | 34.62 call |
| whole-tree scan | `test_steward_scaffolding_guards.py::TestAbsoluteTmpProjectRootLiteralsAreCensused::test_every_absolute_tmp_project_root_literal_is_adjudicated` | 34.07 call |
| heavy barrier | `test_merge_speculation.py::TestSpecLaneAbortReleasesLane::test_operator_halt_releases_spec_lane` | 14.59 total / 14.15 call |
| heavy barrier | `test_merge_speculation.py::TestSpecLaneAbortReleasesLane::test_waiter_walking_away_releases_spec_lane` | 13.05 total |
| heavy barrier (capstone) | `test_multihost_verify_integration.py::TestUnreachableHostCapstone::test_a_cancel_against_a_down_host_parks_the_slot_and_reprobe_unparks_it` | 12.28 total |
| heavy barrier | `test_merge_queue_concurrent_verify.py::TestRunnerUnavailableHeadCascade::test_ru_head_cascade_reruns_speculative_downstream` | 5.45 total |

The heavy-barrier anchor is a per-test TOTAL (setup + call + teardown), because
that is what a pytest-timeout mark bounds. The whole-tree anchor stays a phase
figure, because a phase is all task 5442 recorded; it is a lower bound on that
test's total.

### Whole-tree-scan floor

    anchor = max(51.87 from task 5442's full suite, 37.61 today) = 51.87s
             (the worst run, never the freshest)
    x UNDER_LOAD_HEADROOM_FACTOR (8)                          = 414.96s
    round up to a multiple of 60                              = 420s  -> _ABSOLUTE_FLOOR_SECONDS

`WHOLE_TREE_SCAN_TEST_TIMEOUT` stays **540**: it clears the 420 floor, and the
540 ini default binds through the never-narrow rule.

### HEAVY_BARRIER_TEST_TIMEOUT

    measured worst, per-test total                      = 14.59s
    x UNDER_LOAD_HEADROOM_FACTOR (8)                    = 116.72s -> rounds up to 120s
    computed wait budget, heaviest marked class         = 255s (TestCascadeErrorContainment)
    computed wait budget, late-arrival classes          = 245s
    never-narrow ini default                            = 540s
    result                                              = 540s

The ini default is the binding term. The wait budgets are those
`TestTimeoutMarkCoverage` recomputes from source, and that guard still checks
every class against the mark. The constant was `5 * MERGE_RESULT_TIMEOUT + 75`
(300) and is now a literal pinned by
`test_merge_queue_concurrent_verify.py::TestHeavyBarrierTimeoutConstant`.

The conclusion does not depend on today's lighter load. Task 5442's full suite
put every MARKED orchestrator test at or below 51.87s on 2026-09-17. Used as
the anchor, that looser bound derives only 420, still below 540.

`HOST_CAPSTONE_TEST_TIMEOUT` (`test_multihost_verify_integration.py`) has a
computed budget of 360s. It stays at **600** as a literal, rather than
following its old `2 x HEAVY_BARRIER_TEST_TIMEOUT` to 1080.

Task 5570 may raise verify's CLI `--timeout` from 300 to 540. Either way, 540
is outside the inversion band
`DELIBERATE_TIGHT_BOUND_CEILING < N < VERIFY_CLI_PER_TEST_TIMEOUT`: it is above
300 today, and at 540 it would sit on the band's open upper edge.

## Re-derivation addendum (task 5581, 2026-10-09)

Task 5581 resolved residue 3: it marked the two governing tests and re-derived
the ini default from the tree that marking produced.

### What changed

`fused-memory/tests/test_check_bare_magicmock_config.py` binds
`@pytest.mark.timeout(MAGICMOCK_REPO_SCAN_TEST_TIMEOUT)` on its two repo-wide
scan classes, `TestAllScannedTestDirsClean` and
`TestWallClockDeadlineBaselineIntegrity`. The module-local constant
`MAGICMOCK_REPO_SCAN_TEST_TIMEOUT = 540` is ceil60(61.52 x 8 = 492.16). It is
sized from that module's own anchor and named for it, so it does not read as
interchangeable with orchestrator's `WHOLE_TREE_SCAN_TEST_TIMEOUT`, which is
derived from a different anchor (51.87s).

The mark is bound per class, not module-wide. The rest of the module is ~170
fast unit tests of `find_violations`. They stay on the ini default locally and
on verify's CLI 300, so a hang among them still surfaces at the default rather
than at 540.

A runtime test in the same module guards both halves:
`test_only_the_repo_wide_scans_run_under_their_own_ceiling`. It reads
`get_closest_marker('timeout')` on the scan classes' collected items, which is
what pytest-timeout itself reads. Each item must clear max(61.52 x 8, the ini
default). The module's other tests must not resolve a mark above the ini
default.

### The arithmetic

The derivation needed no re-measurement. With the two scans marked, the worst
unmarked figure in the corpus is 45.48s
(`orchestrator/tests/test_hard_v2_fixture_pool.py`, root-bound):

    worst unmarked wall clock                       =  45.48s
    x UNDER_LOAD_HEADROOM_FACTOR (8)                = 363.84s
    round up to a multiple of 60                    = 420s
    max(_ABSOLUTE_FLOOR_SECONDS 420, 420)           = 420s

All eight configs, `CONTRIBUTING.md`'s mirror span and
`orchestrator/tests/_orch_helpers.py::PYPROJECT_DEFAULT_TIMEOUT` carry 420.

### Robustness, per member tree

Any remaining unmarked figure up to 52.5s still derives 420, since
52.5 x 8 = 420. The risk is an unmarked test measured only per-member that
would exceed 52.5s root-bound. So each member tree is bounded by its worst
per-member unmarked figure, excluding the marked scans, times 1.7. That is
the largest member-to-root inflation measured (see "THE FINDING THAT DECIDES
THE VALUE"). The root dirs need no inflation: they were measured root-bound
directly.

| tree | worst unmarked per-member, scans excluded | x 1.7 | margin to 52.5 |
|---|---|---|---|
| `orchestrator` | <= 27.13 call | <= 46.1 | >= 6.4 |
| `fused-memory` | 24.48 call (2026-10-09, below) | 41.6 | 10.9 |
| `shared` | 14.01 setup | 23.8 | 28.7 |
| `dashboard` | 6.03 call | 10.3 | 42.2 |
| `cockpit` | 4.85 call | 8.2 | 44.3 |
| `escalation` | 1.59 call | 2.7 | 49.8 |
| `sampler` | 0.66 call | 1.1 | 51.4 |
| root dirs | 25.27 setup, root-bound | 25.27 | 27.2 |

The binding row is `orchestrator`, with a margin of about 6s. Its 27.13 is the
governing test's own per-member figure. That test was measured root-bound
directly (45.48). The orchestrator tests below it were never root-bound
measured, and the corpus does not record them individually, so 27.13 is an
upper bound on them.

The `fused-memory` row needed a fresh measurement. The 2026-09-17 corpus
records only each suite's maximum, and in fused-memory that maximum was the
two scans now marked.

### Supplementary measurements (2026-10-09)

Both runs used HEAD `1a73dca22d`, `--timeout=0` and `-p no:cacheprovider`.

- **fused-memory, per-member.** Command:
  `cd fused-memory && env -u VIRTUAL_ENV uv run --project . pytest tests -q --durations=80`.
  `-n auto` resolved to 32 workers. The run went from 06:30:42Z to 06:40:50Z,
  with 1-minute loadavg 146.38 -> 60.54. Result: 27628 passed, 12 skipped,
  4 xfailed in 595.72s.
  - The two scans took 42.08 and 39.31 call (the corpus recorded 41.76 and
    42.63), so contention was comparable.
  - Worst unmarked otherwise: 24.48 call,
    `tests/test_bake_off_fetch_cache.py::TestDumpFetchesFlag::test_a_dumping_run_writes_the_cache_and_the_identical_report`.
  - Next: 22.12 call,
    `tests/test_bake_off_storage_shape.py::TestRunBakeOffWiring::test_it_never_attaches_to_the_shared_durable_write_queue`.
  - Then 18.40 call for `TestFusedMemoryTestsDirectoryClean`, a one-package
    sweep that the per-class mark leaves unmarked.
  - Marked status was read with `get_closest_marker('timeout')` at collection,
    not by grep.
- **The governing test, re-measured.**
  `orchestrator/tests/test_hard_v2_fixture_pool.py::TestMintedPool::test_reference_unavailable_only_when_no_landing_merge_exists`:
  - Root-bound, serial: 33.87 call, at loadavg 99 -> 97.
  - Per-member (`-n auto`): 42.84 call, at loadavg 182 -> 154.

  Both are below the 45.48 anchor, so the worst-run rule leaves the anchor,
  and 420, unchanged. Mind the root-bound setup. A single target under
  `orchestrator/tests/` resolves orchestrator's own inifile, so a root-bound
  run of it needs `-c pyproject.toml --rootdir=.` from the repo root. The
  2026-09-17 root-bound row reached the root inifile because its targets
  spanned two member trees.
- **This task's own orchestrator verify** (`-n 8`, loadavg 156 -> 64, junit
  per-test totals) agrees. The governing test took 35.79 total. The next-worst
  unmarked test took 18.08 total:
  `test_session_registry.py::TestStdlibOnlySelfContainment::test_forbidden_import_is_rejected`.

### What did NOT move

- `WHOLE_TREE_SCAN_TEST_TIMEOUT` and `HEAVY_BARRIER_TEST_TIMEOUT` stay 540. The
  never-narrow rule requires only `>=` the ini default, and 540 >= 420. Neither
  is forced by the ini default any longer.
- The other nine fused-memory glob-based guard modules are not given the
  repo-scan mark. Each sweeps one package rather than all seven `tests/`
  directories. In the 2026-10-09 run the slowest of them was
  `test_store_mutation_preflight_contract.py` at 17.91 call, and its sweeps
  already carry their own 300s mark. The other eight each fell below 4.87s,
  that run's top-80 cut-off.
- Under verify, the two marked scan classes run at 540 instead of the CLI's
  300, because a mark overrides the CLI `--timeout`. The rest of the module
  keeps the CLI's 300.

### Observed, not acted on

**RESOLVED by task 6556 — see the addendum.**

In this task's own orchestrator verify, marked members of the whole-tree-scan
family took up to 131.93s per-test total:
`test_steward_scaffolding_guards.py::TestAbsoluteTmpProjectRootLiteralsAreCensused::test_every_absolute_tmp_project_root_literal_is_adjudicated`,
at `-n 8` and loadavg 156 -> 64. That is 2.5x the 51.87s anchor under
`_ABSOLUTE_FLOOR_SECONDS`. Under this rule it would derive a family ceiling
above 540. Re-anchoring that family is outside this task and is filed as a
follow-up.

## Re-anchoring addendum (task 6556, 2026-10-13; archive sweep 2026-10-15)

Task 6556 resolved "Observed, not acted on" above. It made the steward censuses
cheaper, re-measured the whole-tree-scan family under verify-shaped load, and
re-anchored the family floor and ceiling. It also drops the floor term from the
ini derivation rule.

### Method

Base `feede8b627`. Measurements ran on `07c267b970`, the commit that streams the
steward censuses. Two full orchestrator suites, run one after the other, never
concurrently, from the worktree root:

```
env -u VIRTUAL_ENV uv run --directory orchestrator pytest tests/ -n 8 --tb=short -q \
  --timeout=0 --durations=0 -p no:cacheprovider --junitxml=<run>.junit.xml
```

`-n 8` is verify's worker count. `--timeout=0` lifts the CLI cap but not the
module marks, so family members still ran under their 540 mark, as in tasks 5442
and 5572.

| run | started (UTC) | wall | 1-min loadavg, before -> after | result |
|---|---|---|---|---|
| 1 | 2026-10-13T06:46:01Z | 1223.0s | 174.06 -> 289.55 | 4 failed, 25073 passed, 18 skipped, 1 error in 1209.02s |
| 2 | 2026-10-13T07:08:11Z | 785.8s | 482.11 -> 128.33 | 4 failed, 25073 passed, 18 skipped, 1 error in 776.97s |

None of the failures or the error involve this family:
- Each of the four failures reads the effective per-test timeout, which
  `--timeout=0` makes 0.0s: `test_lane_lock_leak_guard.py` (two tests),
  `test_offline_lane_integration.py` and `test_offline_lane_infra_integration.py`.
- The error is `test_reopen_sticks_e2e.py` failing to import `graphiti_core`
  in that worktree's venv.

After the runs, the branch was rebased onto `f2f0247569`:
- no family member's scan code changed; the one change in a family module was
  an allowlist entry in `test_steward_scaffolding_guards.py`;
- `orchestrator/tests` grew from 708 to 728 files and from 28.32 to 28.57 MB
  (+0.9%), well inside the margin below.

### Archive sweep

Why this section exists: the first draft of this addendum kept only task 5581's
73.47s and the two fresh runs above. The verify-log archive held 58
marked-family per-test totals above 73.47: 34 retired steward-census figures
(see "Retired figures") and 24 on current code.

- Corpus: `data/verify-logs/*/attempt-*.orchestrator.junit-*.xml.gz` in the main
  checkout. 361 junits, timestamps 2026-10-07T04:09:16Z to 2026-10-14T23:14:29Z,
  read with gzip and `xml.etree`. Swept 2026-10-15 by an ad-hoc script, not
  committed.
- Population: every `orchestrator/tests/test_*.py` carrying
  `pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)`, i.e. the 21 below, not
  only the 19 the detector finds. The two the detector misses are the slowest
  member and the source of the previous anchor.
- A `<testcase>` belongs to the family when a dot-separated part of its
  `classname` names a member module. Names may carry an `@<xdist_group>` suffix.
- Quantity: junit `time`, the per-test total (setup + call + teardown) that a
  timeout mark bounds. The archive holds no phase split, because verify passes
  no `--durations`. The fresh runs show that the ratchet's figure is
  module-fixture setup (`live_measurement`): 62.93 total = 62.93 setup.
- Exclusion, per figure and never by date: a figure is dropped only if the code
  it measured has since been replaced by a change that cuts the work. Today
  that covers only the three steward census tests on retained-tree code.

### Per-module worst, archive

Sorted by worst. "(retired)" marks a steward-census figure on retained-tree
code.

| module | worst total | run (task / junit) | 2nd | 3rd |
|---|---|---|---|---|
| `test_merge_lane_ratchet.py` | 148.65 | 3165 / 20261008T104728 | 121.07 (3814 / 20261009T203947) | 110.77 (6626 / 20261014T231429) |
| `test_steward_scaffolding_guards.py` | 131.93 (retired) | 5581 / 20261009T051656 | 131.56 (retired) (5581 / 20261009T051656) | 117.71 (retired) (5581 / 20261009T051656) |
| `test_merge_lane_alias_names.py` | 83.96 | 6687 / 20261010T233955 | 74.89 (4618 / 20261009T173600) | 68.20 (6733 / 20261011T235934) |
| `test_mcp_post_transport.py` | 78.76 | 3814 / 20261009T203947 | 71.83 (4621 / 20261010T193949) | 63.66 (3310 / 20261012T015357) |
| `test_timeout_marker_inversion_guard.py` | 74.56 | 5572 / 20261008T203002 | 73.47 (5581 / 20261009T051656) | 72.06 (5581 / 20261009T051656) |
| `test_marker_registration_drift.py` | 70.18 | 6713 / 20261014T112832 | 56.73 (5698 / 20261011T110634) | 55.15 (5628 / 20261013T143723) |
| `test_event_loop_antipattern_guard.py` | 66.14 | 5954 / 20261014T021639 | 47.80 (6157 / 20261008T012155) | 46.25 (5692 / 20261010T120944) |
| `test_cited_test_class_drift.py` | 65.17 | 5928 / 20261013T175509 | 63.58 (4830 / 20261007T222310) | 62.46 (3814 / 20261009T203947) |
| `test_scheduler_hold_history.py` | 51.05 | 4580 / 20261008T194056 | 41.02 (3910 / 20261009T164653) | 27.85 (5538 / 20261008T000757) |
| `test_whole_tree_scan_timeout_guard.py` | 49.67 | 5916 / 20261013T192844 | 49.38 (3139 / 20261008T121124) | 47.01 (4843 / 20261007T070012) |
| `test_local_repo_seeder_guard.py` | 44.26 | 5698 / 20261011T110634 | 42.99 (5692 / 20261010T123711) | 39.56 (5698 / 20261011T110634) |
| `test_info_l0_mechanical_roles.py` | 41.73 | 5954 / 20261014T021639 | 41.25 (6476 / 20261014T191044) | 40.14 (6476 / 20261014T191044) |
| `test_archive_sole_locator_gate.py` | 38.31 | 5628 / 20261013T143723 | 33.67 (3814 / 20261009T203947) | 33.39 (6626 / 20261014T231429) |
| `test_lock_release_single_writer_guard.py` | 24.53 | 6687 / 20261010T233955 | 22.06 (6733 / 20261011T184716) | 18.90 (5628 / 20261013T143723) |
| `test_prune_chokepoint_guard.py` | 21.48 | 5538 / 20261008T000757 | 12.30 (4580 / 20261008T194056) | 10.87 (3389 / 20261014T050236) |
| `test_raw_semaphore_access_guard.py` | 17.78 | 5311 / 20261011T051941 | 15.78 (3389 / 20261014T225507) | 11.88 (4826 / 20261007T082947) |
| `test_killpg_frozen_pgid_guard.py` | 16.59 | 3910 / 20261009T164653 | 13.17 (5698 / 20261011T110634) | 12.45 (5191 / 20261014T123756) |
| `test_lane_lifecycle_gitops.py` | 7.47 | 5402 / 20261010T082538 | 7.08 (5402 / 20261010T082538) | 6.21 (5402 / 20261010T082538) |
| `test_eval_boundary_suite.py` | 6.89 | 5730 / 20261009T182329 | 6.25 (3310 / 20261007T151108) | 5.66 (3226 / 20261011T143448) |
| `test_merge_worker_retired.py` | 6.67 | 6734 / 20261012T163619 | 5.12 (6667 / 20261013T205049) | 2.36 (6479 / 20261008T024751) |
| `test_workflow_factory.py` | 4.40 | 6596 / 20261010T060622 | 3.54 (3139 / 20261008T121124) | 3.39 (4843 / 20261014T015157) |

- The steward module's worst current-code figure is 15.08
  (`TestNoInlineSandboxedProjectRootAsserts::test_no_module_reimplements_the_block`,
  6556 / 20261014T223243). That is this task's own verify, the only archived
  run of the streamed code.
- 20 of the 24 current-code rows counted above are
  `test_merge_lane_ratchet.py::TestLanePatchTargets::test_real_tree_union_anchor`,
  spread 74.00-148.65 across 20 runs.
- No row in the archive exceeds 148.65.

### Per-member worst, fresh runs

The family is 21 modules:
- the 19 that `test_whole_tree_scan_timeout_guard.py::_scans_whole_tree_py`
  finds;
- `test_merge_lane_ratchet.py` and `test_merge_lane_alias_names.py`, which carry
  the mark although the detector does not find them.

Each cell is the module's worst junit per-test total in that run, with that
test's phases from `--durations=0`.

| module | run 1 total (setup / call / teardown) | run 2 total (setup / call / teardown) |
|---|---|---|
| `test_merge_lane_ratchet.py` | 62.93 (62.93 / 0.00 / 0.00) | 54.47 (54.47 / 0.00 / 0.00) |
| `test_timeout_marker_inversion_guard.py` | 41.46 (0.01 / 41.45 / 0.00) | 43.30 (0.01 / 43.28 / 0.01) |
| `test_cited_test_class_drift.py` | 36.89 (36.89 / 0.00 / 0.00) | 17.20 (17.19 / 0.00 / 0.00) |
| `test_steward_scaffolding_guards.py` | 34.30 (0.04 / 34.26 / 0.00) | 36.71 (0.02 / 36.69 / 0.00) |
| `test_merge_lane_alias_names.py` | 32.93 (0.03 / 32.90 / 0.00) | 23.77 (0.01 / 23.77 / 0.00) |
| `test_event_loop_antipattern_guard.py` | 31.96 (0.01 / 31.94 / 0.00) | 13.89 (0.04 / 13.85 / 0.00) |
| `test_whole_tree_scan_timeout_guard.py` | 30.49 (0.01 / 30.48 / 0.00) | 24.22 (0.01 / 24.20 / 0.00) |
| `test_mcp_post_transport.py` | 26.01 (0.03 / 25.98 / 0.00) | 17.81 (0.09 / 17.72 / 0.00) |
| `test_marker_registration_drift.py` | 21.95 (21.94 / 0.00 / 0.00) | 15.37 (15.37 / 0.00 / 0.00) |
| `test_archive_sole_locator_gate.py` | 21.25 (0.00 / 21.24 / 0.00) | 14.05 (0.00 / 14.04 / 0.00) |
| `test_raw_semaphore_access_guard.py` | 4.74 (0.01 / 4.73 / 0.00) | 15.95 (0.01 / 15.93 / 0.00) |
| `test_local_repo_seeder_guard.py` | 14.05 (14.05 / 0.00 / 0.00) | 11.85 (11.85 / 0.00 / 0.00) |
| `test_info_l0_mechanical_roles.py` | 9.76 (9.76 / 0.00 / 0.00) | 6.71 (6.71 / 0.00 / 0.00) |
| `test_prune_chokepoint_guard.py` | 8.34 (0.03 / 8.31 / 0.00) | 6.62 (0.01 / 6.60 / 0.00) |
| `test_scheduler_hold_history.py` | 7.15 (0.01 / 7.14 / 0.00) | 7.61 (0.02 / 7.58 / 0.00) |
| `test_lock_release_single_writer_guard.py` | 7.53 (0.03 / 7.50 / 0.00) | 4.39 (0.02 / 4.38 / 0.00) |
| `test_killpg_frozen_pgid_guard.py` | 4.28 (0.01 / 4.27 / 0.00) | 2.70 (0.01 / 2.69 / 0.00) |
| `test_lane_lifecycle_gitops.py` | 1.78 (0.39 / 1.37 / 0.02) | 0.59 (0.10 / 0.49 / 0.00) |
| `test_eval_boundary_suite.py` | 1.12 (0.01 / 1.11 / 0.00) | 0.94 (0.02 / 0.92 / 0.00) |
| `test_workflow_factory.py` | 0.93 (0.01 / 0.91 / 0.00) | 0.41 (0.01 / 0.39 / 0.01) |
| `test_merge_worker_retired.py` | 0.87 (0.08 / 0.76 / 0.04) | 0.10 (0.01 / 0.09 / 0.00) |

The three steward census tests measured:
- run 1: 34.30, 32.61 and 24.40 per-test total;
- run 2: 28.54, 36.71 and 19.76.

### The steward censuses, streamed

`test_steward_scaffolding_guards.py::_scan_tests_tree` was a `functools.cache`
that retained every parsed `ast.Module` for the rest of the worker's session.
Under `--dist loadgroup` the three census tests land on different workers, so
each paid the retained parse plus its own detector anyway.

They now stream: `_census_tree(root, detector)` parses one file, runs one
detector, and drops the tree before the next file. `_tests_tree_census`
memoises the result per detector per process.

The A/B ran in fresh processes over 708 modules. It timed the tmp-literal
census: old `_tmp_literal_census_by_module()` at `feede8b627`, new
`_tests_tree_census(_absolute_tmp_project_root_literals)`.

| order | old | new | new/old | 1-min loadavg around the pair |
|---|---|---|---|---|
| old, new | 23.73s | 10.05s | 0.42 | 50 -> 54 |
| old, new | 28.31s | 16.73s | 0.59 | 61 -> 70 |
| old, new | 32.90s | 23.37s | 0.71 | 76 -> 92 |
| new, old | 63.55s | 19.70s | 0.31 | 132 -> 144 |
| new, old | 36.87s | 15.30s | 0.41 | 145 -> 99 |
| new, old | 42.39s | 16.40s | 0.39 | 100 -> 102 |

- Max RSS: 810-812 MB old, 128-131 MB new.
- Load rose through the old-first pairs, which handicaps the second-run "new"
  side. The new-first pairs balance that. The median ratio is 0.41.
- The architect's prototype A/B, at loadavg 86-160, agrees: old 22.52-23.66s,
  per-detector streaming 11.14-14.80s.
- Retention more than doubled the parse and held ~800 MB per worker.
  Per-detector streaming roughly halves the per-test wall clock.
- One shared streaming pass for all three detectors bought almost nothing per
  test (prototype: 19.74-22.73s), so each census keeps its own pass.

### Retired figures

Every archived figure for these three tests in `test_steward_scaffolding_guards.py`
retires:
- `TestAbsoluteTmpProjectRootLiteralsAreCensused::test_every_absolute_tmp_project_root_literal_is_adjudicated`,
  worst 131.93;
- `TestNoInlineSandboxedProjectRootAsserts::test_no_module_reimplements_the_block`,
  worst 131.56;
- `TestStewardConstructionSitesAreCensused::test_every_steward_construction_site_is_sanctioned`,
  worst 117.71.

All three worsts come from task 5581's 2026-10-09 verify, and these tests
account for 34 of the 58 rows counted under "Archive sweep". Every archived
figure of theirs measured the retained-tree code, because the streaming that
replaced it exists only on this branch. The one exception is this task's own
verify (2026-10-14), which ran the streamed code and is kept: 15.08 / 12.19 /
10.99. The worst-run rule exists to cover run-to-run spread on
byte-identical input. It does not keep a figure alive for code that no longer
exists.

The retirement does not move the value: 131.93 < 148.65.

Three cross-checks:

1. **Scaled by the A/B ratio.** At the median 0.41 the retired figures map to
   ~54s, at the prototype's ~0.5 to ~66s, and at the single worst pair's 0.71
   (the most load-handicapped) to ~94s. So the retirement rests on the rule,
   not on this scaling alone.
2. **The same old code, re-verified.** Task 5581's re-verify on 2026-10-13
   (`-n 8`, loadavg 398 -> 54, junit timestamp 2026-10-13T00:52Z) put the three
   tests at 36.86 / 34.85 / 7.81. 131.93 was an outlier even for the code it
   measured.
3. **The streamed code, measured directly.** It reached at most 36.71s per test
   across both fresh runs, at 1-minute loadavg up to 482. Under this task's own
   verify (`-n 8`, loadavg 53 -> 44) it reached 15.08s.

### The anchor is current code

The anchor run is task 3165's verify:
`data/verify-logs/3165/attempt-1.orchestrator.junit-20261008T104728_357006Z.xml.gz`,
started 2026-10-08T10:25:22Z, 1326s, `-n 8`, loadavg1 64.16 -> 78.63, rc 0.
Its summary's lint and type commands touched only
`orchestrator/src/orchestrator/harness.py` and
`orchestrator/tests/test_harness_store_identity_wiring.py`, so task 3165 did
not touch the ratchet's code path.

Commits to that code path since 2026-10-08, per file:
- `orchestrator/tests/test_merge_lane_ratchet.py`: none. Last changed
  2026-10-06 (`056ce0207e`, task 6394).
- `orchestrator/tests/_merge_lane_ratchet_fixtures.py`: none. Last changed
  2026-09-22.
- `orchestrator/tests/_git_fixtures.py`: none. Last changed 2026-09-30.
- `scripts/merge_lane_metrics.py`:
  - `03f7657a3a` (task 6758) adds one `import _checkout as _checkout` line;
  - `071b84b48f` (task 5736) is docstring-only.
- `scripts/source_measures.py`: `f57054af34` and `123d7c05e6` (task 6921).
  - They add a single-package layout to member resolution and one
    pseudo-collision check.
  - They also add a `_require_disjoint_members` pass, which is more work, not
    less.
  - Both diffs were read, and neither touches the per-file
    read/parse/complexipy path.

The swept tree has only grown since. Main as of the run's start
(`56feb97137`) tracked 2508 `.py` files (99.58 MB), against 2784 (103.28 MB)
at this addendum's HEAD.

### The arithmetic

    anchor = worst archive or fresh per-test total, current code  = 148.65s
             (test_merge_lane_ratchet.py::TestLanePatchTargets::test_real_tree_union_anchor,
              task 3165 verify, 2026-10-08, -n 8, loadavg 64 -> 79)
    x UNDER_LOAD_HEADROOM_FACTOR (8)                              = 1189.2s
    round up to a multiple of 60                                  = 1200s -> _ABSOLUTE_FLOOR_SECONDS
    WHOLE_TREE_SCAN_TEST_TIMEOUT                                  = 1200 (a literal)

`test_timeout_marker_inversion_guard.py::_SANCTIONED_TIMEOUT_NAMES` mirrors the
constant and moved to 1200.0.

### Collisions checked

- **Inversion band** (`DELIBERATE_TIGHT_BOUND_CEILING` 60,
  `VERIFY_CLI_PER_TEST_TIMEOUT` 300): 1200 >= 300, so the family loosens under
  both. Pinned by
  `test_timeout_marker_inversion_guard.py::test_no_timeout_marker_sits_in_the_inversion_band`.
- **Other sanctioned ceilings.** Nothing orders this constant against
  `PYTEST_TIMEOUT` (960), `HEAVY_BARRIER_TEST_TIMEOUT` (540),
  `DEEP_LANDING_SCENE_TEST_TIMEOUT` (1080) or `DEEP_GATE_SCENE_TEST_TIMEOUT`
  (1260). Every `WHOLE_TREE_SCAN_TEST_TIMEOUT` comparison in the tree is `>=`
  against the floor or the ini default, or `<` against a synthetic 30s mark. At
  1200 the family is the second-largest sanctioned per-test ceiling, after
  `DEEP_GATE_SCENE_TEST_TIMEOUT`.
- **`faulthandler_timeout`** (240, `orchestrator/pyproject.toml`) stays below
  `VERIFY_CLI_PER_TEST_TIMEOUT`, pinned by
  `test_whole_tree_scan_timeout_guard.py::TestTimeoutConstants::test_a_hung_test_dumps_its_stacks_before_any_kill_can_reach_it`.
  It still fires first.
- **`verify_command_timeout_secs`** (7200, `orchestrator/orchestrator.yaml`): one
  hung family item consumes at most 1200 of it.
- **The ini default** (420) is unaffected, because the rule change below
  decouples it from the family floor.

The cost, stated plainly: a genuinely hung family item now burns up to 20
minutes before the kill. Its stacks still reach the verify log at
`faulthandler_timeout`.

That cost is one member's. The anchor is the ratchet's `live_measurement`
fixture, a whole-repo complexity measurement and not an AST sweep of the tests
tree, yet it sets the ceiling for all 21 modules. Without it the family's worst
is `test_merge_lane_alias_names.py` at 83.96, which derives 720. Giving the
ratchet its own constant needs an edit to `test_merge_lane_ratchet.py`, which is
outside this task's scope. Task 6986 owns that split, or cutting the fixture
instead.

### What did NOT move

- The ini default stays **420**, in all eight configs.
- `HEAVY_BARRIER_TEST_TIMEOUT` stays 540, still >= 420.
- fused-memory's `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT` stays 540, on its own
  61.52s anchor.

### Rule change: the ini derivation drops the family floor

The rule at the top of this file becomes:

    derived = round_up_to_multiple_of_60(worst_unmarked_wall_clock * 8)

The `_ABSOLUTE_FLOOR_SECONDS` term is gone because it imported the cost of the
MARKED whole-tree-scan family into a default that this file defines over
UNMARKED tests ("Marked tests are excluded from the governing set by design").
Kept, it would have raised the ini default 420 -> 1200 for ~16000 tests with no
unmarked evidence. Through the never-narrow rule it would also have forced
`HEAVY_BARRIER_TEST_TIMEOUT` and `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT` to 1200.

The never-narrow intent the term served is still met: the worst-run rule never
discards an older unmarked figure. `shared/pyproject.toml` no longer says the
default is floored at the family floor. Nothing mechanical read that coupling:
`tests/scripts/test_pytest_per_test_timeout_policy.py` does not reference the
floor.

## Code-home addendum (task 10940, 2026-11-22)

No value moved. The three anchors this file derives now have one code home,
`shared/src/shared/testing_ceiling_anchors.py`:

- `WHOLE_TREE_FAMILY_MEASURED_WORST_SECS` (148.65), which was
  `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_MEASURED_UNDER_LOAD_WORST_CASE`;
- `MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS` (61.52) and
  `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT` (540), which were literals in
  `fused-memory/tests/test_check_bare_magicmock_config.py`;
- `INI_DEFAULT_MEASURED_WORST_SECS` (45.48), which was prose in
  `shared/pyproject.toml`.

The guard tests import them from there. `registered_anchors()` pairs each with
its ceiling and the population that ceiling bounds, decided by each test's
closest timeout mark. `scripts/timeout_headroom_selfcheck.py` re-measures every
registered anchor nightly against the archived verify junits and files a
breach as an escalation. Re-anchoring an anchor is an edit to that module and
an addendum here.

## Task 9396 addendum (2026-12-05): membership and ceiling split, re-anchored

Membership of the whole-tree guard family and the per-test ceiling are now two
axes:

- A module enrols with a module-level `pytest.mark.whole_tree_guard`
  (`shared/src/shared/whole_tree_guard_family.py`).
- The sweep ceiling `WHOLE_TREE_SCAN_TEST_TIMEOUT` moved to
  `shared/src/shared/testing_ceiling_anchors.py`, as anchor `whole_tree_scan`.
  Modules carry it by need.

### Window

- Archived runs stamped at or after task 11079's merge (2026-12-05T04:03:40Z):
  85, fewer than 100.
- So the window widened to task 10939's merge (2026-11-30T00:12:24Z): 1117
  runs.
- Remote (laptop) timings rows: 0 in both windows, so no ceiling was lowered.
- Read with `scripts/verify_log_junits.py::read_runs` at a 5 s floor.

### Partition (583 members, plus the new builder)

SWEEP has 132 modules and keeps the sweep ceiling:

- 124 `RepoWideSignal.TREE_WALK` members, one of them orchestrator's private
  sweeper `test_cited_test_class_drift.py`;
- `test_merge_lane_ratchet.py`;
- 7 helper-hidden sweepers, confirmed by reading:
  - `test_merge_gate_history_leg.py`
  - `test_quality_metrics_snapshot.py`
  - fused-memory `test_repo_wide_guard_family.py` and
    `test_timeout_marker_inversion_guard.py`
  - `scripts/tests/test_timeout_headroom_selfcheck.py` and
    `test_exception_register.py`
  - `test_systemd_restart_backoff.py`

The new `orchestrator/tests/test_tree_pass_build.py` also carries the ceiling.
It is the one item billed the shared tree pass.

DEFAULT has 451 modules, which returned to the ordinary default (300 s under
verify's CLI, 420 s ini):

- 25 orchestrator shared-pass consumers;
- 426 others, including `test_replay_overreach_extraction` (task 9582);
- `test_check_bare_magicmock_config`, whose scan classes keep
  `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT`.

The four `test_repo_wide_guard_family.py` modules outside fused-memory
measured under 37.5 s (300 / 8), so they are DEFAULT.

### Middle group (DEFAULT, window worst above 120 s)

| module | worst, from 10939 | worst, from 11079 | handling |
|---|---|---|---|
| `test_review_all_program_fixture_walk` | 148.65 s (task 8398) | 125.44 s | design decision; bounded by its own WALK_TIMEOUT_SECS = 240 |
| `test_archive_sole_locator_gate` | 121.76 s | | the shared-pass row; the cost moved to the builder |
| `test_worker_id_fixture` | 202.15 s | 16.91 s | a nested-pytest tail that 11079 removed |

`test_deploy_clock_redirect` (154.29 s, under 5 s after 11079) is
TREE_WALK-detected, so it is SWEEP, not middle-group.

### Anchors

`WHOLE_TREE_SCAN_MEASURED_WORST_SECS = 121.76`:

- The row is the shared-pass row, `test_archive_sole_locator_gate`, run
  deploy-memory-metadata-census-20261205T050159Z attempt-1, local.
- test_deploy_clock_redirect's 154.29 s retired with the code 11079 replaced.
- `required_ceiling_secs` = 1020, so the ceiling stays at 1200: without
  remote rows it may not fall.
- The orchestrator floor `_ABSOLUTE_FLOOR_SECONDS` = 1020.

`MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS = 184.34`:

- Row: task 5254 attempt-1, 2026-11-29T20:17Z, local.
- The row predates the window by four hours, but it ran the scan's current
  code: the scan runs no nested pytest, and no change since task 8254's
  scan-once change is known to alter its cost. A ceiling may rise on local
  evidence alone, so the row stands. The window alone gave 179.54 s (task
  12754 attempt-1, 2026-12-04).
- Task 8254's scan-once change (merged 2026-11-23) retired the 222.11 s row
  of 2026-11-21 (task 8254 attempt-3). That change made
  `fused-memory/scripts/check_bare_magicmock_config.py::scan_tree` walk each
  file once, where the repo-wide scan had walked it twice. That row's nightly
  finding is the one converted into this task.
- `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT` rises 540 -> 1500 (184.34 x 8 =
  1474.72).

### What the nightly self-check reports after this merge

Measured on 2026-12-05 with this task's code:

- Command: `--dry-run` over the archive as it then stood.
- Archive: 2032 runs, oldest junit 2026-11-25, no remote rows.
- Each row is judged at its run's own tree where the archive records one,
  else at HEAD.

`bare_magicmock_repo_scan` (1500 s): no breach.

`ini_default` (420 s): breach. Its slot,
`timeout-headroom:per_test_headroom:ini_default:420`, already holds a record,
so nothing is filed.

`whole_tree_scan` (1200 s, admissible 150 s) has 13 breaching rows.

- The anchor was renamed from `whole_tree_family`. So its slot,
  `timeout-headroom:per_test_headroom:whole_tree_scan:1200`, holds no record,
  and the first nightly after the merge files it.
- The finding names only the worst row.
- 12 rows are nested-pytest tails on code that task 11079 replaced, all from
  before 11079's merge:
  - test_worker_id_fixture, 302.90 s (task 11543, 2026-11-25), the worst row;
  - test_deploy_clock_redirect, 300.47 s down to 154.29 s.
  They are retired, and they age out of the archive.
- 1 row is not retired: `test_archive_sole_locator_gate`, the shared-pass
  row, 193.54 s (task 7056 attempt-1, 2026-11-29T22:29Z, tip tree).
  - It ran the pass code that runs today: no commit has touched
    `orchestrator/tests/_tree_scan.py` or `_tree_pass_workers.py` since
    2026-11-19.
  - Only the window excluded it.
  - By the rule applied to `MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS` above,
    it needs `required_ceiling_secs(193.54)` = 1560.

Disposition of the whole_tree_scan filing: it cannot be dismissed as retired
rows. Dismissing it would also silence the 193.54 s row, because a slot never
re-files until its ceiling changes. So no note was filed to pre-empt it.

Re-anchoring at 1560 would move three things:
- `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`
  (1020 -> 1560);
- the tests/scripts floor (2300 against a budget of 2000);
- the tests/repo_guards floor (1900 against a budget of 1500).

That waits on a ruling: esc-9396-5.

### Leg W

Read by `scripts/timeout_headroom_selfcheck.py --dry-run` on 2026-12-05.

| leg | W | source | budget | held ceiling | floor |
|---|---|---|---|---|---|
| fused-memory | 1695.08 -> 2363.17 | task 11882 attempt-1, task role | 4500 -> 4700 (= min_budget) | 1500 | 3900 |
| tests/repo_guards | 258.77 -> 279.85 | task 9158 attempt-2, verbatim command | 1500 | 1200 | 1500 |
| merge-gate-history | 520.95 | one hand run, 2026-12-05T14:43Z, loadavg 261.72, rc 0 | root 7200 | 1500 | 2100 |
| `__fallback__` | 7033.84 | task 10419 attempt-1 | 7200 | 1500 | 8600 |

- The `__fallback__` floor is 7400 even at the 300 s CLI default. Ruling D17
  (CENSUS_FLOOR_REFUSAL_CEILING) forbids a raise past 7200, so the leg is the
  governed exception `LEGS_SHORT_OF_THEIR_CEILING`: esc-9396-1, owned by
  tkt_0RXSG40HJ0DKZ94VRMXSKXQ4TQ.
- Orchestrator, shared, scripts and tests/scripts already meet their floors.

## Task 12918 addendum (2026-12-06): retired rows become data; whole_tree_scan re-anchored

### The filing

`esc-timeout-headroom:per_test_headroom:whole_tree_scan:1200-1` asked for
2460 s:

- Its worst row was `test_deploy_clock_redirect`, 300.467 s FAILED, task 10370
  attempt-1, tree 6365124918.
- At that tree the test ran its nested pytest under
  `subprocess.run(..., timeout=300)`, so the figure is that inner timeout
  firing. Task 11079 (merged 2026-12-05T04:03:40Z) replaced that code; the
  test now runs in under 5 s.
- Its junit had been pruned from the archive by the time the task was
  planned.
- So the 2460 s re-size was rejected.

### Breaching rows at planning

Every `whole_tree_scan` member row above 150 s, measured 2026-12-06 over the
archive as it then stood (2040 runs at planning, 2043 at the final dry run;
oldest junit 2026-11-26T00:57Z, no remote rows):

| seconds | module | task | stamp | status |
|---|---|---|---|---|
| 259.18 | `test_deploy_clock_redirect` | 10370 | 2026-11-26 | retired (11079) |
| 222.93 | `test_deploy_clock_redirect` | 11770 | 2026-11-27 | retired (11079) |
| 214.71 | `test_deploy_clock_redirect` | 7365 | 2026-11-28 | retired (11079) |
| 208.21 | `test_deploy_clock_redirect` | 11989 | 2026-11-27 | retired (11079) |
| 202.15 | `test_worker_id_fixture` | 9158 | 2026-12-01 | retired (11079) |
| 193.54 | `test_archive_sole_locator_gate@whole_tree_pass` | 7056 | 2026-11-29T22:29Z | current |
| 181.99 | `test_deploy_clock_redirect` | 10370 | 2026-11-26 | retired (11079) |
| 173.39 | `test_deploy_clock_redirect` | 7048 | 2026-11-26 | retired (11079) |
| 159.85 | `test_worker_id_fixture` | 11998 | 2026-11-28 | retired (11079) |
| 154.29 | `test_deploy_clock_redirect` | 11929 | 2026-12-01 | retired (11079) |

### Why retirement became data

- The 1200 slot is consumed: a slot never re-files until its bound changes,
  so leaving the ceiling at 1200 would blind the nightly to every later sweep
  breach.
- A re-anchor alone at 1560 (admissible 195 s) would be re-filed at once in
  the 1560 slot against the retired 222.93/214.71/208.21/202.15 s rows, which
  stay in the archive until about 2026-12-11.
- This is the second instance. The first was magicmock's 222.11 s row,
  retired by task 8254 (above).
- `shared/src/shared/testing_ceiling_anchors.py::registered_retirements` now
  holds the rule. A `RetiredMeasurement(leg, junit_module, before,
  replaced_by)` covers a row of its verify leg whose junit classname is the
  module or a class in it, stamped strictly before `before`. Two entries:
  shared `tests.test_deploy_clock_redirect` and fused-memory
  `tests.test_worker_id_fixture`, both before 2026-12-05T04:03:40Z
  (task 11079).
- `scripts/timeout_headroom_selfcheck.py` lists a covered row under the
  anchor's `retired` and never judges it, like censored and timed-out rows.
- The key is the junit stamp, not commit ancestry: 1564 of 2043 runs carry no
  tree of their own and are read at HEAD, which always contains the
  replacing commit. A stale branch running the old code after the cutoff is
  still judged, which errs toward a false filing.
- Two cases err the other way, toward a silenced breach. The cover is the
  whole junit module, so a sibling test the replacing change never touched
  is retired with it if it ran before the cutoff (test_worker_id_fixture
  holds four unit tests besides the nested-pytest one). And the replacing
  task's own pre-merge verify measured the new code, but is stamped before
  the cutoff. Measured 2026-12-06 by a dry run over main's archive (2043
  runs): every row retired today is a nested-pytest test, 18 + 3 rows from
  the two deploy_clock teardown tests and 15 + 24 rows from
  `test_worker_id_survives_the_lanes_serial_confirm_rerun` (whole_tree_scan,
  then ini_default). So the archive holds no silenced breach. Whoever adds a
  retirement checks the same of the rows it covers.

### Anchors

- `WHOLE_TREE_SCAN_MEASURED_WORST_SECS` = 193.54: the shared-pass row, task
  7056 attempt-1, local, tip tree, 2026-11-29T22:29Z. It ran today's
  four-worker pass code (last perf change a62823b3ea, 2026-11-19).
- `required_ceiling_secs(193.54)` = 1560, so `WHOLE_TREE_SCAN_TEST_TIMEOUT`
  rises 1200 -> 1560.
- `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`
  rises 1020 -> 1560.
- This answers the question esc-9396-5/6 left open. With retired rows
  excluded by data rather than by a date window, the recorded worst is the
  worst row the nightly itself judges. The 10939-merge window is superseded
  for this anchor.

### Leg budgets at 1560

| leg | W | budget | floor at 1560 |
|---|---|---|---|
| shared | 1060.15 | 2300 -> 2700 | 2700 |
| tests/scripts | 735.04 | 2000 -> 2300 | 2300 |
| tests/repo_guards | 279.85 | 1500 -> 1900 | 1900 |
| fused-memory | 2363.17 | 4700 | 4000 |
| scripts | 1757.71 | 3500 | 3400 |
| orchestrator | 4626.17 | 7200 | 6200 |
| merge-gate-history | 520.95 | root 7200 | 2100 |
| `__fallback__` | 7033.84 | 7200 | 8600, excused under esc-9396-1 |

W is the recorded figure that
`tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`
reads. Every raise stays under the 7200 s D17 cap.

### What the nightly self-check reports after this merge

Measured 2026-12-06T02:21Z with this task's code over main's archive (2043
runs, 1564 read at HEAD, no remote rows). Main's yamls still held the old
budgets, so the three raised legs were re-judged by hand against this
branch's yamls.

- `whole_tree_scan` (1560 s, admissible 195 s): no breach. Worst judged row
  193.544 s, the shared-pass row. 36 rows are listed as retired: 21
  `test_deploy_clock_redirect`, 15 `test_worker_id_fixture`.
- `bare_magicmock_repo_scan` (1500 s): no breach, worst 184.337 s.
- `ini_default` (420 s): breach, worst 253.96 s (client-feed
  `test_cli_criteria_results`, task 11543). 24 `test_worker_id_fixture` rows
  are listed as retired. Its slot already holds
  `esc-timeout-headroom:per_test_headroom:ini_default:420-1`, so nothing is
  filed. Untouched here.
- Legs shared (W 455.53, needs 2100 of 2700), tests/scripts (728.77, 2300 of
  2300), tests/repo_guards (279.85, 1900 of 1900), scripts and fused-memory
  meet their floors.
- Orchestrator leg_budget: still a breach, untouched by this task. Archive W
  6535.26 s needs 8100 at 1560 (7800 at 1200), above the 7200 D17 cap. Its
  slot `timeout-headroom:leg_budget:orchestrator:7200` is unchanged and
  already holds `esc-timeout-headroom:leg_budget:orchestrator:7200-1`, so it
  is not re-filed.

## Task 13083 addendum (2026-12-07): the first remote rows re-anchor bare_magicmock_repo_scan

### The filing

`esc-timeout-headroom:per_test_headroom:bare_magicmock_repo_scan:1500-1`
asked for 2160 s. It is the nightly self-check's first judgement of remote
laptop rows for this anchor. Until now the anchor rested on local rows only
(184.34 s, task 5254; task 9396 addendum).

### The rows

Every remote row for
`TestAllScannedTestDirsClean::test_every_scanned_tests_directory_exits_zero@bare_magicmock_repo_scan`
in main's archive (`data/verify-logs/`), read first-hand from each
`*.remote-laptop.fused-memory.timings-*.json` on 2026-12-07. All passed. The
row bills the module-scoped `repo_test_scan` fixture (setup) to its first
consumer.

| seconds | run | stamp |
|---|---|---|
| 268.764 | preflight attempt-1 | 2026-12-06T14:20Z |
| 268.694 | preflight attempt-1 | 2026-12-06T22:30Z |
| 145.716 | task 5336 attempt-2 | 2026-12-07T01:41Z |
| 111.540 | task 5336 attempt-1 | 2026-12-07T02:10Z, landed after planning |
| 78.745 | task 5336 attempt-1 | 2026-12-07T01:09Z |

- The local worst is still 184.337 s (task 5254).
- Remote laptop legs now ship timings tables into the archive. Task 11211
  found none on 2026-11-25.
- The two preflight runs are full-fleet passes under load, eight hours apart,
  and agree to 0.07 s. So 268 s is the laptop's pace for this scan, not a
  one-off.

### Why no retirement

- The rows ran the scan's current code. Task 8254's scan-once change
  (2026-11-23) is the last change that affects the scan's cost.
- Task 11478 (2026-12-03) only added stale-row reporting. The local rows from
  before it (184.34 s) and after it (179.54 s, task 12754) agree.
- A retirement would silence a real measurement, which is what
  `registered_retirements` exists to avoid.

### Anchors

- `MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS` 184.34 -> 268.76: the
  2026-12-06T14:20Z preflight row, rounded to two decimals as the 184.34 and
  193.54 anchors were.
- `required_ceiling_secs(268.76)` = 2160 (the same for 268.764), so
  `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT` rises 1500 -> 2160. The admissible worst
  at 2160 is 270 s, above both preflight rows.
- The decision was to re-size, not to make the scan cheaper. The scan costs
  about 44-47 s of CPU, and 268.7 s is host inflation of that cost. Getting
  the laptop row back under 187.5 s (1500 / 8) would mean restructuring the
  shared `repo_test_scan` fixture that three scan classes read.

### Leg floors at 2160

Each leg's view as the gate derives it
(`tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`
helpers, run on this branch). W is the recorded figure the gate reads.

| leg | W | budget | held ceiling | floor at 2160 |
|---|---|---|---|---|
| fused-memory | 2363.17 | 4700 | whole_tree_scan 1560 -> bare_magicmock_repo_scan 2160 | 4600 (was 4000) |
| merge-gate-history | 520.95 | root 7200 | whole_tree_scan 1560 -> bare_magicmock_repo_scan 2160 | 2700 (was 2100) |
| `__fallback__` | 7033.84 | 7200 | whole_tree_scan 1560 -> bare_magicmock_repo_scan 2160 | 9200 (was 8600), still short, excused under esc-9396-1 |

No budget changes. The legs that hold only whole_tree_scan (orchestrator,
scripts, shared, tests/scripts, tests/repo_guards) are untouched.
`fused-memory/orchestrator.yaml` paragraph (2) no longer restates the ceiling
and its floor; it cites this change and defers the floor to the gate.

### The margin

- The anchor clears its own row by 1.24 s (270 against 268.764). Both
  preflight rows came from loaded full-fleet passes, so a slightly slower
  laptop pass is likely to re-file at 2220. That is expected and needs no
  budget change; only a row above 285 s also moves the fused-memory budget.
- fused-memory's 4700 covers ceilings up to 2280, a recorded worst of at most
  285 s.
- A worse remote row re-anchors to 2340 or more, and also raises that leg's
  budget (floor 4800 at 2340).
- The alternative to keep in mind is restructuring the shared
  `repo_test_scan` fixture.

### The sibling slot

`whole_tree_scan:1560` is a separate anchor with its own slot, filed for a
re-size by task 13082 (the filing asks 1560 -> 1800 on a laptop row of
222.102 s; pending at this writing). At 2160
bare_magicmock_repo_scan is the longest ceiling of every leg that holds it,
whether whole_tree_scan is 1560 or 1800, so the two changes do not interact.

### What the nightly self-check reports after this merge

Measured 2026-12-07T02:12:29Z by `scripts/timeout_headroom_selfcheck.py
--project-root /home/leo/src/dark-factory --dry-run --json`, run with this
branch's code (task 13083 worktree interpreter, `shared` imported from the
worktree) over main's archive: 2216 runs, 1721 read at HEAD, 495 at their own
tip; remote runs laptop 33, verify-trial 66. The leg budgets were read from
main's yamls, which this task does not change.

- `bare_magicmock_repo_scan` (2160 s, admissible 270 s): no breach, slot
  None. 220 member rows, none retired, censored or timed out. Worst by
  runner: local 184.337 s (task 5254 attempt-1), laptop 268.764 s (preflight
  attempt-1, 2026-12-06T14:20Z).
- fused-memory leg: holds `bare_magicmock_repo_scan` 2160, required budget
  4600 against 4700, ok. Archive W 2363.17 s (task 11882 attempt-1).
- Findings this task leaves as they were: `whole_tree_scan:1560` (required
  1800; worst the laptop row of 222.102 s, `tests.scripts.test_quality_metrics_snapshot`;
  task 13082), `ini_default:420` (required 2040) and the orchestrator
  `leg_budget:7200` (required 8100). Each slot is unchanged by this task.

## Task 13082 addendum (2026-12-07): whole_tree_scan re-anchored on its first remote row

### The filing

`esc-timeout-headroom:per_test_headroom:whole_tree_scan:1560-1` asked for
1800 s. Its row: 222.102 s, passed,
`tests.scripts.test_quality_metrics_snapshot::test_the_cluster_numbers_agree_with_the_ratchet`,
preflight attempt-1, remote laptop, scripts leg, 2026-12-06T14:20Z, read at
the head_fallback tree b4ea2392f5. Until now the recorded worst was a local
row (193.54 s, task 7056; task 12918 addendum).

### The rows

Every remote row for this test in main's archive (`data/verify-logs/`), read
first-hand from each `*.remote-*timings*.json` (150 files, runners laptop and
verify-trial) on 2026-12-07 around 05:25Z. All ran on the laptop and all
passed.

| seconds | run | leg | stamp |
|---|---|---|---|
| 222.102 | preflight attempt-1 | scripts | 2026-12-06T14:20Z |
| 163.956 | task 10581 attempt-1 | tests_scripts | 2026-12-07T03:36Z |
| 143.611 | preflight attempt-1 | tests_scripts | 2026-12-06T14:20Z |
| 109.258 | task 3794 attempt-1 | tests_scripts | 2026-12-07T04:41Z |
| 99.984 | task 12803 attempt-1 | tests_scripts | 2026-12-07T03:23Z |
| 87.103 | task 12803 attempt-1 | scripts | 2026-12-07T03:23Z |
| 86.971 | task 10581 attempt-1 | tests_scripts | 2026-12-07T03:57Z |
| 75.243 | task 3794 attempt-1 | scripts | 2026-12-07T04:41Z |
| 74.439 | preflight attempt-1 | scripts | 2026-12-06T22:30Z |
| 65.971 | task 12981 attempt-1 | tests_scripts | 2026-12-07T02:32Z |
| 65.858 | preflight attempt-1 | tests_scripts | 2026-12-06T22:30Z |

- Local rows: 279 over the 2112 local junits in the archive (2026-11-26 to
  2026-12-07T05:00Z), median 44.88 s, max 105.35 s (task 12613 attempt-1,
  scripts leg).
- The other non-retired remote `whole_tree_scan` member rows above 150 s, as
  the self-check's own population classifies them (run on this branch):
  168.97 s (the tree-pass builder `test_tree_pass_build`, 22:30Z preflight,
  orchestrator leg), 163.96 s (this test, task 10581), and 156.73 and
  150.97 s (the `test_merge_gate_history_leg` sweep, 14:20Z preflight and
  task 10581). Only the 222.10 s row exceeds the 195 s that 1560 admits. The
  one member row above it, 222.93 s, is a `test_deploy_clock_redirect` row
  that task 12918 retired.
- Not members: `test_review_all_program_fixture_walk`'s laptop rows (189.55,
  164.41, 158.12 and 156.72 s) run under `ini_default`. Its module dropped
  its `WHOLE_TREE_SCAN_TEST_TIMEOUT` mark on 2026-12-05 and keeps only the
  `whole_tree_guard` enrolment, which sets no timeout. 189.55 s is the
  `ini_default` anchor's laptop worst.
- The local worst member is still 193.544 s, the shared tree pass (task
  7056).
- Like 13083's preflight rows, the 222.10 row comes from a full-fleet pass
  under load. Unlike them, it is not this test's steady laptop pace: the
  22:30Z preflight measured the same leg at 74.44 s, and every other laptop
  row is at or below 163.96 s.

### Why re-size, not cheaper

- Component split, measured by this task's planning at HEAD c480425789 on a
  loaded host: `merge_lane_cluster.build_report` took 45.43 s, of which
  `sweep_repo` took 34.15 s, a sweep this test never reads;
  `snapshot.measure_domain` took 20.51 s.
- A cheaper test would leave the archived 222.10 s row judged unless a
  retirement covered it. Retiring rows of current code is what
  `registered_retirements` exists to avoid; the 13083 addendum's "Why no
  retirement" makes the same point. Even with the row retired, the anchor
  would sit at 193.54 s of an admissible 195.0 s.
- The 1560 slot never re-files, so leaving the bound would blind the nightly
  to every later sweep breach.
- The cheaper-test work is filed as task 13085.

### Anchors

- `WHOLE_TREE_SCAN_MEASURED_WORST_SECS` 193.54 -> 222.10: the 2026-12-06T14:20Z
  preflight row, rounded to two decimals as the 193.54 and 268.76 anchors
  were.
- `required_ceiling_secs(222.10)` = 1800 (the same for 222.102), so
  `WHOLE_TREE_SCAN_TEST_TIMEOUT` rises 1560 -> 1800, admissible 225 s.
- `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`
  rises 1560 -> 1800. Its comment now points at the anchor instead of
  restating the row, so the next re-anchor edits the row in one place.
- The margin is 2.9 s over the row. As with 13083, a slightly slower laptop
  pass re-files at 1860.

### Leg budgets at 1800

Each leg's view as the gate derives it
(`tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`
helpers, run on this branch). W is the recorded figure the gate reads.

| leg | W | budget | held ceiling | floor |
|---|---|---|---|---|
| shared | 1060.15 | 2700 -> 2900 | whole_tree_scan 1560 -> 1800 | 2900 |
| tests/scripts | 735.04 | 2300 -> 2600 | whole_tree_scan 1560 -> 1800 | 2600 |
| tests/repo_guards | 279.85 | 1900 -> 2100 | whole_tree_scan 1560 -> 1800 | 2100 |
| scripts | 1757.71 | 3500 -> 3600 | whole_tree_scan 1560 -> 1800 | 3600 |
| orchestrator | 4626.17 | 7200 | whole_tree_scan 1560 -> 1800 | 6500 |
| fused-memory | 2363.17 | 4700 | bare_magicmock_repo_scan 2160 | 4600, unchanged |
| merge-gate-history | 520.95 | root 7200 | bare_magicmock_repo_scan 2160 | 2700, unchanged |
| `__fallback__` | 7033.84 | 7200 | bare_magicmock_repo_scan 2160 | 9200, unchanged, excused under esc-9396-1 |

- The scripts leg now binds on the ceiling floor,
  `min_leg_budget_for_ceiling(W, 1800)` = 3600, rather than on
  `min_budget(W)` = 3500. Paragraph (2) of `scripts/orchestrator.yaml` now
  says so.
- The three legs holding `bare_magicmock_repo_scan` do not move: 2160 is
  still their longest ceiling. Every raise stays under the 7200 s D17 cap.

### What the nightly self-check reports after this merge

Measured 2026-12-07T05:24Z by `scripts/timeout_headroom_selfcheck.py
--project-root /home/leo/src/dark-factory --dry-run`, run with this branch's
code (task 13082 worktree interpreter, `shared` imported from the worktree)
over main's archive at main 6fa1f3a3f4: 2262 runs, 1756 read at HEAD, 506 at
their own tip; remote runs laptop 84, verify-trial 66; 3912 rows kept at
>= 45.48 s, 27 unresolved. A dry run consults no escalation store, so the slot
histories below were read from the escalation server by hand. Main's yamls
still held the old budgets, so the four raised legs were re-judged by hand
against this branch's yamls.

- `whole_tree_scan` (1800 s, admissible 225 s): no breach. 1317 member rows,
  worst 222.102 s, the filing's row. Worst by runner: local 193.544 s (task
  7056), laptop 222.102 s. 0 censored, 0 timed out, 27 retired: 15
  `test_deploy_clock_redirect`, 12 `test_worker_id_fixture`.
- `bare_magicmock_repo_scan` (2160 s, admissible 270 s): no breach. 223
  member rows; worst local 184.337 s, laptop 268.764 s; none retired,
  censored or timed out.
- `ini_default` (420 s): breach, worst 248.789 s (client-feed
  `test_cli_criteria_results`, task 11825); laptop worst 189.552 s, the
  review-all walk above. 5 rows timed out (`test_merge_queue_restart_hook`,
  about 300 s each) and 22 `test_worker_id_fixture` rows are retired. Its slot
  already holds `esc-timeout-headroom:per_test_headroom:ini_default:420-1`,
  so nothing is filed. Untouched here.
- Legs the run judged short against main's yamls, re-judged against this
  branch:
  - scripts: W 1757.71, needs 3600. Short at main's 3500, met at 3600.
  - tests/scripts: archive W 628.55, needs 2500. Short at main's 2300, met at
    2600.
  - tests/repo_guards: W 279.85, needs 2100. Short at main's 1900, met at
    2100.
- shared (archive W 288.32, needs 2100 of 2900) and fused-memory (holds
  `bare_magicmock_repo_scan` 2160, needs 4600 of 4700) meet their floors.
- Orchestrator leg_budget: still a breach, untouched by this task. Archive W
  6535.26 s needs 8400 at 1800 (8100 at 1560), above the 7200 s D17 cap. Its
  slot `timeout-headroom:leg_budget:orchestrator:7200` is keyed on the budget,
  which is unchanged, and already holds
  `esc-timeout-headroom:leg_budget:orchestrator:7200-1`, so it is not
  re-filed.

## Task 13236 addendum (2026-12-08): whole_tree_scan re-anchored on the tree-pass builder's laptop row

### The filing

`esc-timeout-headroom:per_test_headroom:whole_tree_scan:1800-1` asked for
2340 s. Its row: 291.229 s, passed, orchestrator
`tests.test_tree_pass_build::test_the_builder_builds_the_shared_tree_pass_before_any_consumer@whole_tree_pass`,
the shared tree pass's dedicated builder, task 12177 attempt-1, remote
laptop, orchestrator leg, 2026-12-07T18:14Z, tip tree 616d6c634f. Until now
the recorded worst was 222.10 s (task 13082 addendum).

### The rows

The builder's laptop rows at or above 190 s, read first-hand from the 96
`data/verify-logs/*/*.remote-laptop.orchestrator.timings-*.json` files on
2026-12-08 (76 builder rows in all), stamps taken from each filename. All
passed.

| seconds | run | stamp |
|---|---|---|
| 291.229 | task 12177 attempt-1 | 2026-12-07T18:14Z |
| 252.145 | task 12046 attempt-2 | 2026-12-07T11:55Z |
| 199.996 | task 5362 attempt-1 | 2026-12-07T14:04Z |
| 199.654 | task 12046 attempt-1 | 2026-12-07T08:47Z |
| 198.857 | task 12419 attempt-1 | 2026-12-07T13:36Z |
| 190.485 | task 5343 attempt-2 | 2026-12-07T11:26Z |

- The next rows down are 179.07 s and below.
- Task 12177 attempt-1 ran the orchestrator leg on the laptop three times:
  102.14 s (13:19Z), 135.05 s (16:16Z) and 291.23 s (18:14Z). That is a
  2.85x spread on one task's code. Hypothesis: the spread is host load, not
  the code.
- The local junit worst for the builder is 102.98 s (task 9774 attempt-1).
- The same 18:14Z run measured
  `tests.test_merge_lane_ratchet.TestLanePatchTargets::test_real_tree_union_anchor@merge_lane_ratchet`
  at 268.05 s. That row is a member and sits under the new 292.5 s.

### Why no retirement

The row measured current tree-pass code: every change to the tree-pass files
(`git log -- orchestrator/tests/_tree_pass_workers.py
orchestrator/tests/test_tree_pass_workers.py
orchestrator/tests/test_tree_pass_build.py`) is dated 2026-12-05 or earlier,
before task 12177's 2026-12-07 row. The latest are 47b0b631dc (2026-12-05,
the dedicated builder, task 9396) and c45dcf48e2 (2026-12-05, which only moved
the ceiling's import to `shared.testing_ceiling_anchors`). Earlier ones
include 84584e5140 (2026-12-03, cost-class marks only), the 2026-11-21
worker-import fixes ending in 324eb98010, and a62823b3ea (2026-11-19, four
worker processes). Under the tree-pass files, task 12177's tip
differs from its main parent only in `orchestrator/tests/conftest.py`'s
`progress_age` lines, which are not part of the pass.

### Why re-size, not cheaper

- The builder's cost is the four-worker shared pass. Cutting that cost is a
  redesign of `orchestrator/tests/_tree_pass_workers.py`. It is filed as
  ticket `tkt_0RXWJ617JKYZQQ85DPCC3749KW`, at medium priority because of the
  D17 squeeze below.
- Retiring rows of current code is what `registered_retirements` exists to
  avoid.
- The 1800 slot never re-files, so leaving the bound would blind the nightly
  to every later sweep breach.

### Anchors

- `WHOLE_TREE_SCAN_MEASURED_WORST_SECS` 222.10 -> 291.23.
- `required_ceiling_secs(291.23)` = 2340 (the same for 291.229), so
  `WHOLE_TREE_SCAN_TEST_TIMEOUT` rises 1800 -> 2340, admissible 292.5 s.
- `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`
  rises 1800 -> 2340. Its comment already points at the anchor.
- The margin is 1.27 s over the row. A slightly slower laptop pass re-files
  at 2400.

### Leg budgets at 2340

Each leg's floor is `min_leg_budget_for_ceiling(W, ceiling)`, computed on this
branch. W is the recorded figure the gate reads.

| leg | W | budget | held ceiling | floor |
|---|---|---|---|---|
| shared | 1060.15 | 2900 -> 3500 | whole_tree_scan 1800 -> 2340 | 3500 |
| tests/scripts | 735.04 | 2600 -> 3100 | whole_tree_scan 1800 -> 2340 | 3100 |
| tests/repo_guards | 279.85 | 2100 -> 2700 | whole_tree_scan 1800 -> 2340 | 2700 |
| scripts | 1757.71 | 3600 -> 4100 | whole_tree_scan 1800 -> 2340 | 4100 |
| orchestrator | 4626.17 | 7200 | whole_tree_scan 1800 -> 2340 | 7000 |
| fused-memory | 2363.17 | 4700 -> 4800 | whole_tree_scan 2340 (was bare_magicmock_repo_scan 2160) | 4800 |
| merge-gate-history | 520.95 | root 7200 | whole_tree_scan 2340 (was bare_magicmock_repo_scan 2160) | 2900 |
| `__fallback__` | 7033.84 | 7200 | whole_tree_scan 2340 (was bare_magicmock_repo_scan 2160) | 9400, excused under esc-9396-1 |

- fused-memory moves this time; it did not at 1800. Its tests spell both
  ceilings, and at 2340 `whole_tree_scan` overtakes `bare_magicmock_repo_scan`
  (2160) as its longest held ceiling. Its ceiling floor, 4800, now binds over
  `min_budget(W)` = 4700.
- The scripts leg's ceiling floor, 4100, still binds over `min_budget(W)` =
  3500.
- Every raise stays under the 7200 s D17 cap.

### The D17 squeeze

At the orchestrator leg's recorded W 4626.17 and its D17-capped 7200, the
ceiling floor is 7000 at 2340, 7100 at 2400 and 2460, 7200 at 2520, and 7300
at 2580. So 2520, a recorded worst of at most 315.0 s, is the last re-size the
orchestrator leg can hold. Past it, a re-size needs an escalation, because
`CENSUS_FLOOR_REFUSAL_CEILING` forbids raising that leg past 7200.

### What the nightly self-check reports after this merge

Measured 2026-12-08 around 02:04Z by `scripts/timeout_headroom_selfcheck.py
--project-root /home/leo/src/dark-factory --dry-run`. It ran with this
branch's code (the task 13236 worktree interpreter, `shared` imported from the
worktree) over main's archive at main 8fe8fb99c1. It read 2908 junit runs, 0
unreadable, and kept 4333 rows at >= 45.48 s, 27 unresolved. Remote runs:
laptop 313, verify-trial 451. It filed nothing; a dry run consults no
escalation store. Main's yamls still held the old budgets, so the five raised
legs were re-judged by hand against this branch's yamls.

- `whole_tree_scan` (2340 s, admissible 292.5 s): ok. 1617 member rows,
  worst 291.229 s, the filing's row. Worst by runner: local 193.544 s, laptop
  291.229 s. 0 censored, 0 timed out, 21 retired.
- `bare_magicmock_repo_scan` (2160 s, admissible 270 s): ok. 239 member rows;
  worst local 184.337 s, laptop 268.764 s; none retired, censored or timed
  out.
- `ini_default` (420 s): breach, unchanged by this task. Worst 248.789 s
  (client-feed `test_cli_criteria_results`), laptop worst 189.552 s; 5 rows
  timed out, 20 retired.
- Legs the run judged against main's yamls, every one holding
  `whole_tree_scan` 2340 s, re-judged against this branch. The run's W is the
  archive's, which can differ from the gate's recorded W:
  - fused-memory: W 2363.17, needs 4800. Short at main's 4700, met at 4800.
  - scripts: W 1757.71, needs 4100. Short at main's 3600, met at 4100.
  - tests/repo_guards: W 279.85, needs 2700. Short at main's 2100, met at
    2700.
  - tests/scripts: archive W 628.55, needs 3000. Short at main's 2600, met at
    3100.
  - shared: archive W 288.32, needs 2700. Met at main's 2900 and at 3500.
- Orchestrator leg_budget: still a breach, untouched by this task. Archive W
  6535.26 s needs 8900 at 2340 (8400 at 1800), above the 7200 s D17 cap. Its
  slot is keyed on the budget, which is unchanged; the task 13082 addendum
  records that slot already holding
  `esc-timeout-headroom:leg_budget:orchestrator:7200-1`.

## Task 13349 addendum (2026-12-09): bare_magicmock_repo_scan re-anchored at 2280

### The filing

`esc-timeout-headroom:per_test_headroom:bare_magicmock_repo_scan:2160-1`
asked for 2280 s. Its row: 280.124 s, passed, fused-memory
`tests.test_check_bare_magicmock_config.TestAllScannedTestDirsClean::test_every_scanned_tests_directory_exits_zero@bare_magicmock_repo_scan`,
task 5255 attempt-1, remote laptop, fused-memory leg, 2026-12-08T22:40Z, tip
tree c50ddfaf39. Dated record of the junit, in an archive that is untracked
and pruned:
`data/verify-logs/5255/attempt-1.remote-laptop.fused-memory.timings-20261208T224023_792946Z.json`.
Until now the recorded worst was 268.76 s (task 13083 addendum).

### The rows

The scan's rows at or above 260 s, read first-hand on 2026-12-09 from the 177
`data/verify-logs/*/*.fused-memory.timings-*.json` files in main's archive,
stamps taken from each filename. Only remote runs write those files
(`attempt-N.remote-laptop.…`, `attempt-N.remote-verify-trial.…`); local rows
sit in the `*.junit-*.xml.gz` archive, worst 184.337 s (self-check reading
below). All rows listed are laptop, all passed.

| seconds | run | stamp |
|---|---|---|
| 280.124 | task 5255 attempt-1 | 2026-12-08T22:40Z |
| 268.764 | preflight attempt-1 | 2026-12-06T14:20Z |
| 268.694 | preflight attempt-1 | 2026-12-06T22:30Z |
| 266.627 | task 9788 attempt-1 | 2026-12-08T05:59Z |
| 264.699 | task 9788 attempt-1 | 2026-12-08T06:43Z |

- The next row down is 238.515 s, which failed (task 9208 attempt-1), then
  229.51 s and below.
- 68 remote rows of this test in all: 67 laptop, and one verify-trial row of
  59.606 s (task 7976 attempt-1). Local rows are not in that count.

### Why no retirement

`git log --since=2026-12-07T03:45Z -- fused-memory/scripts/check_bare_magicmock_config.py
fused-memory/tests/test_check_bare_magicmock_config.py
fused-memory/scripts/_timing_dependence_debt.py`, everything since task 13083's
merge, lists only one-line
debt-budget edits to `_timing_dependence_debt.py`: cae552ae55 and 17fed2dbd8
(2026-12-07), and c5b7b583e8, 611566794a and f5c76e5df0 (2026-12-08). All five
are ancestors of c50ddfaf39, so the row ran the scan's current code.

### Why re-size, not cheaper

- The reasoning is task 13083's. The cost is laptop inflation of the walk
  that the shared module-scoped `repo_test_scan` fixture makes over seven
  packages' tests/ trees, and that cost grows with those trees. Getting the
  laptop row back under 270 s (2160 / 8) means restructuring that fixture,
  which three scan classes read. That work is filed as ticket
  `tkt_0RXY70JTXZEB1QBW5N642Q12N2`, now task 13384.
- Retiring rows of current code is what `registered_retirements` exists to
  avoid, and the 2160 slot never re-files, so leaving the bound would blind the
  nightly.

### Anchors

- `MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS` 268.76 -> 280.12.
- `required_ceiling_secs(280.12)` = 2280 (the same for 280.124), so
  `MAGICMOCK_REPO_SCAN_TEST_TIMEOUT` rises 2160 -> 2280, admissible 285 s, a
  margin of 4.88 s over the row.

### Leg budgets: none move

Only fused-memory, merge-gate-history and `__fallback__` spell this ceiling at a
timeout site, and each also holds `whole_tree_scan` 2340, which stays its
longest held ceiling. Floors, `min_leg_budget_for_ceiling(W, 2340)` computed on
this branch through the gate's helpers: fused-memory 4800 (budget 4800),
merge-gate-history 2900 (root 7200), `__fallback__` 9400 (root 7200, excused
under esc-9396-1).

### The margin

- A re-size to 2340 (a recorded worst of at most 292.5 s) moves nothing.
- At 2400 (at most 300 s) bare_magicmock_repo_scan becomes the longest held
  ceiling of all three legs. The fused-memory floor stays 4800,
  merge-gate-history's becomes 3000, still under the root 7200, and
  `__fallback__`'s becomes 9500, still excused.
- From 2460 (a recorded worst above 300 s) the fused-memory floor is 4900, so
  `fused-memory/orchestrator.yaml` `verify_command_timeout_secs` must rise.

### What the nightly self-check reports after this merge

Measured 2026-12-09, finishing 10:20:48Z, by `scripts/timeout_headroom_selfcheck.py
--project-root /home/leo/src/dark-factory --dry-run`. It ran with this
branch's code (main's `.venv` interpreter, with `shared/src` and `scripts`
imported from the task 13349 worktree) over main's archive and yamls, main at
6078065e93. It read 3715 junit runs, 0 unreadable; remote runs: laptop 591,
verify-trial 981. It filed nothing; a dry run consults no escalation store.

- `bare_magicmock_repo_scan` (2280 s, admissible 285.0 s): ok. 278 member
  rows, worst 280.124 s, the filing's row. Worst by runner: local 184.337 s,
  laptop 280.124 s, verify-trial 59.606 s. 0 censored, 0 timed out, 0 retired.
- fused-memory leg: budget 4800, W 2363.17, holds `whole_tree_scan` 2340,
  needs 4800: ok.

## Task 14174 addendum (2026-12-16): whole_tree_scan re-anchored on the git-history census sweep's laptop row

### The filing

`esc-timeout-headroom:per_test_headroom:whole_tree_scan:2340-1` asked for
2520 s. Its row: 307.709 s, passed, tests/scripts
`tests.scripts.test_merge_gate_history_leg::test_the_sweep_reaches_every_gate_package@merge_gate_history_leg_sweep`,
task 3326 attempt-1, remote laptop, tests_scripts leg, 2026-12-15T11:32Z, tip
b542bd212c. Dated record of the junit, in an archive that is untracked and
pruned:
`data/verify-logs/3326/attempt-1.remote-laptop.tests_scripts.timings-20261215T113227_399038Z.json`.
Until now the recorded worst was 291.23 s (task 13236 addendum).

### The rows

The test's rows at or above 130 s, read first-hand on 2026-12-16 from main's
`data/verify-logs/*/*.timings-*.json` files, stamps taken from each filename.
The test runs in two legs, because the scripts leg's test command also runs
`tests/scripts/`. All rows listed are laptop, all passed.

| seconds | run | leg | stamp |
|---|---|---|---|
| 307.709 | task 3326 attempt-1 | tests_scripts | 2026-12-15T11:32Z |
| 162.95 | task 3048 attempt-1 | scripts | 2026-12-08T07:34Z |
| 156.725 | preflight attempt-1 | scripts | 2026-12-06T14:20Z |
| 150.969 | task 10581 attempt-1 | tests_scripts | 2026-12-07T03:36Z |
| 150.296 | task 13119 attempt-1 | tests_scripts | 2026-12-07T12:14Z |
| 149.412 | task 5388 attempt-1 | tests_scripts | 2026-12-08T14:47Z |
| 139.836 | task 13052 attempt-1 | tests_scripts | 2026-12-07T09:03Z |
| 136.671 | preflight attempt-1 | tests_scripts | 2026-12-06T14:20Z |
| 134.481 | task 10087 attempt-1 | scripts | 2026-12-09T11:21Z |
| 134.393 | task 12505 attempt-1 | tests_scripts | 2026-12-07T21:59Z |
| 134.235 | task 13183 attempt-1 | tests_scripts | 2026-12-08T06:25Z |
| 130.622 | task 12995 attempt-2 | tests_scripts | 2026-12-07T19:16Z |

- The next rows down are 126.523 s and below.
- 153 remote rows of this test in all, none failed: laptop 84 tests_scripts
  and 43 scripts, verify-trial 16 tests_scripts and 10 scripts (verify-trial
  worst 96.713 s). The task's architect counted 99 laptop tests_scripts rows
  earlier the same day; the archive is pruned as well as growing, so counts
  read at different times differ.
- The filing's row is 1.89x the next one down (162.95 s).
- The test itself is trivial. It is the first test of xdist group
  `merge_gate_history_leg_sweep`, so it pays the module's `functools.cache`d
  `_live_sweep()`: `tests/scripts/git_history_census.py::sweep` over the gate
  test roots.
- Task 3326 attempt-1 ran four legs on the laptop at once (orchestrator,
  shared, tests/scripts and scripts); its pass summary records 2,043,962 ms.
  Hypothesis: host load roughly doubled this one run. The policy keeps the
  worst run, never the freshest, so the row stands either way.

### Why no retirement

The row ran the census's current code.
`git diff b542bd212c main -- tests/scripts/git_history_census.py tests/scripts/test_merge_gate_history_leg.py`
is empty, measured 2026-12-16 against main c1c2f3ede3 and again against this
branch. The latest commits to those two files are 4dc2fd8c53 and 400b9f9cd8,
which only add census registry entries, and both are ancestors of b542bd212c.

### Why re-size, not cheaper

- The cost is the census sweep's parse work under laptop load. Cutting it is a
  redesign of `tests/scripts/git_history_census.py`. It is filed as ticket
  `tkt_0RY6V7VCA892B6MJS92BB2W0VA`, now task 14178, at medium priority because
  of the D17 squeeze below.
- Retiring rows of current code is what `registered_retirements` exists to
  avoid.
- The 2340 slot never re-files, so leaving the bound would blind the nightly
  to every later sweep breach.

### Anchors

- `WHOLE_TREE_SCAN_MEASURED_WORST_SECS` 291.23 -> 307.71.
- `required_ceiling_secs(307.71)` = 2520 (the same for 307.709), so
  `WHOLE_TREE_SCAN_TEST_TIMEOUT` rises 2340 -> 2520, admissible 315.0 s, a
  margin of 7.29 s over the row.
- `orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_ABSOLUTE_FLOOR_SECONDS`
  rises 2340 -> 2520. Its comment already points at the anchor.

### Leg budgets at 2520

Each leg's floor is `min_leg_budget_for_ceiling(W, ceiling)`, computed on this
branch through the gate's own `_every_leg` view and helpers. W is the recorded
figure the gate reads.

| leg | W | budget | held ceiling | floor |
|---|---|---|---|---|
| shared | 1060.15 | 3500 -> 3600 | whole_tree_scan 2340 -> 2520 | 3600 |
| tests/scripts | 735.04 | 3100 -> 3300 | whole_tree_scan 2340 -> 2520 | 3300 |
| tests/repo_guards | 279.85 | 2700 -> 2800 | whole_tree_scan 2340 -> 2520 | 2800 |
| scripts | 1757.71 | 4100 -> 4300 | whole_tree_scan 2340 -> 2520 | 4300 |
| orchestrator | 4626.17 | 7200 | whole_tree_scan 2340 -> 2520 | 7200 |
| fused-memory | 2363.17 | 4800 -> 4900 | whole_tree_scan 2340 -> 2520 | 4900 |
| merge-gate-history | 520.95 | root 7200 | whole_tree_scan 2340 -> 2520 | 3100 |
| `__fallback__` | 7033.84 | 7200 | whole_tree_scan 2340 -> 2520 | 9600, excused under esc-9396-1 |

- The scripts leg's ceiling floor, 4300, still binds over `min_budget(W)` =
  3500.
- The fused-memory leg's ceiling floor, 4900, still binds over
  `min_budget(W)` = 4700. `bare_magicmock_repo_scan` (2280) stays below the
  sweep ceiling there.
- escalation, dashboard, cockpit, sampler and client-feed hold no anchored
  ceiling and are not judged.
- Every raise stays under the 7200 s D17 cap.

### The D17 squeeze, now at zero slack

At the orchestrator leg's recorded W 4626.17 and its D17-capped 7200, the
ceiling floor is 7200 at 2520 and 7300 at 2580. That leg has no slack left. A
recorded worst above 315.0 s needs 2580, and that orchestrator floor cannot be
declared, because `CENSUS_FLOOR_REFUSAL_CEILING` forbids raising the leg past
7200. The next sweep breach therefore needs an escalation, or task 14178
landing first, not another re-size.

### What the nightly self-check reports after this merge

Measured 2026-12-16, finishing 11:30:16Z, by `scripts/timeout_headroom_selfcheck.py
--project-root /home/leo/src/dark-factory --dry-run`, exit 0. It ran with this
branch's code: main's `.venv` interpreter (CPython 3.13.9), with `shared/src`
and `scripts` imported from the task 14174 worktree. An import probe under
that `PYTHONPATH` first resolved `WHOLE_TREE_SCAN_TEST_TIMEOUT` to 2520. It
read main's archive and yamls; main was at 26864072d4 at launch and at
c1c2f3ede3 when the run ended, and the module yamls are identical at both. It
read 7866 junit runs, 0 unreadable, and kept 5401 rows at >= 45.48 s, 85
unresolved; remote runs: laptop 1722, verify-trial 4011. It filed nothing; a
dry run consults no escalation store.

- `whole_tree_scan` (2520 s, admissible 315.0 s): ok. 2524 member rows,
  worst 307.709 s, the filing's row. Worst by runner: local 148.65 s, laptop
  307.709 s, verify-trial 134.916 s. 0 censored, 0 timed out, 7 retired.
- `bare_magicmock_repo_scan` (2280 s, admissible 285.0 s): ok, unchanged by
  this task. 467 member rows, worst 283.283 s (laptop), a margin of 1.72 s.
  Worst by runner: local 248.405 s, laptop 283.283 s, verify-trial 198.018 s.
  None censored, timed out or retired.
- `ini_default` (420 s): breach, unchanged by this task. Worst 247.334 s
  (dashboard `test_payload_budget_sweep`, local), laptop worst 226.042 s; 6
  rows timed out, 8 retired.
- Legs the run judged against main's yamls, every one holding
  `whole_tree_scan` 2520 s, re-judged by hand against this branch's yamls.
  The run's W is the archive's, which can differ from the gate's recorded W:
  - fused-memory: archive W 2316.37, needs 4900. Short at main's 4800, met at
    4900.
  - scripts: W 1757.71, needs 4300. Short at main's 4100, met at 4300.
  - tests/repo_guards: W 279.85, needs 2800. Short at main's 2700, met at
    2800.
  - tests/scripts: archive W 628.55, needs 3200. Short at main's 3100, met at
    3300.
  - shared: archive W 288.32, needs 2900. Met at main's 3500 and at 3600.
- Orchestrator leg_budget: still a breach, untouched by this task. Archive W
  6535.26 s needs 9100 at 2520 (8900 at 2340), above the 7200 s D17 cap. Its
  slot is keyed on the budget, which is unchanged; the task 13082 addendum
  records that slot already holding
  `esc-timeout-headroom:leg_budget:orchestrator:7200-1`.

## Task 14178 addendum (2026-12-16): the git-history census sweep made cheaper

### The filing

The task 14174 addendum re-anchored `whole_tree_scan` at 2520 on a 307.709 s
laptop row of `test_the_sweep_reaches_every_gate_package`, which pays for
`tests/scripts/git_history_census.py::sweep` over every gate test root. That
left the orchestrator leg's ceiling floor equal to its D17-capped 7200: zero
slack. This task cuts the sweep's CPU work instead, with every verdict
unchanged.

### Baseline, cuts and shares

Unmarked figures in this addendum are CPU seconds (`getrusage` utime+stime).
The architect's profile of base 0cfdfd91e8 (load 173-216): the sweep
cost 40.41 with the cyclic GC on and 35.11 with it off. Parsing the 1838
admitted files cost 24.37 with GC on and 15.91 off, and their walk about 7-8.
The phase-2 prefilter cost 4.07, because it normalised NFKC once per stem per
non-ASCII file. Phase 2 re-parses only 27 files.

1. Tighter phase-1 prefilter. Contiguous `git` admits only when no ASCII
   letter, digit or underscore follows it, and a line continuation admits only
   when it splits git's letters (proof: the prefilter's docstring). Admitted
   files: 1838 (71.34 MB) -> 1274 (51.05 MB). The prefilter itself costs
   0.33 -> 0.46-0.53.
2. NFKC computed at most once per screen, and skipped for text already NFKC
   (2068 of 2253 non-ASCII files). The phase-2 prefilter costs
   4.14-4.44 -> 0.86-0.95.
3. Cyclic GC paused in `sweep_sources`, with its prior state restored.

From the means below, cuts 1+2 save 12.06 (old minus new-gc-on): about 3.4 for
cut 2 and 8.7 for cut 1. Cut 3 saves 4.67 (new-gc-on minus new). What is left,
with GC off: read 0.51, prefilter 0.48, parse 9.23, `history_calls` walk 7.61.

The same change fixes declared defect
`followup:14178:census-comment-run-backtracking`. The adjacent-literal regex's
comment branch overlapped its quote class, so a `'g'` literal followed by
comment lines holding quotes backtracked exponentially: 10 lines cost 4.8 s on
the base, and 40 outran a 30 s timeout.

Measured and not taken:
- Parse once across phases: about 0.2 s, since phase 2 parses 27 files.
- A hand-rolled walk: about 2 of 17 s, which does not justify a custom traversal.
- Processes or xdist: no CPU saved, and the row ran on a saturated laptop.

### Before and after

Each run is one `sweep()` over the 11 live gate roots, in a fresh process with
`pytest` imported, in the order old, new-gc-on, new, three times. "old" is
0cfdfd91e8's census. "new-gc-on" is this branch with `_cyclic_gc_paused`
swapped for `contextlib.nullcontext`.

| variant | CPU s per run | mean | wall s per run | load at start |
|---|---|---|---|---|
| old | 38.96, 38.56, 38.54 | 38.69 | 179.8, 137.3, 286.2 | 215, 226, 290 |
| new-gc-on | 26.29, 26.75, 26.83 | 26.62 | 88.6, 171.0, 252.5 | 263, 228, 303 |
| new | 21.23, 22.24, 22.40 | 21.96 | 65.6, 77.4, 146.2 | 244, 266, 296 |

The new sweep costs 57% of the old CPU. Wall time varied 2.1-2.9x within
each variant as load moved. Every run found the same census: 4434 files, 83 with
calls, 7 marked.
Secondary figure: `python -m pytest tests/scripts/test_merge_gate_history_leg.py
-p no:randomly --durations=5` gave the test 78.68 s (load 250 -> 214) and
98.71 s (load 268 -> 324), with all 18 tests passing. That is this host, not
the laptop.

### Equivalence

The check ran in one process, 2026-12-16 15:12-15:17Z, at load 229-235. The
tree was this task's branch at its step-4 commit ("perf(git-history-census):
pause the cyclic GC for the sweep") on base 0cfdfd91e8. `old.sweep(roots)` and
`new.sweep(roots)` were compared over all 4434 files, each projected to rel
path, root path and config, each call's (line, subcommand), `carries_marker`
and the sorted imported history modules. The projections are equal: 83 files
with calls, 7 marked and 26 helper importers. All four `_VERDICTS` return None
on both. Each of the 564 files the new prefilter newly rejects was parsed and
holds no call and no marker. The script over all 11 roots exits 0.

Every figure here except the architect's came from the same setup: host
leo-MS-7C35 (32 cores, not the laptop), main's `.venv` (CPython 3.13.9) with
this worktree's `tests/scripts`, `orchestrator/src` and `shared/src` first on
`sys.path`, and load between 200 and 330.

### What the next re-size reads

No anchor, leg budget or retirement moves here. The rows of
`tests.scripts.test_merge_gate_history_leg` stamped before this task merges
ran the replaced census. The test runs in the `tests/scripts` and `scripts`
legs, so the next re-size may register one retirement per leg in
`shared/src/shared/testing_ceiling_anchors.py::registered_retirements`, with
`before` at this task's merge.

Hypothesis, not a measurement: the laptop worst becomes about
307.709 x (21.96 / 38.69) = 174.7 s. Wall time under four-leg load need not
scale with CPU.

## Task 15546 addendum (2026-12-27): ini_default re-anchored at 1860

### The filing

`esc-timeout-headroom:per_test_headroom:ini_default:420-2` asked for 1860 s.
Its row: 227.837 s, passed, dashboard
`tests.test_payload_budget_sweep::test_request_is_within_its_budget[/api/v2/dashboard/tasks]@payload_fleet`,
task 14871 attempt-1, local, dashboard leg, 2026-12-23T10:45Z, tree
`head_fallback` (ff0f62e156). The test is the module's first, so it pays the
module-scoped payload-fleet build (`open_fleet_client()`). The slot's earlier
filing, `-1`, was filed 2026-11-26 and pruned 2026-12-26 untouched. Every
addendum since task 9396 records `ini_default` in breach and untouched. Until
now the recorded worst was 45.48 s (task 5581 addendum).

### The rows

The task's architect read main's archive on 2026-12-27 at 01:46-01:49Z (main
ff0f62e156), replaying `timeout_headroom_selfcheck.measure`'s read path and
listing the `ini_default` population: 10847 junit runs, 3443 rows at
>= 45.48 s, 127 unresolved. The worst unmarked rows:

| seconds | test | runner |
|---|---|---|
| 227.837 | dashboard `test_payload_budget_sweep`, the filing's row | local |
| 176.996 | orchestrator `test_merge_evidence_readout.TestRulePlanFigures` (shadow_14533, 2026-12-18) | local |
| 141.807 | orchestrator `test_merge_evidence_readout.TestCulpritsAndClearedLater` | local |
| 128.603 | dashboard `test_payload_budget_sweep` | local |
| 127.929 | `test_reopen_sticks_e2e` | local |
| 127.897 | dashboard `test_payload_budget_sweep` | local |
| 115.755 | tests/scripts `test_hook_pyright_packages_drift` | laptop |
| 108.137 | escalation `test_category_census` (85 of its 129 rows exceed 52.5 s) | laptop |

- About 100 unmarked (leg, module or class) groups have rows above the 52.5 s
  that 420 admits, across orchestrator, fused-memory, escalation, scripts,
  tests/scripts, tests/repo_guards and dashboard.
- One timed-out member row, fused-memory `test_billing_exhaustion_e2e` at
  300.019 s (verify-trial), carries no duration. It is listed, not judged.

Rows the archive no longer holds. Earlier dry runs recorded in this file saw
worse rows of the same population:

- 253.96 s, client-feed `test_cli_criteria_results`, task 11543, local (task
  12918 addendum, run 2026-12-06T02:21Z, no remote rows then).
- 248.789 s, client-feed `test_cli_criteria_results`, task 11825 (task 13082
  and 13236 addenda, 2026-12-07 and 2026-12-08).
- 247.334 s, dashboard `test_payload_budget_sweep`, local (task 14174
  addendum, 2026-12-16).

Anchored on, they would need 2040 (253.96 and 248.789) or 1980 (247.334).
**Superseded by the task 15558 addendum: the 247.334 s row carries forward and the value is 1980.** The
ruling is to stay at 1860: each of these rows predates a change to the code
that sets its cost.

- The client-feed rows come from the verifies of tasks 11543 and 11825, which
  merged 2026-11-26 and 2026-11-27. Task 11079 then changed
  `client-feed/tests/test_cli_criteria_results.py` itself (merged 2026-12-05:
  its nested pytest got a private basetemp).
- The payload sweep's cost is the module-scoped payload-fleet build. Its code
  is in `dashboard/tests/_payload_fleet.py` and `dashboard/tests/conftest.py`,
  not the test module, so the test module's last change (2026-12-03, task 8398)
  dates nothing. The 247.334 s row was read on 2026-12-16. After that, tasks
  9802 and 9852 changed `_payload_fleet.py`, and task 9816 gave `conftest.py`
  the app-scoped CacheRegistry, all merged 2026-12-22. The filing's 227.837 s
  row ran on task 14871's tip (`deaa728ddf`, per its attempt-1 dispatch
  record), which holds all three. Task 15515 (merged 2026-12-26) has since
  changed `_payload_fleet.py` again: it re-seeded each root's pending count
  from live's on 2026-12-26 (dark-factory's 3,346 became 6,412), and
  `/tasks`, the anchored parametrization's endpoint, now serves the compact
  wire. That change postdates both payload rows, and its effect on the
  build's cost is not measured here.

No retirement is registered for these rows, because the archive no longer
holds them and a retirement would exclude nothing. On 2026-12-27 main's
`data/verify-logs/11543/` and `data/verify-logs/11825/` hold no files, and the
post-change run below kept no `ini_default` member at >= 227.84 s. Both
modules are still unmarked. The anchor comment's "the worst run is kept, never
the freshest" ranks rows measured on the code that sets the cost today. Rows
on replaced code do not compete. If a row above the 232.5 s that 1860 admits
recurs, the nightly files the `ini_default:1860` slot.

### Why re-size, not cheaper

- The breach is systemic: about 100 groups, not one test.
- Without the payload sweep the worst row is 176.996 s, which needs 1440. A
  cheaper payload-fleet build, or a payload-sweep anchor of its own, leaves
  `ini_default` in breach.
- The slot re-arms only on a re-size, so leaving 420 would blind the nightly
  to every later unmarked breach.

### Anchors

- `INI_DEFAULT_MEASURED_WORST_SECS` 45.48 -> 227.84.
- `required_ceiling_secs(227.84)` = ceil(227.84 x 8 / 60) x 60 = 1860 (the
  same for 227.837), so `[tool.pytest.ini_options].timeout` rises 420 -> 1860
  in all nine configs: shared, client-feed, cockpit, dashboard, escalation,
  fused-memory, orchestrator, sampler and the repo root. Admissible 232.5 s.
- Mirrors moved with it: `orchestrator/tests/_orch_helpers.py::PYPROJECT_DEFAULT_TIMEOUT`
  and CONTRIBUTING.md's `pytest-timeout-mirror` span.

### The never-narrow cascade

A timeout mark replaces the ambient budget rather than flooring it, so a mark
meant to loosen must be >= the ini default. Task 5442 raised the ini 300 -> 540
and task 5572 then raised `HEAVY_BARRIER_TEST_TIMEOUT` for this rule. Here
four marks rise to 1860, each a literal:

| constant | home | before | after |
|---|---|---|---|
| `HEAVY_BARRIER_TEST_TIMEOUT` | `orchestrator/tests/_merge_worker_drive.py` | 540 | 1860 |
| `STACKED_MERGE_WAIT_TEST_TIMEOUT` | `orchestrator/tests/_merge_worker_drive.py` (was `test_merge_queue.py`) | 2 x HEAVY = 1080 | 1860 |
| `HOST_CAPSTONE_TEST_TIMEOUT` | `orchestrator/tests/test_multihost_verify_integration.py` | 600 | 1860 |
| `DEEP_LANDING_SCENE_TEST_TIMEOUT` | `orchestrator/tests/_orch_helpers.py` | 1080 | 1860 |

- STACKED stops being 2 x HEAVY. That would be 3720 s, past the 2520 s
  `whole_tree_scan` ceiling the orchestrator leg is budgeted for. That leg's
  ceiling floor already equals its D17-capped 7200 s (task 14174 addendum), so
  a late hang under a longer mark would surface as an unattributed
  `infra_timeout` (task 8402). `TestStackedMergeWaitTimeoutConstant` pins it
  >= HEAVY, >= the ini default and <= `WHOLE_TREE_SCAN_TEST_TIMEOUT`.
- DEEP_LANDING's equality pin became a max. Its spawn derivation still prices
  the scene at 1080, and one pin held the constant equal to that while another
  held it >= the ini default. At 1860 no literal satisfies both, so
  `TestDeepLandingSceneBudget` now expects the larger of the two and names
  which binds.
- The `_sanctioned_timeout_names.py` mirror of HEAVY moved 540 -> 1860.

### cockpit's --timeout=300

cockpit's verify `test_command` was the only leg passing no `--timeout`, so
under verify its per-test cap was the ini default. At 1860 that cap would
outlast cockpit's 600 s leg budget, so a hung test would be killed by the leg,
unattributed. The leg now passes `--timeout=300` like its siblings, and
`tests/scripts/test_fallback_verify_config.py` drops its `TIMEOUT_GUARD_EXCLUSIONS`
carve-out, whose own deletion condition this met. This landed before the ini
moved, so no commit leaves cockpit unbounded.

### What does not move

- Every verify leg passes `--timeout=300`, which overrides the ini, so no
  verify-leg budget changes. The leg gate
  (`tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`)
  reads only registered spelled-through anchors, and none is added.
- `DEEP_GATE_SCENE_TEST_TIMEOUT` (1260, a spawn derivation) and
  `PYTEST_TIMEOUT` (960, a subprocess derivation) are not under the
  never-narrow rule and stay.

### The evidence floor

`evidence_floor_secs(registered_anchors())` is the least of each anchor's
min(recorded, admissible): 307.71 (`whole_tree_scan`), 280.12
(`bare_magicmock_repo_scan`) and now 227.84 (`ini_default`). It rises
45.48 -> 227.84. Remote runners ship only rows at or above it
(`orchestrator/src/orchestrator/leg_timings.py::case_timings_of`), and the
self-check keeps only those. By the function's contract a row below it can
neither breach an anchor nor raise a recorded worst, so no judging evidence is
lost. What is lost is diagnostic volume: an anchor line below now reads
"0 members, no member" when every member row is under 227.84 s, which does not
mean the population is empty. A later distribution probe that needs those rows
must read the local junit, not the shipped timings. The filing's own 227.837 s
row falls under the two-decimal floor.

### The cost

- A genuinely hung unmarked test in a bare local or agent run now surfaces
  after 31 minutes, not 7. Under verify it still surfaces at 300 s.
- A mark overrides verify's `--timeout=300` too, so the cascade's 74 mark
  sites each now run up to 1860 s under verify before pytest-timeout fires:
  51 `HEAVY_BARRIER` (was 540), 18 `DEEP_LANDING_SCENE` (was 1080), 4
  `STACKED_MERGE_WAIT` (was 1080) and 1 `HOST_CAPSTONE` (was 600). Eight
  workers (`-n 8`) give the 7200 s orchestrator leg 57600 worker-seconds.
  Spent on nothing but hangs, that is 30 hangs at 1860 s, against 106 at
  540 s. The leg's green work leaves far less: at W 5193.15 s (below), about
  2007 s per worker, room for one 1860 s hang per worker against three at
  540 s. A merge-lane regression that hangs more of them than that turns
  per-test failures, each attributed, into one unattributed `infra_timeout`
  (task 8402). `min_leg_budget_for_ceiling` provisions for one late hang, not
  many. This is the price of the never-narrow rule, and it is accepted here.

### What the nightly self-check reports after this merge

Measured 2026-12-27, launched 04:34:00Z and finished 04:36:58Z at load
98-115, by `scripts/timeout_headroom_selfcheck.py --project-root
/home/leo/src/dark-factory --dry-run`, exit 0. It ran with this branch's code:
main's `.venv` interpreter (CPython 3.13.9), with `scripts`, `shared/src` and
`orchestrator/src` imported from the task 15546 worktree. It read main's
archive and yamls; main was at 28bebeb50c at launch and at the end. A dry run
consults no escalation store. Verbatim:

    anchor whole_tree_scan: ceiling 2520s admits 315.0s; 0 members, no member (per runner: none), 0 censored, 0 timed out, 0 retired: ok
    anchor bare_magicmock_repo_scan: ceiling 2280s admits 285.0s; 4 members, worst 281.813s (tests.test_check_bare_magicmock_config.TestAllScannedTestDirsClean::test_every_scanned_tests_directory_exits_zero@bare_magicmock_repo_scan) (per runner: local 279.379s, laptop 281.813s), 0 censored, 0 timed out, 0 retired: ok
    anchor ini_default: ceiling 1860.0s admits 232.5s; 0 members, no member (per runner: none), 0 censored, 1 timed out, 0 retired: ok
    read 10586 junit runs (0 unreadable), kept 8 rows at >= 227.84s, 0 unresolved; remote runs: laptop 919, verify-trial 8221, 0 cut coarser than the read floor
    filed: []; skipped (slot has history): []

- `bare_magicmock_repo_scan` is unchanged by this task. Its worst, 281.813 s
  (laptop), sits 3.19 s under its 285.0 s admissible.
- Legs: every leg the run judged is ok or holds no anchored ceiling, except
  the orchestrator `leg_budget`, still a breach and untouched by this task.
  Its line, verbatim:

      leg orchestrator: budget 7200s, W 5193.15s (local) of 1083 judged green runs, 40 retired before 2026-12-14T23:11:58+00:00 (tasks 13878-13883 (orchestrator-suite trim programme), registered by 13848), holds whole_tree_scan 2520s, needs 7800: breach

## Task 15558 addendum (2026-12-27): ini_default re-sized to 1980 on the carried-forward 247.334 s row

### The question

esc-15546-2 asked for a ruling on the three worse rows that the task 15546
addendum lists under "Rows the archive no longer holds". That addendum rules to
stay at 1860 because each row predates a change to the code that sets its
cost. This addendum rules on each row separately, by measurement.

### Client-feed 253.96 s and 248.789 s: retired, not carried

Both rows come from verifies before task 11079 (`bce9dbed88`,
2026-12-05T04:03Z), which gave the end-to-end test's nested pytest a private
`--basetemp`, replacing the mechanism that set their cost. Task 8398
(`5a5a6aa0b2`, 2026-12-05T12:10Z) then marked the test `large`, which
client-feed's addopts deselect. The archive holds no row of that test. No
`RetiredMeasurement` is registered, because no archived row is left for one to
exclude.

### Payload sweep 247.334 s: carried forward, by measurement

The sweep's cost is the module-scoped payload-fleet build, paid by the
module's first test. A probe listed each dashboard-leg junit run's worst
`test_payload_budget_sweep` row in main's `data/verify-logs` (host
leo-MS-7C35, 2026-12-27T06:42Z; 95 non-drift runs, 2026-12-17T10:55Z to
2026-12-27T05:18Z). Runs are bucketed by junit stamp at the main merges of
task 9802 (`27b66b6e7c`, 2026-12-22T02:42Z), task 9816 (`c963df33b2`,
08:27Z) and task 15515 (`484451370b`, 2026-12-26T08:29Z). p90 is nearest-rank.

| bucket | n | median | p90 | max |
|---|---|---|---|---|
| before 9802 | 33 | 24.6 | 59.2 | 128.603 (task 7942) |
| 9802 to 9816 | 3 | 11.8 | 20.8 | 20.819 |
| 9816 to 15515 | 54 | 23.2 | 51.0 | 227.837 (task 14871), then 127.897 (task 14768) |
| after 15515 | 5 | 22.4 | 29.9 | 29.888 (all task 6579) |

The 19 drift re-verifies leave the picture unchanged (114 runs; worst before
9802 136.011 s, task 7528). The 2026-12-22 changes did not move the build's
cost; the tails are load, on both sides of them. Five runs from one task are
too few to judge task 15515. So the 247.334 s row is a tail of the same
population and carries forward: "the worst run is kept, never the freshest",
as task 5572 carried its prose-only 51.87 forward.

"Rows on replaced code do not compete" is not the rule. Read by file date it
retires the anchor's own 227.837 s row too, because task 15515 changed
`_payload_fleet.py` after it, and then no row remains. A change retires a row
when it replaces the mechanism that set the row's cost, the
`registered_retirements()` criterion, which the client-feed rows meet and the
payload rows do not.

### Anchors

- `INI_DEFAULT_MEASURED_WORST_SECS` 227.84 -> 247.34.
- `required_ceiling_secs(247.34)` = ceil(1978.72 / 60) x 60 = 1980 (the same
  for 247.334). Admissible 247.5 s, a 0.166 s margin over the row. All nine
  configs, `PYPROJECT_DEFAULT_TIMEOUT` and CONTRIBUTING.md's mirror span move
  1860 -> 1980.

### The never-narrow cascade

| constant | before | after |
|---|---|---|
| `HEAVY_BARRIER_TEST_TIMEOUT` | 1860 | 1980 |
| `STACKED_MERGE_WAIT_TEST_TIMEOUT` | 1860 | 1980 |
| `HOST_CAPSTONE_TEST_TIMEOUT` | 1860 | 1980 |
| `DEEP_LANDING_SCENE_TEST_TIMEOUT` | 1860 | 1980 |
| `_sanctioned_timeout_names.py` HEAVY mirror | 1860.0 | 1980.0 |

STACKED stays a literal: 2 x 1980 = 3960 is past the 2520 s
`whole_tree_scan` ceiling. All four stay <= 2520 and <= the 7200 s verify run
budget. The ini default and the marks move in one commit, so no commit leaves
a never-narrow pin red.

### The evidence floor

`evidence_floor_secs` rises 227.84 -> 247.34. Remote runners ship, and the
self-check keeps, only rows at or above it.

### The cost

- A genuinely hung unmarked test in a bare local or agent run surfaces after
  33 minutes. Under verify it still surfaces at 300 s.
- The cascade's 74 mark sites (51 `HEAVY_BARRIER`, 18 `DEEP_LANDING_SCENE`,
  4 `STACKED_MERGE_WAIT`, 1 `HOST_CAPSTONE`; re-counted with git grep) each
  run up to 1980 s under verify. The orchestrator leg's 57600 worker-seconds
  hold 29 hangs at 1980 s. At W 5193.15 s the room per worker is about
  2007 s: still one 1980 s hang per worker, with about 27 s to spare.

### What the nightly self-check reports after this merge

Measured 2026-12-27, launched 06:42:27Z and finished 06:44:56Z at load
71-81 (1-, 5- and 15-minute averages at launch), by
`scripts/timeout_headroom_selfcheck.py --project-root
/home/leo/src/dark-factory --dry-run`, exit 0. It ran with this branch's code:
main's `.venv` interpreter (CPython 3.13.9), with `scripts`, `shared/src` and
`orchestrator/src` imported from the task 15558 worktree. It read main's
archive and yamls; main was at 20be30c24a at launch. Verbatim:

    anchor whole_tree_scan: ceiling 2520s admits 315.0s; 0 members, no member (per runner: none), 0 censored, 0 timed out, 0 retired: ok
    anchor bare_magicmock_repo_scan: ceiling 2280s admits 285.0s; 3 members, worst 281.813s (tests.test_check_bare_magicmock_config.TestAllScannedTestDirsClean::test_every_scanned_tests_directory_exits_zero@bare_magicmock_repo_scan) (per runner: local 279.379s, laptop 281.813s), 0 censored, 0 timed out, 0 retired: ok
    anchor ini_default: ceiling 1980.0s admits 247.5s; 0 members, no member (per runner: none), 0 censored, 1 timed out, 0 retired: ok
    read 10391 junit runs (0 unreadable), kept 7 rows at >= 247.34s, 0 unresolved; remote runs: laptop 904, verify-trial 8044, 0 cut coarser than the read floor
    filed: []; skipped (slot has history): []

- `ini_default` now admits 247.5 s, and no kept member row reaches it.
- Legs: every leg the run judged is ok or holds no anchored ceiling, except
  the orchestrator `leg_budget`, still a breach and untouched by this task.
  Its line, verbatim:

      leg orchestrator: budget 7200s, W 5193.15s (local) of 1059 judged green runs, 40 retired before 2026-12-14T23:11:58+00:00 (tasks 13878-13883 (orchestrator-suite trim programme), registered by 13848), holds whole_tree_scan 2520s, needs 7800: breach
