# Per-module verify budgets: the module-independent rules

Every module config (`<module>/orchestrator.yaml`) that declares
`verify_command_timeout_secs` carries a PER-MODULE VERIFY BUDGET block. That
block holds what is specific to the module: its run table and provenance, its
worst green run W, its own arithmetic, its RAISE-TOGETHER pin and its GATED-BY
line. The rules below are the same for every module, so they live here once
(task 5280, hoisted from the copies task 3835 found drifting). They name
config keys and symbols, never a key's current value: the values are
operator-tunable, and a restated value is the copy that drifts.

## (a) Per-command scope

`verify_command_timeout_secs` bounds each leg on its own: the test, lint and
type commands are each timed against the whole budget, never summed
(`orchestrator/src/orchestrator/verify_budget.py::resolve_verify_timeout`, applied per
command by `verify.py::run_verification`).

## (b) The cold cascade

A module that leaves `verify_cold_command_timeout_secs` unset does NOT get its
warm budget on a cold verify. `verify_budget.py::resolve_verify_timeout` resolves a
cold verify in this order:

1. on a merge verify (always cold, `merge_cold=True`),
   `merge_verify_cold_command_timeout_secs`, shipped by
   `orchestrator/src/orchestrator/defaults.yaml` and invisible to a reader of
   the root config alone; it wins even over a module's own cold key;
2. the module's own `verify_cold_command_timeout_secs`;
3. `dark-factory-orchestrator.yaml::verify_cold_command_timeout_secs`;
4. the warm value, only when every cold key above is unset.

So a module with no cold key is bounded on a cold run by the cold keys, not by
its warm budget. Gated by assertion (f) of
`tests/scripts/test_module_verify_budgets.py::test_module_carries_its_own_measured_verify_budget`
and by
`tests/scripts/test_scripts_module_config.py::test_scripts_module_cold_verify_falls_through_to_the_root_cold_ceiling`.

## (c) Retries multiply a task-path hang

`verify_timeout_retries` (`orchestrator/src/orchestrator/defaults.yaml`) re-runs a
pure-timeout failure: the attempt loop in `verify.py` stops only on
`attempt.passed or not attempt.pure_timeout_failure or retries >= max_retries`.
On the task path a genuine hang therefore costs up to
`(verify_timeout_retries + 1) x` the module budget before it surfaces. The merge
verify passes `max_retries=0` and pays the budget once; review Phase 1 retries
at most once (rule (h)).
A narrowing ratio between two budgets is unaffected: the multiplier divides out.

## (d) The full gather and the admission slot

`verify.py::run_full_verification` gathers every registered module leg at once.
A hand-measured sweep that ran fewer legs concurrently is a lower bound on that
shape, not a reproduction of it. Two mechanisms bound the gap, and no budget
credits either:

- `orchestrator/src/orchestrator/verify_plan.py::derive_verify_plan` scopes most
  verifies to the modules a change touches, so the all-module gather is the
  exception;
- on the task and background roles the pytest leg waits for a
  `shared.verify_admission` slot (`verify_admission_task_slots`), and that wait
  is taken before the timeout clock starts. The merge role is not gated.

An archive W (rule (e)) is a production run and needs no such caveat. For a W
still taken from a hand sweep, the residual is an assumption the historical
2.6x multiple absorbed; if such a leg times out under a full gather,
re-measure rather than trusting the multiple.

## (e) Sizing

W is the leg's worst GREEN run on record, of any role and any command the leg
runs, never the mean. The one ruled way an old run stops counting is a
registered leg-run retirement
(`scripts/timeout_headroom_selfcheck.py::registered_leg_retirements`; rules in
OPERATIONS.md, "Timeout headroom self-check (01:30)", Check 2). This host shows a ~3x spread for a byte-identical command
on a byte-identical tree, which is load, not suite variance. Loadavg does not
predict wall clock here, so a figure cannot be normalised to a clean host.

Re-measure by
`scripts/timeout_headroom_selfcheck.py --dry-run --project-root <main checkout>`
(OPERATIONS.md, "Timeout headroom self-check (01:30)"), never by scaling an old
W by a test-count ratio. Archive records age out after about seven days, so a W
that drops between two dry-runs means records left the window, not that the
suite got faster: the recorded W is the all-time worst and does not fall,
except by a registered leg-run retirement.

The key declares the larger of the two gated floors:
`max(min_budget(W), min_leg_budget_for_ceiling(W, ceiling))`
(`scripts/verify_budget_policy.py::min_budget`,
`shared/src/shared/testing_ceiling_anchors.py::min_leg_budget_for_ceiling`), and
stays strictly below the repo-root warm ceiling. The 2.6x multiple and the 600s
absolute floor are task 3473's historical sizing habits, recorded in older
blocks; they are not gates.

## (f) The ceiling floor

A leg whose tests hold an anchored per-test ceiling (the longest one, by
`shared/src/shared/testing_ceiling_anchors.py::longest_spelled_ceiling`) must
budget at least `min_leg_budget_for_ceiling(W, ceiling)`. Below it, verify kills
the leg before the test's own backstop fires, and an attributable hang becomes
a retried, unattributed infra_timeout (task 8402). `min_budget(W)` is about 2W
and this floor about W plus the ceiling, so this floor binds while W stays below
about the ceiling. Gated by
`tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`.

## (g) Raise together

When a re-measure moves W, re-record W in the module's guard table and raise the
module's `verify_command_timeout_secs` to the floor of rule (e) in the SAME
commit. Never widen one without the other. Each module block names its own
table entry; most are in
`tests/scripts/test_module_verify_budgets.py::MEASURED_MODULE_SUITE_WORST_SECS`.
A raise past ruling D17's ceiling
(`scripts/verify_budget_policy.py::CENSUS_FLOOR_REFUSAL_CEILING`) is
not made: escalate instead.

## (h) Review Phase 1

A review checkpoint's Phase 1
(`orchestrator/src/orchestrator/review_phase1.py::run_phase1`) runs the full
gather of rule (d) under role `background`. Task 15583 decided two things about
its budget.

**It has no command timeout of its own.** Each leg gets its module's
`verify_command_timeout_secs`, and with `verify_clock_stop_enabled` set, the
waits the leg marks do not count against it. Clock-stop works only on a streamed
leg, so every Phase 1 leg streams to a file named by
`orchestrator/src/orchestrator/leg_logs.py::LegLogs`. The kills that raised the
question came from charging those waits to the budget, not from a budget measured
to be short: reify's green test leg of 2026-12-27 took 6329 s, 824 s of it marked
waits, so about 5505 s would have counted. How much of the earlier kills was
waiting is unknown, because their output was discarded. Raising a budget already
at rule (g)'s ceiling (the project-wide one and the `orchestrator` module's)
would also cross it; every other module's budget sits below it. And reify's
`docs/prds/offline-deep-test-lane.md` ("Why the re-size, and not either remedy
DA6 originally offered", item (b)) left higher walls for a background run to a
human ruling. It weighed a far larger raise, but its reason holds for any: one
hung heavy test stalls the run for the whole wall.

**A pure timeout is retried at most once**
(`review_phase1.py::_MAX_TIMEOUT_RETRIES`); a lower `verify_timeout_retries`
still applies. In the `verify_admission_plan` events of dark-factory and reify up
to 2026-12-29, five Phase 1 module legs were rerun after a timeout. The first
retry reached a verdict in three (two green, one red) and was killed again in
two. A second retry ran once and reached a red about 5.9 h after the first grant.
Each retry can hold a slot of the admission pool it shares with task verifies for
a whole budget, and a killed run now reports its last output without one. It is
reported even when its retry reaches a verdict.

If the logs of killed legs later show unmarked work filling the whole budget,
that is the evidence for a raise, to be made or escalated as rule (g) says.
