# The task-role pytest floor: narrowed to touched tests plus the guard family

Decided by Leo on gate 5702, 2026-10-20. Implemented by task 7253.

## The question

At `role='task'`, a diff that touches production code under a module fires the
task-3294 floor (`orchestrator/src/orchestrator/verify_plan.py::_derive_module_runs`,
arm 3). Before this ruling the floor ran the owning module's full pytest suite.
The gate's evidence was all from `orchestrator`, and it had three parts:

- the floor fired on 170 of 375 orchestrator task-role plans;
- the orchestrator merge leg takes 482 s;
- the floor made one out-of-scope catch, and a whole-tree guard test made it.

## The decision

At task role the floor runs the diff's touched collectable tests plus the owning
module's **whole-tree guard family**, as one FILE_SCOPED run. That family is
every test module whose module-level `pytestmark` carries the
`pytest.mark.whole_tree_guard` enrolment marker. Membership's single home is
`shared/src/shared/whole_tree_guard_family.py`:
`::is_whole_tree_guard_module` decides it.

A module's family is drawn from every path its own test_command collects: the
pytest targets, resolved against the command's working directory, or
`<prefix>/tests` when the command names none. So the family is drawn from the
paths the module's own test_command names, and the scripts leg's family spans
both scripts/tests and tests/scripts. Two cases reach past what that command
collects: a command naming no target falls back to the `<prefix>/tests`
convention, while pytest itself collects from its testpaths or rootdir; and a
`file.py::node` target contributes the whole file, not only the named node. The enumeration's home is
`orchestrator/src/orchestrator/verify_plan.py::whole_tree_guard_family`. The
narrow merge gate (docs/narrow-merge-gate.md) still enumerates each module from
its own prefix: it runs every module, so it already runs the tests/scripts
guards under the tests/scripts leg.

Enrolment sets no timeout; the per-test ceiling is a separate axis, sized by
need. A member that sweeps a tree carries the sweep ceiling,
`shared/src/shared/testing_ceiling_anchors.py::WHOLE_TREE_SCAN_TEST_TIMEOUT`.
Every other member runs at the ordinary default. Every leg must budget at
least `shared/src/shared/testing_ceiling_anchors.py::min_leg_budget_for_ceiling(W, ceiling)`,
where W is its recorded worst green run and the ceiling is the longest
anchored one its tests spell. That way the ceiling fires before verify kills
the leg. The gate is
`tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry`.

The full-suite floor survives as the fallback in two cases:

- the module has no guard family (no lister was passed, or none was found);
- the module's own `-m` deselects the entire narrowed selection.

Its reason then ends ` — not narrowed: <why>`.

The merge screen checks the tests/scripts module owns (task 12420) still run in
that module's own slot, so a scripts production diff runs those few modules in
both legs.

The never-cached leg: on every task-role production diff, every module that
declares `verify_cache: never` (today tests/repo_guards) joins the verify and
runs its full suite. A production diff is one that touches a non-test `.py`
file under a module in the verify's set. Task 5654 moved the whole-tree gates
into tests/repo_guards, which no other module's test_command collects, so no
family enumeration reaches them; this rule runs them instead (task 9592). Its
trigger has one home, `orchestrator/src/orchestrator/verify_plan.py::_never_cached_trigger`,
which both `::with_demanded_modules` (adds the module) and
`::derive_verify_plan` (plans its full suite) ask.
The flag rides `orchestrator/src/orchestrator/verify_spec_shared.py::VerifyCommand`,
so a verify host plans the leg too, even under the merge screen's kill switch:
it does not depend on the manifest `TaskVerifySpec.merge_screen_manifest`
carries (task 13954). The price is one serial pytest process. Its in-session
wall on verify-trial was median 44 s, p90 83 s and max 101 s (n=38 merge-role
runs, 2026-12-01..14), and legs run concurrently, so it adds no wall time when
the task's own longest leg is longer. It runs on every production diff, not
only on a diff touching a tree some gate reads, because the first_party_tree
gates read every first-party `.py` file. Two diffs still skip it: a test-only
diff (task 12423) and a diff whose source no module owns, which takes
verify.py's case-(b) fan-out. `merge_test_schedule.gate_only_modules` still
lists tests/repo_guards, so every scheduled merge runs its files; changing that
is Leo's ruling (plans/rotating-merge-test-schedule-prd.md, decision L6). Task
8503's per-leg family enumeration is a separate mechanism.

Merge role is unchanged. Under `merge_verify_breadth: full` the merge gate still
runs the full suite.

## Why it is safe

- **The merge gate re-runs the full suite.** The narrowing moves where a
  cross-consumer red is caught. It does not change whether the red is caught.
- **The only measured task-role catch was a guard test**, and the guard family
  still runs.
- **Scanners ⊆ family is enforced**, by two mechanisms. For orchestrator,
  `orchestrator/tests/test_whole_tree_scan_timeout_guard.py` turns red on any
  detected `rglob`/`glob('*.py')` scanner that `is_whole_tree_guard_module`
  does not admit; the same check covers every module that consumes the shared
  tree pass (`orchestrator/tests/_tree_scan.py`), so a guard that stops globbing
  privately and joins the pass cannot drop out of the family either. For
  fused-memory, shared, scripts/tests, tests/scripts and tests/repo_guards,
  each tree's `test_repo_wide_guard_family.py` instance of
  `shared/src/shared/testing_repo_wide_tests.py::judge_repo_wide_family` turns
  red on any repo-wide test module outside the family. Without these checks a
  new scanner would silently drop out of task-role verify.
- **Each leg narrows on the real tree.**
  `tests/scripts/test_task_role_floor_narrows_every_leg.py` derives the
  task-role plan of the orchestrator, shared, fused-memory and scripts legs
  from the real module configs, and pins that none of them falls back to the
  full suite. The scripts leg's narrowed selection is pinned to include
  tests/scripts guards as well as scripts/tests ones.
- **Coverage stays monotone in the diff.** A co-committed test only adds a
  target. That is the property task 3294 restored.

## What every task verify records

Each `workflow_verify` row carries a `selection` block: what that verify's
test selection did with each test file, and why. Its shape is
`orchestrator/src/orchestrator/verify_selection.py::TaskSelectionRecord`, and
`orchestrator/src/orchestrator/verify_selection.py::selection_of` is its only
decoder; readers never re-derive a selection from the plan.

- Each module's test leg ran in full, ran narrowed, was replayed from the
  verify cache, or did not run.
- Only a narrowed leg lists its files, each with the reason the floor kept it:
  `touched_kept` for a touched test, `repo_wide_kept` for a guard-family member
  or a merge-screen check, none for a consumer test of a touched behavioural
  artifact. Any other file of that leg decodes as `narrowed_out`.
- The selector is `task-floor-v1` in mode `off`: the floor above is the whole
  selection. Task 8396's history selector fills `graph_sha`, `wf_days` and
  `would_skip` when it lands.

Merge-gate red nodes are attributed to the task verify before them, and to
their cause, in runs.db's `red_node_attribution` table
(`orchestrator/src/orchestrator/red_node_attribution.py`).
`uv run python scripts/selection_recall_weekly.py --project-root <root>`
refreshes that table and renders the weekly change-recall report that task
8396's governor and task 8397's gate read. Its module docstring defines each
metric.

## When to revisit

Revisit whether to re-widen once the verify-result cache is live at task role
(tasks 5653 and 5657). Restoring the full suite means changing one function:
`orchestrator/src/orchestrator/verify_plan.py::_task_role_production_pytest_run`.
