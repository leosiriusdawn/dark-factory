# Tests-only task selection: a tests-only diff runs its touched tests and the repo-wide readers

Implemented by task 8400. Source: `plans/portfolio-review-2026-11-01/followups/test-selection.md`
§5.5 and §9 option 6.

## The question

Some projects register no module configs and declare one root `test_command`:
solar-challenge-platform (scp), solar-challenge (sc) and scoping-intake (si).
Every verify on those projects takes the fallback branch
(`orchestrator/src/orchestrator/verify.py::_build_fallback_config`). For a
configured `test_command`, that branch runs the command verbatim whenever the
task touches a test, conftest or test-data file. So 100% of their task-role
test legs ran the whole suite.

Measured over 593 scp, 704 sc and 449 si landings:

- About a third of landings are tests-only: scp 33.2%, sc 35.9%, si 33.4%.
  Between 45% and 58% touch no product `.py` file.
- On those landings the safe set (touched tests, repo-wide readers and new
  tests) is a median 0.20 to 0.28 of the project's test files. A product-code
  landing selects 0.88 to 1.00 of them anyway, so this rule targets only the
  tests-only share.
- Reds on these projects are not diff-caused. scp's 25 red merges come down
  to about 9 root causes, 64% of them one runner-sensitive SIGTERM pair. sc
  reds on 0.7% of merges and si on 0.9%.
- The merge gate keeps running the full suite, so a selection miss at task
  role is caught before landing. The expected saving is about 9 to 11
  host-minutes per landing on scp and 4 to 6 on sc, which is 16% to 19% of
  each project's verify host-minutes.

## The rule

`orchestrator/src/orchestrator/verify_tests_only_selection.py::apply_tests_only_selection`
decides. It is called from
`orchestrator/src/orchestrator/verify.py::_run_scoped_verification_body`'s
fallback branch, after the fallback floor and the marker widening, and only
when neither of them rewrote the pytest slot. Its checks run in order:

1. **Gates.** Role `task`, mode not `off`, and a fallback that is about to run
   `test_command` verbatim. If any gate fails, the run is unchanged and
   nothing is recorded.
2. **Tests-only.** Every declared file must sit under a test root: the
   pyproject's `testpaths`, or `tests` when there are none. One file outside
   the roots leaves the run unchanged.
3. **Declines.** In each case below the configured suite still runs whole,
   and the plan records `tests-only selection declined (<cause>: <detail>)`.
   The causes are the members of `DeclineCause`, in that module:
   - `blanket_trigger`: a declared `pyproject.toml`, `uv.lock`, `setup.cfg`,
     `pytest.ini`, `tox.ini` or `.python-version`, at any depth.
   - `conftest`: a declared `conftest.py`.
   - `test_helper`: a declared `.py` file that is neither a collectable test
     nor a conftest. Its importers are unknown.
   - `non_python_test_file`: a declared data or doc file under a root.
   - `unscopable_command`: the command is not one structured pytest run from
     the worktree root. A `cd`, a chain, another tool, a positional target or
     a `-c` config each makes it unscopable.
   - `unmodelled_pytest_config`: the governing config is not a pyproject with
     a `[tool.pytest.ini_options]` table, `testpaths` holds `.`, a glob or a
     path that leaves the worktree, or `testpaths` or `python_files` is empty
     or not a list of strings.
   - `unlistable_path`: a target path holds whitespace or a glob character, so
     a `python_files` pattern cannot name it literally.
   - `readers_unavailable`: git could not list the repo-wide readers.
   - `nothing_collected`: no touched test and no reader is collectable.
   - `all_deselected`: the command's `-m` expression deselects every target
     (`orchestrator/src/orchestrator/verify_plan.py::deselecting_expression_for_command`).
4. **Narrowing.** The run collects the touched tests, followed by the
   repo-wide readers.
   - The touched tests are the declared files that still exist and that the
     suite would collect. A new test file is declared, so it is a touched
     test. A deleted one still counts as a changed path but is not a target.
   - Both groups are kept only if they match the project's `python_files`.
     They are also dropped when an exclude this module can read covers them:
     `--ignore` and `--ignore-glob` in the command or its addopts, and the
     literal `collect_ignore` and `collect_ignore_glob` lists of the conftests
     on the path to each target.

The plan file records a narrowed run as `file_scoped`. Its `scoped_targets`
list the targets, and `kept_by` marks each one `touched_kept` or
`repo_wide_kept`. The record reaches the persisted plan through
`orchestrator/src/orchestrator/verify_plan.py::PytestSlotRewrite`, and
`orchestrator/src/orchestrator/verify_plan.py::task_selection_record` reads it
as `ran_narrowed`. The merge role is never narrowed.

## Why `-o python_files`, not positional targets

The narrowed command is the configured command with
`-o 'python_files=<target> <target> ...'` appended. Every other flag is kept,
including `-m`, `-n` and `--ignore`. The uv sync flags are peeled off before
parsing and restored afterwards
(`orchestrator/src/orchestrator/uv_run_sync_flags.py::peel_uv_run_sync_flags`).

Naming files positionally would be wrong here. A pytest 9.0.3 experiment
showed that explicit file arguments bypass `--ignore`, a conftest's
`collect_ignore` and `python_files`: the full suite ran 1 test, and the same
files named positionally ran 4. sc's `tests/conftest.py` sets
`collect_ignore = ["e2e", "interpreter_matrix", "css_build", "newest_releases"]`,
so positional targets could run suites its gate never runs and fail
falsely. The `python_files` override instead leaves `testpaths`, `--ignore`,
`collect_ignore` and `-m` in force, and limits collection to the named files.

The override replaces the project's own `python_files`. That is why
candidates are first filtered by the project's patterns: the run never
collects a file the configured suite would not.

## Why repo-wide readers

A tests-only diff leaves product code unchanged, so it can change the result
of only two kinds of test: the tests it touches, and the tests that observe
the tree itself. The second kind includes a test that globs for every test
module, counts files, lists the index with `git ls-files`, or anchors on the
repo root.
`orchestrator/src/orchestrator/repo_wide_readers.py::REPO_WIDE_SIGNATURE` is
the fixed-string signature of such a test. The module greps the committed HEAD
tree for it and caches the answer by tree. Over-inclusion only adds tests to
the run.

The grep covers the roots pytest collects from. With `testpaths` declared,
those are its entries. With no `testpaths`, or no pytest config at all,
pytest collects from the worktree root, so the grep covers the whole tree: a
reader such as `scripts/test_layout.py` is still selected when its name
matches `python_files`. The tests-only check in step 2 still uses `tests` as
its root in that case.

Tests that read docs need no rule of their own. A declared doc outside the
test roots makes the diff not tests-only, and one inside the roots declines
as `non_python_test_file`.

## The changed set is the declared files

The changed paths are the task's declared files, not a git diff. The
dispatcher derives them and ships them in the task verify spec, so a remote
host never diffs against a main ref it does not maintain. An undeclared
source edit is therefore invisible to this rule. The full merge gate catches
it, as it does for projects with module configs.

## Residual risks

- **rc=5 from an unmodelled collection rule.** If every target is excluded by
  a collection rule the advisory filter does not model, the narrowed run
  collects nothing and exits 5. Unmodelled rules include `norecursedirs`
  (pytest's default skips `.*`, `build` and `dist`, which a whole-tree reader
  grep can reach), a computed `collect_ignore` and a `pytest_ignore_collect`
  hook. That task verify reads red although no test failed.
- **rc=5 from function-level marks.** The `all_deselected` check reads only
  module-level and class-level marks. Suppose every test function in the
  targets carries a mark that the command's `-m` deselects, and no reader
  survives the filter: for example a new file whose functions are each
  `@pytest.mark.slow` under `-m 'not slow'`. The narrowed run then
  deselects everything and exits 5. The task verify reads as a
  `no_tests_ran` red, although the full suite would pass.
- In both rc=5 cases, setting the project back to `log` restores the full
  suite while the rule is extended.
- **A test importing another test module.** A touched collectable test that
  another test file imports is not followed to its importer. The merge gate
  catches the miss.
- **A tree walker the signature does not spell.** It is not selected, and the
  merge gate catches it.

## Rollout and the knob

The rule is behind `verify_task_tests_only_selection`, which takes `off`,
`log` or `on` and defaults to `off`.

- `off`: nothing changes.
- `log`: the configured suite still runs. The plan's pytest reason records
  what the rule would have run, or why it declined.
- `on`: the narrowed command runs.

The knob is green-tier and is read fresh at each verify (`OPERATIONS.md`,
config reload). It is set in each project's `dark-factory-orchestrator.yaml`.
The dispatcher's value rides `TaskVerifySpec.tests_only_selection`
(`orchestrator/src/orchestrator/task_verify_spec.py::apply_task_verify_spec`),
so a remote verify host follows the dispatching project, not its own config.
scp and sc run task verify remotely.

The plan is to run scp, sc and si in `log` for one week. Then read the
reasons in the archived plan files, `data/verify-logs/<task_id>/attempt-N.plan-<ts>.json`
(`OPERATIONS.md` §"Reading the verify artefact archive"), and switch each
project to `on` once its evidence holds up.
