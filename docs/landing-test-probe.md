# The landing test probe

After a landing, the probe runs the PRE-edit versions of the test functions the
landing edited against the LANDED source, and records which of them fail
(task 12338). A failure says the landing could not have merged with its tests
left as they were. Whether that was a legitimate behaviour change or a
weakened test is left to whoever reads the rows. The probe labels nothing.

Code: `orchestrator/src/orchestrator/landing_probe/` (one module per job; the
pass is `landing_probe/probe.py::run_landing_probe_pass`). Config: the
`landing_test_probe:` group, `landing_probe/settings.py::LandingTestProbeConfig`.

## What one pass does

1. It reads the project's landings from runs.db through
   `shared/src/shared/quality_series/landings.py::landings`. Train members that
   share a merge sha (`Landing.unit_id`) become one landing. A late claim, a
   task whose done event names a sha an earlier landing already claimed, is
   dropped: the sha's change and its row belong to that earlier landing, and
   the late task id is not added to the row's `task_ids`.
2. It keeps the landings within `lookback_days` that the store has not settled.
   A settled landing has any row whose status is not `error`, or an `error` row
   with `max_attempts` attempts. It takes the oldest `max_landings_per_pass` of
   them; the rest count as `deferred_over_limit` and wait for the next pass.
3. Per landing, `landing_probe/landing_diff.py` diffs the landing's merge
   against its base (`Landing.base_sha`). It follows renames, and
   `landing_probe/function_shapes.py` names each test function present on both
   sides whose decorators, arguments or body changed. Editing only its
   docstring, comments or layout is not a change. A function moved into another
   class, or into another file that git does not pair as a rename, is a delete
   plus an add, and is not run.
4. With modified functions, it checks the merged tree out in the pass's one
   scratch checkout, a `git clone --shared --no-checkout` of the project,
   reset per landing and removed when the pass ends. It runs `provision_command`
   in the checkout, puts each modified test file back to its pre-landing text
   at its landed path, and runs the modified functions in one nested pytest
   per pytest root. The run carries the defect plugin
   (`shared/src/shared/_pytest_inject/_df_defect_plugin.py`), and each
   function's outcome becomes one result row.

## It never gates or delays a merge

The probe is the harness BackgroundService `landing-test-probe`, registered
only when `landing_test_probe.enabled` is set. Like the other gated sweeps it
runs on its own interval, touches neither the merge queue nor any merge
worktree, and only backs off when a pass fails. Its children run at background
priority (`nice 19` and `ionice` idle, via
`shared/src/shared/verify_admission.py::nice_prefix`) under a private pytest
temp root. Each pass holds a non-blocking `flock` on
`data/orchestrator/landing_test_probe.lock`, so a second pass, the CLI's
included, skips with `skipped_reason: in_flight` rather than waiting. A pass
that cannot read the landings skips with `skipped_reason: landings_unreadable`,
the error in `skipped_detail`, and logs it at WARNING. The values are
`probe.py::PassSkip`.

## Missed landings are caught up

Each pass re-reads runs.db and probes every landing in the window that has no
settled row. A landing missed while the orchestrator was down, or one whose
runs.db event trailed the ref update, is found by the next pass. An outage
therefore costs only latency, up to `lookback_days`. A landing older than that
is never probed.

## The store

`data/orchestrator/landing_test_probe.db`
(`shared/src/shared/project_layout.py::landing_test_probe_db`), beside the
per-test outcome store `verify_outcomes.db`. Code:
`landing_probe/store.py::LandingProbeStore`.

| Table | One row per | Key |
|---|---|---|
| `landings` | probed landing: `base_sha`, `task_ids` (JSON array; a train names every member), `landed_at`, `probed_at`, `status`, `detail`, `modified_functions`, `support_files_changed`, `wall_secs`, `attempts` | `merge_sha` |
| `results` | pre-edit test function run for a landing: `file_path` (landed path), `old_path` (pre-edit path), `outcome`, `exc_type`, `message` (the failure's first line), `module`, `symbol` | `(merge_sha, function_id)` |

`function_id` is `<repo-relative file path>::<qualname>`, with no parameters.
That is the form of `verify_outcomes.db`'s `test_node.function`, so the two
stores join on it. A parametrised function is one row, carrying the worst
outcome across its cases.

### Landing status

- `probed`: the pre-edit functions ran. The results are its rows.
- `no_modified_tests`: the pass ran and the landing edited no test function.
  Nothing to run.
- `unmeasurable`: the landing has no base sha, because its sha is off main's
  first-parent line. (A late claim gets no row of its own; see "What one pass
  does".)
- `error`: git, the provision command, a pytest run that left no outcome
  file, or a file error. `detail` names it and `attempts` counts it. Later
  passes retry it until it reaches `max_attempts`.
- No row: the probe never ran on that landing. The landing may be outside the
  window, the probe may be disabled, or the pass may not have reached it yet.

### Result outcome

`passed`, `failed`, `errored`, `could_not_collect`, `skipped`, `no_result`.
The broken outcomes are `failed`, `errored` and `could_not_collect`
(`store.py::BROKEN_OUTCOMES`). `no_result` means pytest produced no record
for the function. That includes a function the project's own `-m` filter
deselects: orchestrator's addopts deselect `large` and `host` tests, so their
pre-edit versions show `no_result`, not a verdict.

## What a broken result says, and what it does not

A broken pre-edit test would have blocked the landing if it had been left
unedited. Its `exc_type`, `message`, `module` and `symbol` hint at why:

- an `ImportError`, an `AttributeError` on a private symbol, or a missing
  `patch` target points at a test pinned to the implementation, which the
  landing refactored;
- a value assertion is ambiguous. It may be a real behaviour change the test
  rightly followed, or a test weakened to pass.

No row is labelled either way. That reading is the consumer's.

`support_files_changed` counts the landing's changed `conftest.py` files and
other `.py` files under a `tests` or `test` directory. Such a change can alter
what the pre-edit tests see without editing them, and the probe cannot tie it
to one function, so it is counted per landing.

## Reading it

```bash
uv run --project orchestrator orchestrator landing-probe landing <merge_sha>   # the row and its results, one JSON object
uv run --project orchestrator orchestrator landing-probe tests [--file PATH]   # one JSON line per test function
uv run --project orchestrator orchestrator landing-probe files                 # one JSON line per test file
uv run --project orchestrator orchestrator landing-probe exceptions            # broken results per exception type
uv run --project orchestrator orchestrator landing-probe run [--limit N]       # one pass now, enabled or not
```

Each takes `--config` (or `ORCH_CONFIG_PATH`). `run` is a manual pass or a
backfill, under the same lock as the service.

## Knobs (`landing_test_probe:`)

Each key's default is its `Field` in
`landing_probe/settings.py::LandingTestProbeConfig`; its type and reload tier
come from
`uv run --project orchestrator orchestrator describe-config-key landing_test_probe.<key>`.

| Key | Meaning |
|---|---|
| `enabled` | register the service |
| `interval_secs` | seconds between passes |
| `lookback_days` | older landings are never probed |
| `max_landings_per_pass` | landings one pass probes |
| `max_attempts` | attempts before an `error` landing is settled |
| `provision_command` | shell command run in the scratch checkout after each checkout, without the orchestrator's venv selection or account-pool tokens |
| `pytest_command` | argv prefix of the nested pytest |
| `run_timeout_secs` | per nested pytest; its process group is killed past it |

The off switch is `enabled: false` plus a restart. The store is kept, and
probing resumes from the window when it is turned back on.
