# Pilot: recording during the ordinary run, and charging load-time work to the file that did it

Measurement seat, 2026-12-08, on the scratch clone at commit 77417b (CPython 3.13.9, coverage 7.13.5). Scratch only; nothing in the main checkout was touched or run.

## In short

- **The function tracer is about as cheap as running the tests without recording.** Over 10 rounds on four modules it cost 1.03 times the CPU of an unrecorded run. The recorder as built cost 2.42 times. So the tracer costs about 0.43 times what the recorder as built costs. (Rule: user plus system CPU seconds from `/usr/bin/time`, summed over every round of `sampler`, `escalation` and `shared` in full and a fixed sample of about 2,785 `orchestrator` tests, then divided by the same sum for the unrecorded runs. The average of the per-module ratios is 1.07 and 2.28.)
- **Adding today's access observer (the open, listing and stat patches) without coverage** costs 1.16 times an unrecorded run (same rule), against 2.42 times for the recorder as built.
- **Nothing failed.** No test's outcome changed in any arm.
- **The function tracer missed nothing that coverage saw, when the two ran in the same process.** In joint runs of 200 random tests per module, 0 tests had a function coverage saw run that the tracer did not report. Over every test of those runs, the only misses were 5 of 3,696 `escalation` tests. All five were the same kind: a server thread that an earlier test started and that was still running in the same function.
- **Once the A7.3 reclassification is applied, charging each refused load-time access to the file whose top-level code made it leaves 5.2% of tests (3.2% of test time) blocked at load** outside `fused-memory`. Under today's rule, where one refusal blocks every test of the process, 87.9% of tests (89.7% of time) would stay blocked under the same reclassification. (Rule: the population is the tests and times in the production junit files of the 2026-12-06 merge verify. A test is blocked when its file's static import closure, conftests included, contains an owning file.)
- **`fused-memory` stays fully blocked either way.** Its conftest reaches `backends/mem0_client.py`, whose import reads `~/.mem0/config.json`. Counting `fused-memory` too, the shares are 34.3% of tests under the any-import closure and 17.4% if only imports that run at load count.

---

## Part 1. Tracer cost

### The plugin and what it records

`<scratch>/observe/plug/dfobserve.py` (the full code is at the end). It holds its own `sys.monitoring` tool id (3 or 4, whichever is free) and registers two events:

- **`PY_START`.** The callback records (file, qualified name, first line) when the file is under the clone and outside `.venv`. It always returns `DISABLE`, so each code location reports once.
- **`PY_RESUME`, also registered.** Without it, a generator or coroutine started in an earlier test and resumed in this one would not be reported (the probe shows this).

At the start of each test, before its setup, a `tryfirst` wrapper on `pytest_runtest_protocol` switches to that test's set and calls `sys.monitoring.restart_events()`. Everything before the first test goes to a set called `<before>`: plugin import, conftests and collection. Each process writes one JSON file per worker at `pytest_unconfigure`.

**Added after the cost runs: `PY_THROW`.** It is behind `DF_OBSERVE_THROW=1` and was off in every cost arm. The agreement check found that a coroutine cancelled in a later test is reported by neither `PY_START` nor `PY_RESUME`. Its `finally` block runs on a `throw` (see the probe). `PY_THROW` cannot be disabled, so its callback reports on every throw. Throws are rare, but its cost was not measured.

### The probe

Folder: `<scratch>/observe/probe/`. Results are in `result.txt` and `result-throw.txt`. It runs three tests on a two-file package.

| Case | Reported in |
|---|---|
| `shared_fn` run in test 1 and again in test 2 | test 1 **and** test 2 |
| `collect_time_fn` run at collection and again in test 3 | `<before>` **and** test 3 |
| a generator started in test 1 and resumed in test 2 | test 1 and test 2 with `PY_RESUME`; test 1 only without it |
| a thread started in test 1 that calls `thread_target` during test 2 | `thread_body` in test 1; `thread_target` in test 2 (the hook is per interpreter, so it sees every thread) |
| a thread looping in one function (`spin`) through tests 2 and 3 | test 1 only: a frame that never returns does not start again |
| a generator closed and a task cancelled in test 2, each running a `finally` | with `PY_START`+`PY_RESUME`, only their callees appear in test 2; with `PY_THROW` added, the generator and coroutine themselves appear too |

### Arms and selections

Every run used `nice -n 19` and `-n 3` (the xdist controller and three workers), one run after another. The environment matches `trace_run.sh`: `DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off`, with `VIRTUAL_ENV` unset.

| Arm | What runs |
|---|---|
| A, plain | the module's test command; no recording |
| B, as built | coverage's C tracer from interpreter start, with per-test contexts, plus the plugin's access observer in record mode (`DF_VERIFY_CACHE_RECORD=1`, `COVERAGE_PROCESS_START`); `DF_TRACE_DIR` unset |
| C, function tracer | arm A plus `-p dfobserve` |
| D, tracer plus observer | arm C plus record mode with a scratch stand-in for coverage: the access observer runs as built (collection and per-test patches, classification at phase close, shard written) and no line tracer starts |
| E, joint (agreement check only, not a cost arm) | arm B plus `-p dfobserve`, in the same processes |

**What I changed in the clone's plugin copy**, all inert unless their variable is set. The full diff of the copy, including the earlier session's trace patches, is in `<scratch>/observe/clone-plugin-scratch.diff`.

1. `_startup_coverage()` returns a new `_ScratchNoCoverage` object when `DF_SCRATCH_NO_COVERAGE=1`. The object's `switch_context` and `stop` do nothing, and `get_data().measured_files()` returns `[]`. This is arm D.
2. The scratch trace's stack depth, which was fixed at 60, reads `DF_TRACE_DEPTH` (default 60). This was for the live run in the last section.

**Selections**

- `sampler`, `escalation` and `shared`: every test of the module's command.
- `orchestrator`: 3,000 node ids drawn with seed 20261208 from a `--collect-only` of the module (47,197 collected). The list is `<scratch>/observe/analysis/orchestrator-sample-3000.txt`.
  - The command's `tests/` argument was replaced by the sample's 828 test files, and `-p dfselect` kept only the listed ids.
  - **2,785 of the 3,000 ran.** The other 215 sit in `xdist_group` files, mostly `test_code_default_hatch_guard.py`. xdist's `loadgroup` renames their node ids (`…@group`) before my selector reads them, so they were deselected in every arm alike.
- `fused-memory` was not run.

### Table

The figure is user plus system CPU seconds of the whole process tree `/usr/bin/time` waited for (uv, the controller and three workers). The ratio is to arm A of the same round. `skip` counts xfails, which junit reports as skipped. The load average when each arm started is in `runs/log-batch*.txt`. It ranged from 22 to 183 on 32 cores, and arm A of `escalation` swung from 144 to 214 CPU seconds between rounds. Rounds r3 of `sampler` and `escalation`, and r2 of `orchestrator`, ran in the order D, C, B, A, to offset drift in load.

| Module | Round | Passed / failed / skipped (every arm) | A cpu | B cpu (×A) | C cpu (×A) | D cpu (×A) |
|---|---|---|---|---|---|---|
| sampler | r1 | 385 / 0 / 0 | 5.9 | 12.1 (2.04) | 6.3 (1.06) | 7.4 (1.26) |
| sampler | r2 | 385 / 0 / 0 | 6.6 | 13.0 (1.97) | 7.0 (1.06) | 8.0 (1.21) |
| sampler | r3 | 385 / 0 / 0 | 9.2 | 19.9 (2.16) | 10.1 (1.10) | 13.3 (1.44) |
| escalation | r1 | 3,694 / 0 / 2 | 143.9 | 380.1 (2.64) | 205.2 (1.43) | 247.0 (1.72) |
| escalation | r2 | 3,694 / 0 / 2 | 214.2 | 420.7 (1.96) | 187.3 (0.87) | 237.3 (1.11) |
| escalation | r3 | 3,694 / 0 / 2 | 208.6 | 414.1 (1.99) | 214.3 (1.03) | 229.6 (1.10) |
| shared | r1 | 13,202 / 0 / 13 | 163.4 | 397.0 (2.43) | 176.5 (1.08) | 207.0 (1.27) |
| shared | r2 | 13,202 / 0 / 13 | 164.6 | 422.3 (2.57) | 176.4 (1.07) | 211.9 (1.29) |
| orchestrator (sample) | r1 | 2,785 / 0 / 0 | 874.5 | 2,229.5 (2.55) | 902.3 (1.03) | 986.1 (1.13) |
| orchestrator (sample) | r2 | 2,785 / 0 / 0 | 851.8 | 2,081.4 (2.44) | 846.6 (0.99) | 916.9 (1.08) |

Per module, as the sum of an arm's CPU over its rounds divided by the sum for arm A (per-round range in brackets):

| Module | B / A | C / A | D / A | C / B |
|---|---|---|---|---|
| sampler | 2.07 (1.97–2.16) | 1.08 (1.06–1.10) | 1.32 (1.21–1.44) | 0.52 |
| escalation | 2.14 (1.96–2.64) | 1.07 (0.87–1.43) | 1.26 (1.10–1.72) | 0.50 |
| shared | 2.50 (2.43–2.57) | 1.08 (1.07–1.08) | 1.28 (1.27–1.29) | 0.43 |
| orchestrator sample | 2.50 (2.44–2.55) | 1.01 (0.99–1.03) | 1.10 (1.08–1.13) | 0.41 |
| **pooled**: sum over all 10 rounds of the four modules | **2.42** | **1.03** | **1.16** | **0.43** |

- **No outcome differed.** Every arm's junit file matched arm A's of the same round, test by test: 0 differences in every row. No test needed rerunning alone.
- **The `escalation` r1 figures are an outlier.** C at 1.43 and D at 1.72 came from the first arms run after load rose from 22 to 50. The two later rounds put C at 0.87 and 1.03.
- **These are recording runs, not merge verifies.** The figure is what recording adds to a run of the same tests at `-n 3`. The merge gate's `-n 8` was not measured.

### Agreement check

**The question.** For each test, is every function coverage saw run under the test's own context also in the tracer's set?

**How a coverage line is placed.** Each line is placed in the innermost code object that holds it: a function, a multi-line lambda, a class body, a generator expression or the module. Lines shared between scopes are counted for either:

- a one-line lambda's or generator expression's line;
- a multi-line lambda's first line;
- the first line of a function whose body is only a docstring, where CPython reports that function's only line event (on its first decorator, else on its `def` line).

`df_verify_cache_plugin.py` is left out on both sides. The script is `analysis/agreement.py`.

**1. Joint runs: arm E, both tools in the same processes.** This is the mechanism test.

| Module | 200 random tests (seed 1): tests with a miss | Every test of the run |
|---|---|---|
| sampler | 0 | 0 of 385 |
| escalation | 0 | 5 of 3,696 |
| shared | 0 | 0 of 13,215 |
| orchestrator sample | 0 | 0 of 2,785 |

**The 5 `escalation` misses, and what caused them.**

- **A thread that started in an earlier test.** In each of the five, the missing function is `escalation/tests/conftest.py::_serve_escalation_mcp_impl.<locals>._start.<locals>._serve_forever`. That is the body of a server thread started in an earlier test by a fixture scoped wider than one test. The frame never returns. When the server stops during this test, its `except` block runs, and coverage charges those lines to whichever test is current. No new start or resume event fires.
  - This is the "thread" case from the brief. The probe's `spin` shows the same thing.
  - Under A7.4 a wider fixture's setup and teardown are charged to every test that can see it. That rule would cover this case if the tracer kept per-fixture sets, which this scratch plugin does not.
- **A coroutine thrown into.** Before `PY_THROW` was added, 2 of those 5 tests also missed `df_pytest_cost_class.py::_intercepting.<locals>.intercepted_coroutine`. That coroutine started earlier and was cancelled in this test.
  - A rerun of the same module with `DF_OBSERVE_THROW=1` (`runs/escalation/E-e2throw`) had no coroutine misses. Its 5 misses (a different 5 tests, because thread timing moves) are all `_serve_forever`.
- **Mapping errors in my first version.** Earlier passes of the check counted misses that came from my own mapping: one-line lambdas, multi-line lambdas' first lines, and docstring-only functions such as `_NotMcpHandler.log_message`, `cli.py::verify_cache_group` and `_StoreScheduler.release`. In every case the tracer had the function. The final mapping above handles them.

**2. Across runs: arm C's set against arm B's coverage, as the brief literally asks.** Same 200-test draw.

| Module | r1: tests with a miss | r2: tests with a miss |
|---|---|---|
| sampler | 1 | 2 |
| escalation | 3 | 1 |
| shared | 0 | 1 |
| orchestrator sample | 5 | 7 |

Every one of these is a function the tracer **did** report, in a different test of its own run. The causes:

- **Wider fixtures land on different tests.** `xdist` hands tests to workers differently each run, so a session fixture's setup and teardown fall on the first and last test of whichever worker. Examples: `df_pytest_isolation.py::_df_deploy_clocks_unwritten` and seven of its helpers, around `sampler`'s `test_wal_mode`.
- **Memoised functions** run in whichever test calls them first: `toolcall_markup.py::_widened_re`, `_extra_names` and `closer_for` (which `lru_cache` reaches), and a cached assembler in `orchestrator`.
- **A module's first import** happens in a different test: `sampler/__main__.py::<module>`, `orchestrator/cli.py::<module>`.
- **Timing-dependent paths**:
  - `proc_group.py::_no_leader_pidfd`, `pidfd.py::pidfd_open`: whether a child had already been reaped;
  - `escalation`'s `test_watcher.py::…test_pending_escalation_exits_0_with_its_json_on_stdout`, which called `df_pytest_cost_class` code in C r1 and not in C r2;
  - `guard_state.py` writes in `test_offline_lane_records.py`.

None of these causes appears in the joint runs. So they are run-to-run differences in what executed, not gaps in the tracer. They are still a real property of keying on one run's functions, and the two-orders check of A7.4 exists for that.

---

## Part 2. Charging load-time work to the file that did it

**Data.** The existing trace runs, `<scratch>/trace/<module>/trace-*.json`: one worker per module (`-n 1`), every test file collected. 530 refused accesses with `when` = collection, over ten module runs (`orch-watch` is a 15-test side run and is left out).

**Owner.** The innermost frame whose function is `<module>`, in a file under the clone and outside `.venv`. Script: `analysis/owners.py`, output `owners.json`.

### Accesses with no owner

15 of the 530 have no owner. In 14 of them, the 60-frame stack limit cut off every first-party frame before reaching one:

- the `importlib_metadata` scan of the top folder that `fastmcp` and OpenTelemetry trigger, in `dashboard`, `escalation`, `orchestrator`, `scripts`, `shared` and `tests--scripts`;
- the `mimetypes` table's probes of `/etc/mime.types` and four Apache and httpd paths, in `dashboard`;
- `/etc/os-release`, read through `mem0`, in `scripts`.

The 15th is in `fused-memory`: a connection to `127.0.0.1:6333` made from a thread started during collection. A thread's stack begins at `threading._bootstrap`, so no import frame is on it.

After the A7.3 reclassification only that thread connection is still refused. The others are keyed or ignored.

### Population and closure

- **Tests and their times** come from the production junit files that the replay simulation pinned (`sim/junit_pins.json`, merge verify `deploy-memory-metadata-census-20261206T050500Z`). `lane-shards/` carries no durations.
- **Each junit `classname` is mapped to its test file.** All 136,946 tests were placed.
- **The closure is `fn/closure.py`'s `ImportGraph`** over `fn/py_sources.json` (tree 306f607ec7). It covers the test file plus every `conftest.py` from the repository root down to the test file's folder, followed transitively. All 97 owning files exist in that tree.

`closure.py` counts every import statement anywhere in a file, including those inside functions and under `TYPE_CHECKING`. That is a dependence closure: a test that calls a function importing the owner depends on the owner's load. I also ran a variant that cuts function bodies and `if TYPE_CHECKING:` blocks first, so that only imports that run at load count (`analysis/load_attribution_toplevel.py`). The two differ only in `fused-memory` and `tests--scripts`.

### The reclassification of A7.3 as applied

The script is `analysis/load_attribution.py::reclassify`.

| Reason text | Decided as |
|---|---|
| listing or read of the top folder `.` | keyed |
| listing below `graphiti/` or `mem0/` | keyed (submodule pin) |
| `__pycache__`, `.pytest_cache`, `.hypothesis` | ignored |
| `.df-verify-cache-record/…`, `.df-verify-cache-audit/…` | gone (moved out of the tree) |
| `/etc/mime.types`, `/etc/os-release` | ignored (platform list) |
| an outside path that does not exist **today** (`os.path.lexists`, checked 2026-12-08) | ignored ("a probe that finds nothing"). This covers every `PATH` probe that missed, the `.env` search up the parent folders, `pyvenv.cfg` probes, `/nonexistent/…`, the Apache and httpd `mime.types` paths, and two `/var/tmp/tmp*` files that are gone now. The reason text does not record whether a path existed, so today's file system stands in for 12-06's. |
| an outside path under `~` that exists: `~/.mem0`, `~/.local/bin/claude`, `~/.local/bin/zcode`, `~/bin/rclone`, the production checkout's `config/usage-accounts.yaml` | refused |
| `connect` to `127.0.0.1:6380` or `127.0.0.1:6333` | refused |

**Reasons I could not map.** All are kept refused in the main figure:

- `subprocess runs in the repository`, 18 entries: the child trace of A7.4 decides these, not the reason text. A variant that treats them as keyed is given below.
- `read ~`, 3 entries: either a pass-through folder or a file of the user.
- `read ~/.local/bin/uv`, 4 entries: either toolchain or a file of the user.

### Results

The rule for every row: a test file is blocked when its closure contains a file that owns a refused collection-time access. Tests and seconds are counted from the 2026-12-06 junit files. "Process rule" is today's rule: any refused access blocks every test of the module's process. "Owners" counts owning files. "Unowned" counts accesses with no owner, which block nothing under the per-file rule.

**Before reclassification (today's classifier), any-import closure:**

| Module | Test files / tests / test s | Owners (unowned) | Process rule | Per-file: blocked files / tests / share of time |
|---|---|---|---|---|
| client-feed | 43 / 1,739 / 295 | 2 (0) | all | 38 / 1,621 (93.2%) / 99.4% |
| cockpit | 27 / 542 / 77 | 1 (0) | all | 1 / 8 (1.5%) / 9.2% |
| dashboard | 160 / 5,076 / 1,092 | 0 (7) | all | 0 / 0 / 0% |
| escalation | 96 / 3,700 / 536 | 0 (1) | all | 0 / 0 / 0% |
| fused-memory | 891 / 42,100 / 4,386 | 52 (1) | all | 891 / 42,100 (100%) / 100% |
| orchestrator | 1,363 / 47,449 / 10,336 | 17 (1) | all | 25 / 4,599 (9.7%) / 4.1% |
| sampler | 10 / 385 / 12 | 0 (0) | none | 0 / 0 / 0% |
| scripts | 456 / 17,410 / 4,760 | 24 (3) | all | 26 / 1,045 (6.0%) / 8.6% |
| shared | 241 / 13,261 / 301 | 1 (1) | all | 0 / 0 / 0% |
| tests--scripts | 167 / 5,284 / 2,211 | 14 (1) | all | 167 / 5,284 (100%) / 100% |

**After the A7.3 reclassification:**

| Module | Owners (unowned) | Process rule | Per-file, any-import closure: files / tests / time | Per-file, load-time closure: tests / time | Subprocess keyed as well: tests |
|---|---|---|---|---|---|
| client-feed | 0 (0) | none | 0 / 0 / 0% | 0 / 0% | 0 |
| cockpit | 0 (0) | none | 0 / 0 / 0% | 0 / 0% | 0 |
| dashboard | 0 (0) | none | 0 / 0 / 0% | 0 / 0% | 0 |
| escalation | 0 (0) | none | 0 / 0 / 0% | 0 / 0% | 0 |
| fused-memory | 45 (1) | all | 891 / 42,100 (100%) / 100% | 18,924 (45.0%) / 61.7% | 42,100 |
| orchestrator | 10 (0) | all | 18 / 3,956 (8.3%) / 3.1% | 3,956 (8.3%) / 3.1% | 3,797 (8.0%) |
| sampler | 0 (0) | none | 0 / 0 / 0% | 0 / 0% | 0 |
| scripts | 7 (0) | all | 13 / 770 (4.4%) / 6.2% | 704 (4.0%) / 6.2% | 556 (3.2%) |
| shared | 1 (0) | all | 0 / 0 / 0% | 0 / 0% | 0 |
| tests--scripts | 4 (0) | all | 4 / 214 (4.0%) / 1.0% | 214 (4.0%) / 1.0% | 0 |

**Pooled.** These are sums of tests and seconds over the module runs. `tests/scripts` is counted twice, once in `scripts` and once in `tests--scripts`, because the gate runs both.

| Rule | All ten modules | Without fused-memory |
|---|---|---|
| process rule, today's classifier | 99.7% of tests, 99.9% of time | 99.6% of tests |
| process rule, after A7.3 | 91.6% of tests, 91.6% of time | 87.9% of tests, 89.7% of time |
| per-file, today's classifier, any-import closure | 39.9% of tests, 32.2% of time | 13.2% of tests |
| **per-file, after A7.3, any-import closure** | **34.3% of tests (47,040 of 136,946), 20.9% of time** | **5.2% of tests (4,940 of 94,846), 3.2% of time** |
| per-file, after A7.3, load-time closure | 17.4% of tests, 13.9% of time | 5.1% of tests, 3.2% of time |
| per-file, after A7.3, subprocess keyed as well | 33.9% of tests | about 4.6% of tests |

Two examples of how much the rule matters:

- **`shared`** has one owner after reclassification, `shared/tests/test_wildcard_deny_live_inventory.py`. It probes for `claude` on `PATH` while loading. Every test in it is `integration`-marked and deselected at the gate, so per-file it blocks 0 tests. Under the process rule it blocks all 13,261.
- **`escalation`** goes from 3,700 blocked tests to 0 once the top-folder listing is keyed.

**The ten owning files that block the most tests after reclassification** (any-import closure; tests blocked in that module run, with the load-time closure in brackets):

| # | Module run | Owner | Tests blocked | What it does while loading |
|---|---|---|---|---|
| 1 | fused-memory | `fused-memory/src/fused_memory/backends/mem0_client.py` | 42,100 (17,156) | imports `mem0`, which reads `~/.mem0/config.json`, `~/.mem0` and `~` |
| 2 | orchestrator | `orchestrator/tests/_config_default_scan.py` | 2,837 (2,837) | loads the config, which reads the production checkout's `config/usage-accounts.yaml` |
| 3 | orchestrator | `orchestrator/tests/test_verify_plan.py` | 854 (854) | the same file |
| 4 | fused-memory | `fused-memory/tests/test_bake_off_storage_shape.py` | 611 (611) | connects to `127.0.0.1:6333` (Qdrant) |
| 5 | scripts | `fused-memory/src/fused_memory/backends/mem0_client.py` | 394 (328) | as row 1 |
| 6 | fused-memory | `fused-memory/tests/test_memory_eval_retrieval_probe.py` | 323 (323) | connects to `:6333` |
| 7 | fused-memory | `fused-memory/tests/test_local_memory_models_eval_corpus.py` | 273 (273) | connects to `:6380` (FalkorDB) |
| 8 | fused-memory | `fused-memory/tests/test_memory_eval_staleness_sweep.py` | 186 (186) | connects to `:6333` |
| 9 | fused-memory | `fused-memory/tests/test_mem0_client.py` | 177 (177) | connects to `:6333` |
| 10 | scripts | `tests/scripts/test_uv_run_venv_isolation.py` | 158 (158) | starts a subprocess in the repository |

The per-owner lists for every module are in `analysis/load_attribution.json` (`owners_by_tests_blocked`).

### What this analysis cannot show

- **Imports that happen lazily during a test.** Their load-time work happens in the test and is not in these traces.
- **Accesses made by fixtures,** of any scope. Only `when` = collection is used.
- **Modules a test file reaches only through a computed import** (`importlib.import_module` with a computed name, `spec_from_file_location`, `runpy`, plugins loaded by name). `closure.py` does not follow them, so a test can be wrongly counted as unblocked. The opposite error also exists: the any-import closure counts imports inside functions that a test may never call.
- **Library work done once per process is charged to whichever file triggered it first.** The traces ran one process per module, so a library that caches its result, such as the `importlib_metadata` scan, is seen once and charged to the first file that imported it. The other files that would trigger it are hidden.
  - This does not change the A7.3 figures for the classes measured. The top-folder listing is keyed, `mimetypes` and `os-release` are ignored, and only 2 first-party files import `mem0` at top level (`mem0_client.py` and `test_mem0_client.py`, which also imports `mem0_client.py`).
  - It does undercount today's classifier. In the live run below, per-file charging gives 1,106 `escalation` tests, against 3,700 that really depend on the scan.
- **The population and the traces come from different trees.** Tests and times are from the 2026-12-06 junit files, the traces from commit 77417b, and the closure from tree 306f607ec7.
- **Existence was checked today.** "A probe that finds nothing" was judged by whether the path exists on 2026-12-08, not on the day of the trace.

### Optional part: a live run of `escalation`. Done.

`<scratch>/observe/live_owner_run.sh escalation l1` ran the recorder as built under `escalation`'s own layout: `-n 3`, with its addopts' `--dist loadgroup`. The clone's scratch trace was on with `DF_TRACE_DEPTH=100000`, so every refused access carries its whole stack. All 3,694 passed and 2 xfailed. Output is in `observe/live/escalation-l1/`, and the analysis script is `analysis/live_owners.py`.

- **Each of the three workers recorded exactly one refused collection-time access:** the listing of the top folder.
- **Its stack is 139 frames deep.** The stack-based analysis had cut it at 60, which is why it found no owner.
- **The owner, by the same rule, is `escalation/tests/_tool_calls.py` line 17,** `from fastmcp import FastMCP`. It was imported first through `test_amend_escalation.py`, line 22.

What this confirms and what it shows:

- The live data matches the stack-based analysis for `escalation`: one access, the top folder, made under the `fastmcp` import.
- The live data also supplies the owner the truncated stacks lacked.
- **First-occurrence charging misses most of the dependence.** Charged to `_tool_calls.py` alone, the listing blocks 1,106 of 3,700 tests (rule: the file is in the test file's any-import closure). Every one of the 3,700 tests has some file in its closure that imports `fastmcp` at top level, so all of them depend on the scan. Under A7.3 the listing is keyed, so the figure is 0 either way.

---

## The plugin's code (evidence, not code to copy)

`<scratch>/observe/plug/dfobserve.py`:

```python
_ROOT = os.path.realpath(os.environ['DF_OBSERVE_ROOT']) + os.sep
_VENV = _ROOT + '.venv' + os.sep
_OUT = os.environ['DF_OBSERVE_OUT']
_MON = sys.monitoring
_DISABLE = _MON.DISABLE
_TOOL = next(tool for tool in (3, 4) if _MON.get_tool(tool) is None)

_before: set[tuple[str, str, int]] = set()
_sets: dict[str, set[tuple[str, str, int]]] = {'<before>': _before}
_current = _before


def _on_start(code, offset):
    filename = code.co_filename
    if filename.startswith(_ROOT) and not filename.startswith(_VENV):
        _current.add((filename, code.co_qualname, code.co_firstlineno))
    return _DISABLE


def _on_throw(code, offset, exception):
    _on_start(code, offset)  # a non-local event cannot be DISABLEd, so it reports on every throw


_events = _MON.events.PY_START
_MON.use_tool_id(_TOOL, 'df-observe')
_MON.register_callback(_TOOL, _MON.events.PY_START, _on_start)
if os.environ.get('DF_OBSERVE_RESUME', '1') != '0':
    _MON.register_callback(_TOOL, _MON.events.PY_RESUME, _on_start)
    _events |= _MON.events.PY_RESUME
if os.environ.get('DF_OBSERVE_THROW', '0') == '1':  # added after the cost runs
    _MON.register_callback(_TOOL, _MON.events.PY_THROW, _on_throw)
    _events |= _MON.events.PY_THROW
_MON.set_events(_TOOL, _events)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_protocol(item, nextitem):
    global _current
    _current = _sets.setdefault(item.nodeid, set())
    _MON.restart_events()
    return (yield)


def pytest_sessionfinish(session):
    global _current
    _current = _sets.setdefault('<after>', set())


def pytest_unconfigure(config):
    # frees the tool id; writes functions-<worker>-<pid>.json: a function table and, per test, indexes into it
```

`plug/dfselect.py` keeps only the node ids listed in `DF_SELECT_FILE`, in a `trylast` `pytest_collection_modifyitems`.

## Exact command lines

Each run's full command is saved in `runs/<module>/<arm>-<round>/command.txt`. The runner is `observe/arm_run.sh <module> <arm> <round> [select-file]`; `arm_run2.sh` is identical plus arm E. `observe/round.sh` runs the arms in order (`ARMS` reorders them, and `TESTS_FILE` replaces the `tests/` argument). Arm B of `escalation` r1, for example:

```
env -u VIRTUAL_ENV -u DF_TRACE_DIR -u DF_TRACE_ONLY -u DF_STRACE_DIR -u COVERAGE_PROCESS_START PYTHONUNBUFFERED=1 DF_VERIFY_ROLE=merge DF_REQUIRE_SANDBOX_TESTS=1 DF_VERIFY_CACHE=off DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR=<scratch>/clone/.df-verify-cache-record/observe-escalation-B-r1/record/escalation COVERAGE_PROCESS_START=<scratch>/clone/.df-verify-cache-record/observe-escalation-B-r1/record/escalation/coverage.rc
/usr/bin/time -v -o …/runs/escalation/B-r1/time.txt nice -n 19 bash -c 'uv run --directory escalation pytest tests/ --tb=short -q --timeout=300 -n 3 -p no:cacheprovider --junitxml=…/runs/escalation/B-r1/junit.xml'
```

The other arms differ from that as follows:

- **C** drops the record and coverage variables and adds `DF_OBSERVE_ROOT=<clone> DF_OBSERVE_OUT=<run>/functions PYTHONPATH=…/observe/plug` and `-p dfobserve`.
- **D** is C plus `DF_VERIFY_CACHE_RECORD=1 DF_VERIFY_CACHE_RECORD_DIR=… DF_SCRATCH_NO_COVERAGE=1`.
- **E** is B plus C's variables and `-p dfobserve`.
- **The `orchestrator` runs** replace `tests/` with the 828 files of `analysis/orchestrator-sample-3000-files.txt` and add `-p dfselect` with `DF_SELECT_FILE=analysis/orchestrator-sample-3000.txt`.

The `coverage.rc` is `trace_run.sh`'s: `core = ctrace`, `include = <clone>/*`, `omit = <clone>/.venv/*`, `parallel = true`.

Analyses, run from `observe/analysis/`:

- `python3 cost_table.py; python3 cost_summary.py`
- `<clone>/.venv/bin/python -I agreement.py <module> <cov-run> <fn-run> <n> 1 <out.json>`
- `python3 owners.py; python3 load_attribution.py; python3 load_attribution_toplevel.py; python3 live_owners.py`

### The three headline figures, re-derived independently

`<clone>/.venv/bin/python -I analysis/verify_headlines.py` imports none of the scripts above. Output is in `analysis/verify_headlines.txt` and `verify_headlines_part3.txt`.

1. **Cost.** CPU read straight from every `time.txt`: B/A 2.418, C/A 1.034, D/A 1.160. This matches.
2. **Agreement.** Lines are placed by CPython's own line tables (`co_lines()` of the compiled sources) instead of by AST scopes. 0 of 200 tests unexplained in each module's joint run. This matches.
3. **Blocked after A7.3.**
   - The verifier re-finds owners from the raw trace files, uses a reduced A7.3 rule, builds closures by breadth-first search, and counts tests by regex over the junit gzip files.
   - Result: 47,040 of 136,946 (34.3%); without `fused-memory`, 4,940 of 94,846 (5.2%). Every module matches.
   - Its first pass gave 39.2%. That came from a bug in the verifier itself: the clone root, written without a trailing slash, was treated as a file of the user. I fixed it and reran.

## What I could not measure, and why

- **Cost at the gate's `-n 8`, and the gate's full module set.** The brief fixed `-n 3`. `fused-memory` was excluded. `client-feed`, `cockpit`, `dashboard`, `scripts` and `tests--scripts` were not in the brief's selections.
- **Cost with `PY_THROW` on.** It was added after the cost runs, and its CPU was not measured. The joint run with it (`E-e2throw`) is not a cost arm.
- **Per-fixture sets.** The scratch tracer charges a wider fixture's setup and teardown to whichever test is current. A7.4 charges them to every test that can see the fixture. That bookkeeping was not built.
- **Wall time.** Not reported. The host load ranged from 22 to 183 on 32 cores during the runs. Even CPU time moved by up to 49% for the same arm between rounds (`escalation` A: 143.9 against 214.2 seconds). Instruction counts would avoid that, but `perf` is unavailable (`perf_event_paranoid` is 4).
- **CPU of processes that were not waited for.** `/usr/bin/time` counts only children it reaped. Detached grandchildren started by tests are missing equally from every arm.
- **The 215 `xdist_group` tests of the `orchestrator` sample,** for the reason given above.
- **Whether a probe found something on 2026-12-06.** It was judged from today's file system.

## Every path I created

Under `<scratch>/observe/`:

- **Scripts:** `plug/dfobserve.py`, `plug/dfselect.py`, `arm_run.sh`, `arm_run2.sh`, `round.sh`, `live_owner_run.sh`, `clone-plugin-scratch.diff`
- **The probe:** `probe/` (`probe_pkg/`, `tests/`, `out0/`, `out1/`, `outT/`, `outT2/`, `outT3/`, `result.txt`, `result-throw.txt`)
- **Runs:** `runs/log-batch1.txt` … `log-batch6.txt`, and `runs/{sampler,escalation,shared,orchestrator}/<arm>-<round>/` (`command.txt`, `time.txt`, `pytest.log`, `junit.xml`, `functions/`, `record_dir`). The `smoke` rounds were the plumbing test and are left out of the tables.
- **The live run:** `live/escalation-l1/` (`trace-gw*.json`, `pytest.log`, `time.txt`)
- **Analysis:** `analysis/` holds `orchestrator-collect.txt`, `orchestrator-sample-3000.txt`, `orchestrator-sample-3000-files.txt`, `owners.py`, `owners.json`, `load_attribution.py`, `.json` and `.txt`, `load_attribution_toplevel.py`, `.json` and `.txt`, `agreement.py`, `agree-*.json` and `.txt`, `cost_table.py`, `.json` and `.txt`, `cost_summary.py`, `live_owners.py`, `verify_headlines.py`, `verify_headlines.txt` and `verify_headlines_part3.txt`.

In the scratch clone:

- **New record folders:** `<scratch>/clone/.df-verify-cache-record/observe-*` (28 folders: arms B, D and E and the live run). These hold shards and coverage data, and are what the agreement check reads.
- **Edits to the plugin copy, `<scratch>/clone/df_verify_cache_plugin.py`:** the `DF_SCRATCH_NO_COVERAGE` switch, the `_ScratchNoCoverage` class and the `DF_TRACE_DEPTH` switch. Both are inert unless their variable is set.

This deliverable is `<session>/observe-at-verify-pilot.md`.
