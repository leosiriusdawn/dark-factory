# Verify-result cache, amendment A7, stage 1: observe, report, fix what is plainly fixable

**Status:** amendment to `plans/verify-result-cache-prd.md` ("the plan"). Stage 1 of two, by Leo's ruling of
2026-12-08. **In stage 1 no test is skipped and nothing new is keyed at any verify. Observing changes no
verify's verdict or cost.** The one thing that does change every test run is A7.7's two test-environment
changes, which is why they have a census. Stage 2 is designed at the capstone (A7.10).
**Evidence:** `plans/verify-result-cache-prd.evidence/`; the stage-1 index at the top of its `REPORT.md` ties
each figure here to its report: `observe-at-verify/`, `recursive-closure/`, `fallback-burndown/`,
`tracing-pilot/`, and `stage2-drafts/` (the full drafts and the critics' findings). **Code anchors** were
located by symbol at main `cd0b610fb3`. **Decomposed 2026-12-08;** what the decompose changed is
A7.20, and the capability manifest is `plans/verify-result-cache-prd-a7-per-test.capability-manifest.md`.

### A7.0 Terms

- The *per-test level* is the cache acting on single tests. A test's *key* is a hash of what it depends
  on, at one tree. The *recorder as built* is the lane command `verify-cache-record`, off since task 13119.
- The *offline lane* runs every enabled command on main's head at each pass. The *audit* is its command
  `verify-cache-audit`: every module's test, lint and type legs, uncached. Its first run on a head is the
  *detect*; when that is red the lane runs a *narrowed confirm* of the failing tests alone.
- The *observer* is the root plugin `df_verify_cache_plugin.py` with observation on. An *observed pass* is
  a detect whose test legs ran so. The *observation store* is a directory of the main checkout's untracked
  `data/`, outside every tree.
- An *object id* is git's content hash. *First-party* code is tracked in this repository. A *fall-back
  place* is a function whose lookups the key's rule cannot follow; such a test is on the *widest key*.

### A7.1 Why, and why in two stages

**What Leo ruled** (dated, in A7.11 and the design record). Tests are to be deterministic on the code
under test. A test that depends on something it should not is a test defect; one that only appears to is a
tool defect. The key is to be narrowed toward a test's true dependency. The schedule is not to switch the
cache off. **Proposed by him, adopted for measurement, not ruled:** a key over the full recursive closure
of the names a test's code refers to, and recording a test's dependencies without a pass of its own.

**What was measured** (rules in the evidence report). The recorder as built recorded one module of 385
tests, because one refused access while a test file loads blocked every test of the process; charged to
the module that made it, such an access blocks 5.2% of the tests outside `fused-memory`, against 87.9%. An
interpreter-level function tracer costs 1.03 times the CPU of an unobserved run, 1.16 with today's access
observer; the recorder as built cost 2.42. Tracing children with `strace` costs at least 1.26 times a run
that already had the old recorder on. No test changed outcome in either pilot. A key over the full closure
would hold still at a merge verify for 83.4% of sampled tests if none were on the widest key; as the code
stands 72.3% are, and the share is 46.8% to 67.6% (counts of 2,096 sampled tests, not test time).

**Why it is staged.** Five review rounds of the full design each found defects that change an answer; the
last found twelve. Most turn on quantities nobody has measured on real runs: the key's rate by test time,
how often two runs of one test differ under one key, what observing costs, how often landings add
fall-back places. The full design was being specified ahead of measurements that only a running first
stage can give. Stage 1 builds what pays whatever stage 2 decides, and what produces those measurements.

### A7.2 Observation inside the audit pass

Amended 2026-12-10: observation no longer rides the audit pass. Section A7.21 governs where it differs from this section.

The audit already runs every module's tests on every landed head, uncached, at idle priority, off the
merge path (`verify_cache/audit_run.py::run_audit`). Observation rides it. No lane command is added for
it, and nothing is observed at a task verify or a merge verify.

- **Which passes.** The audit command gains an option, `--observe-every-hours` (suggested 24), given on
  its line in `git.offline_lane_commands`. A detect is observed when the newest observed pass in the store
  is older than that. A pass counts as observed only once it has completed. A narrowed confirm, which the lane starts by appending test ids
  (`offline_lane_confirm.py::appended_ids_argv`), is never observed. The option is not a `verify_cache`
  key, because the running orchestrator refuses unknown keys there (`config.py::VerifyCacheConfig`).
- **Inert unless asked.** The runner switches observation on through one environment variable. With it
  unset the plugin takes no monitoring tool id, registers no listener and hooks no process start, so a
  task verify and a merge verify run as today although they load the same plugin. The variable joins
  `df_verify_cache_plugin.py::_SESSION_ONLY_ENV`, so a session started by an observed test does not observe.
- **A failure seen only under observation does not reach the lane.** A test that fails in an observed run
  is run again, unobserved, in the same command, alone and serially in the form the narrowed confirm
  already uses (`audit_run.py::select_runs`). The audit's report names it only if it fails there too. If
  it passes, it is written to the store with the flag `failed_only_observed`. A module whose observed
  session did not complete is run again whole, unobserved, and reported from that run. A test flagged in
  three observed passes running is not observed from then on.
- The lane's confirm is not used for this, because a test it clears is offered to the flake ledger by
  the lane's own rule (`offline_lane_episodes.py::LaneEngine._cleared_debts`), in the deployed
  orchestrator, and every fifth suppression escalates to Leo. The prices of this form, and the strict
  alternative, are A7.11 item 1.
- **A failure of the machinery leaves the audit alone.** If the store cannot be written, the pass record
  cannot be read, the shim does not build or the observer does not start, the pass goes on unobserved (or
  untraced) and says so. Its exit status and its printed report are those of an unobserved pass.

**What is observed:** every test of an observed pass, in full. Stage 1 records facts and where they came
from. It decides nothing a key will depend on; those rules are stage 2's.

- *Executed functions:* a tool on the interpreter's monitoring hook (`sys.monitoring`) for a function
  starting, a generator or coroutine resuming, and an exception thrown into one (the fix for a coroutine
  an earlier test started). Each code object is reported once per test. Functions on other live threads'
  stacks at a test's start are recorded *apart* from the test's own set.
- *Wider fixtures:* what the setup and the teardown of a fixture scoped wider than one test execute and
  access is recorded under the fixture. The setup half exists (`::_FixtureBucket`); teardown is new.
- *Accesses and connections,* through the interception layer (`df_pytest_interception.py`), classified by
  A7.3. The observer opens no file while a test runs; it writes after each test.
- *Load-time work.* The observer starts when the plugin's module is imported with the variable set. While
  a module is being imported, an access or an executed function is recorded under the innermost
  first-party module being imported, found on the whole stack; work done by library code, under the
  third-party package that first-party code imported. Every record of one file content is kept, with the
  worker and the test in which the load happened. First-party modules already loaded when the observer
  starts are listed as "loaded before the observer". What `import_module` and `__import__` returned during
  a test is recorded.
- *Child processes.* Every child a test, a wider fixture or a module's loading starts runs under `strace`,
  following its descendants, in the form the pilot measured (the evidence's `tracing-pilot/`, "The wrapper
  as measured"), hooked at `subprocess._fork_exec`. Each path the child tree touches is classified by A7.3.
  The observation says by which route a child started and whether its trace was final at the test's end.
  Routes that cannot be wrapped (`os.fork`, `os.exec*`) are recorded as such. The test's view of its child
  is unchanged; a program that itself uses ptrace fails under the tracer and is flagged as above.
- *Built substrate: a preload shim.* What makes the wrapper safe (the tracer's own streams on `/dev/null`,
  and a lock it holds for its life, which says when a trace is final) is about twenty lines of C preloaded
  into `strace` only; without it eight of the pilot's tests hang or fail. Its source is tracked beside the
  tracer's module and compiled at the start of an observed pass into that pass's directory in the store.

**Cost.** By arithmetic, 0.6 to about 1.3 CPU-hours a day for one observed pass: 0.16 for the in-process
observers, plus child tracing on the 38% of test time that starts children, times 2.3 to 3.3 CPU-hours of
test legs. Child tracing was measured at 26% against a run with the old recorder on; against an unobserved
run it is between 26% and about 62%. The re-runs of failed tests come on top. The runner records CPU per
module at every pass, so the report measures all of it (A7.6).

### A7.3 How an access is classified

One table, in its own root module, for a test, a module's loading or a traced child. "Keyable" says what
stage 2 could key it by; stage 1 only records the class.

| Access | Classified as |
|---|---|
| A listing of a tracked directory, the repository's top directory included | keyable, by the names and entry types directly inside it (today: by everything beneath it; the top directory refused) |
| A listing, read or probe at or below a submodule | keyable, by the commit git pins for the submodule |
| A tool cache inside the checkout (`__pycache__`, `.pytest_cache`, `.ruff_cache`, `.hypothesis`); a probe of the checkout's `.git` entry | ignored |
| A platform file from a closed list; the name-service cache socket; uv's directory of managed interpreters | ignored: the toolchain covers them |
| A probe that finds nothing, outside the repository; a shell's probe of the directory `OLDPWD` names; a directory only passed through | ignored |
| A connection to a loopback port that the test's own process tree bound | not an input |
| A file of the user or of another checkout; the systemd runtime directory; the host's package database; untracked state in the checkout (`data/`); any other connection; git's object store, refs or `HEAD` | a defect: "depends on what it should not" (Leo, 2026-12-08: refused until fixed) |

- The platform list starts from what the pilot's children touched (the evidence's `tracing-pilot/` lists
  them, with seven entries it was unsure of). Leaf O1 fixes the list, with a ratification row per entry
  (INV-12). The audit's own log directory moves out of the tree it measures
  (`audit_run.py::DEFAULT_LOG_DIR`).

### A7.4 The defect report, with owners

One command, `orchestrator verify-cache report`, run by the lane after the audit as the lane command
`verify-cache-report`. It reads the observation store and runs no test. It prints four tables. A row is one
*site* with the tests it affects and their summed test time: the innermost repository frame that makes
the access and is not a test guard's own wrapper (the agent-CLI guard wraps every spawn in `orchestrator`;
task 12738); for load-time work, the module; for a file a child reads, the program and the path.

1. **Depends on what it should not** (test defects): the last row of A7.3's table. *Filed.*
2. **The tool cannot see** (tool gaps): a child whose trace was not final or that could not be traced, a
   route the tracer does not wrap, an access the observer could not place, an observer error. *Printed.*
3. **Fails only under observation** (tool defects, or flakes): the tests flagged in A7.2. *Filed once a
   test has been flagged in three observed passes running.*
4. **On the widest key:** one row per fall-back place with the test time it reaches. A place that reaches
   10% or more of a module's test time is marked (Leo's threshold of 2026-12-08). *Printed.*

- **Tables 2 and 4 are for the capstone, not for tasks.** They are structural findings, which the
  quality-findings contract says file nothing (`docs/quality-findings-contract.md` §6). Which fall-back
  places to fix is stage 2's decision (his ruling of 2026-12-07), and the largest cannot be fixed as a
  plain task (A7.8).
- **Filing is capped and slow.** The report files through `curator_submit.py::submit_task_batch`: one task
  per site, largest first by test time, at most ten new tasks in any `--file-every-hours` (suggested 24),
  by a stamp in its run record. The lane runs the report at every pass, about six a day, so the limit is
  on time, not on runs. A row over the cap is counted as "not yet filed". Rows whose path is under the
  user's home are held until the home switch (H2) has landed, which removes most of them.
- **The contract governs the filing:** §2's finding key with the site as anchor, §3's area, a primary tag
  naming the table, §8's step 1 and step 3. Three departures, landed as one amendment to the contract: no
  step 2, which needs a reader; the run record is a file under `data/`, because a lane command cannot
  commit; and a task that carries the key is never filed again, cancelled or not (§8 treats a cancelled
  task without an acceptance reason as absent, so a row closed as won't-fix would return at every pass).
- **The command is red only when it could not read** what the passes wrote. Where a producer has written
  nothing it prints "no producer has written here".
- **No guard on fall-back places in stage 1.** The report counts, per landing, the places added and
  removed, so that stage 2 can price one. The last critic counted 87 added and 18 removed over 377
  landings; that count is the critic's own and is not reviewed.

### A7.5 The key, computed for reporting only

Stage 1 computes a key so that it can be measured. No verify reads it. It holds: the test file and its
conftests by object id; the data the observation lists, by content at the tree; the functions the test
executed, by source; every definition in the closure; the side statements of every file the closure
enters; and the fall-backs.

**One rule for the closure, the same for every test.** A *defining statement* is a top-level function or
class definition, a plain assignment or an import, hashed with function bodies cut out: a function gives
its signature, decorators and docstring, a class its body with method bodies cut. A *side statement* is
any other top-level statement.

- *The start set:* the names the executed functions load and do not bind; the top-level statement that
  encloses each executed function; the names that the side statements of each file with an executed
  function refer to; and every top-level statement of a module whose loading started during the test.
- *Growth, to a fixed point:* a defining statement contributes every name it refers to, annotations
  included. A name imported from a first-party module is followed, through re-exports, to the file that
  defines it. The side statements of every file the closure enters are in the key, and the names they
  refer to are followed.
- From a file keyed whole (the test file, a conftest, a file that does not parse, a module used as an
  object, a file that does not bind a followed name), the imports followed are fixed per file: top-level
  imports and imports in side statements outside a type-checking guard. An import inside a function is
  followed only from a function the test executed.
- A function that ran while a module loaded is keyed by body when the closure reaches its name.

**Not priced in this form.** The measured start set took "the top-level statements that ran a line in
the test", which needs a line tracer; the last item of the start set stands in for it. And the measured
83.4% keyed the side statements of fewer files; keying them for every file entered cost 0.2 points under
the other reading of imports.

- **The graph.** The closure is computed on a graph of the whole code base, each file's part cached by
  object id (measured: 5,560 files, 211,056 definitions; 162 CPU-seconds cold, 5 to 8 after a typical
  landing, 21 when one adds a file). The report command builds it in its own process on the lane. No
  coroutine of the orchestrator builds or reads it.
- **Fall-backs** are found by the source model and counted; nothing fails. On the widest key: a computed
  `getattr`, `hasattr`, `setattr` or `delattr`, `__dict__`, `vars()`, `globals()`, `locals()`, `eval`,
  `exec`, a computed import, a module `__getattr__`. The report prices the widest key two ways, because
  which is sound is stage 2's question: the import surface of every first-party file the test's worker
  had loaded, and of the files its own imports reach.
- **One module holds the rule** (`verify_cache/source_model.py`, new, with the graph beside it): the
  report and A7.8's leaf call it (heuristic 11, SPOT, `docs/code-quality.md`). Every figure carries its
  rule version.

### A7.6 What the report measures

By test time and by count, per module and pooled, with the number of passes behind each figure.

| Figure | From | The stage-2 question it bears on |
|---|---|---|
| The share of tests whose key would not have moved at each merge verify, without fall-backs and with them | each observed pass's observations, keyed at every tree a merge verify verified until the next observed pass | whether a narrow key pays |
| The same, by the schedule's run reason for the test's file | the `schedule` block that task 12427 writes | the size of the safe form and of the deep form |
| Same key, different inputs: tests whose key held between two observed passes but whose observations differ, by what differs | two consecutive observed passes | whether a per-run comparison is affordable, and what to charge to fixtures, modules or memoised functions |
| Blocked at load; two records of one module content that differ | load-time records | what charging to the module buys; whether a load record can be reused |
| The cost of observing | CPU per module of observed against unobserved passes (a lower bound: the tracers' own CPU is not in it) | recording in the ordinary run, or a pass of its own |
| Fall-back places: test time each reaches; places added and removed per landing | the source model over each landed tree | a guard's cost; the order of fixes |
| Children whose trace was not final, by route; modules loaded before the observer | child records; the observer's list | whether a final-record rule is stable; whether conftests must be reordered |

Limits: the first two figures assume a pass earned at the previous merge verify; an observation is of the
audit's run, not of a gate run; one observed pass a day does not see a key that moves and moves back.

### A7.7 Two changes to every test run

Leo ruled both. They pay whatever stage 2 decides, and no leaf of theirs waits for an observation leaf.

- **Each test's working directory is its own temp directory** (2026-12-07). Pilot: `orchestrator`'s 2,711
  tests that start a subprocess passed with it moved.
- **Each test session gets an empty home directory and a masked git configuration** (2026-12-08). Set for
  the session, before collection, so that load-time work is covered: `HOME` and `XDG_CONFIG_HOME` point
  into an empty directory, git's global and system configuration at an empty file. The directories the
  toolchain needs (uv's interpreters, cache and config) are read from the real environment before it is
  masked and exported by name; no path is written in a tracked file.
  `df_pytest_isolation.py::_df_git_env_hermetic` deletes git's two variables at every test's setup and
  teardown, which would unmask them; it is changed to restore the masked values. Expected to break:
  commits that rely on the user's identity, `init.defaultBranch`, the global ignore file, uv's, npm's and
  pyright's caches, ssh, the agent CLI's settings.
- **A census first.** Each change is built dormant behind its own variable. A lane command with its own
  `--every-hours` option (suggested 24) runs every module's suite, and the lane's `cost-class-off-gate`
  entries, with both on, and compares with an unobserved audit result at that head. A test that fails
  only then is run again with both on before it is counted, so that a flake is not; then with each
  variable alone, and one that fails only with both counts against both. A module with no unobserved
  audit result at that head answers "not yet". A test is filed only when it fails in two censuses
  running, through A7.4's helper. The census exits 0 unless it could not run, and prints its lists in a
  form the lane does not read as test failures, so the lane files nothing against main from it. One full
  verify on each remote verify host with the variables on is a leaf of its own.
- **Each switch is a predicate, then a landing with a guard test.** The working directory goes first; the
  second predicate reads a census taken after the first switch landed. A page for test authors lands
  before the first switch, because branches in flight meet each switch at their merge verify.

### A7.8 Fall-back places fixed in code now

| Place | Function | Permitted fix | Acceptance |
|---|---|---|---|
| B0 | `orchestrator/tests/_spawn_seam_guard.py`, two functions | each seam names its attribute on the module: a plain read (`v._run_cmd`) and a plain assignment; the functions keep their `seams` parameter. Never `setattr` on the module, never the module passed as an object: either keys all of `orchestrator/verify.py` for every `orchestrator` test | the guard's tests pass, and still fail for a seam patched behind it |
| B1 | `fused-memory/tests/_fm_httpx_leaks.py::track_async_httpx_clients` | the marker attribute is written and read by its literal name; `_TRACK_SENTINEL` stays importable, since `test_async_httpx_leak_isolation.py` imports it | its tests pass |
| B2 | `orchestrator/src/orchestrator/config.py::MergeDeepConfig._validate_depth_table` | the two columns are compared by name | a test pins that both are still checked |
| B3 | `fused-memory/src/fused_memory/services/mem0_write_retry.py::Mem0RetryPolicy.__post_init__` | each field is named | a test pins that every field is still validated |
| B4 | `orchestrator/tests/_orch_helpers.py::pydantic_spec` | it uses the value `inspect.getmembers` already returned | its users' tests pass |

Note 2026-12-13, task 11055: `MergeDeepConfig._validate_depth_table` was removed with the depth table, so place B2
no longer exists and its fixed-place pin in `orchestrator/tests/test_verify_cache_fallback_places_fixed.py` was
dropped with it. B0, B1, B3 and B4 are unchanged.

- One leaf, B, fixes all five and pins them in one test module (A7.20).
- For every place: `source_model` no longer lists the function, and the fix does not move the lookup into
  a form the model cannot see either (`model_dump()`, `asdict`, `attrgetter`, `__getattribute__`).
- Expected: most of `fused-memory` leaves the widest key once both of its places are fixed (15.7% of its
  sampled tests stay on it even with the ten largest places fixed); `orchestrator` stays on it whole.
  This combination was not priced; the report measures it.
- **Not stage 1,** because each needs a tool rule or runs against another plan: two other `config.py`
  validators, `PlanLifecycle`'s two methods, `TokenUsage.__post_init__`, and `merge_lane/__init__.py`'s lazy
  re-exports. The design record says why for each.

### A7.9 Retirements

- **The enforcement mode** (`df_verify_cache_plugin.py::ENFORCE_ENV`) is retired; no verify environment
  ever set it. Task 11957, which was to switch it on, is cancelled at decompose, once the capstone's task
  exists, and task 7254, which depends on it, is re-pointed at the capstone in the same step.
- **The recorder as built stays, switched off, until the capstone** (his ruling was "off until the rebuild
  lands"). Its lane entry keeps `enabled: false`, and its code is not removed: the test fixtures of the
  keyer a verify uses today make their recordings with it
  (`orchestrator/tests/_verify_cache_gate_fixture.py`), and stage 2 decides that keyer. Neither the keyer,
  the replay plugin nor the registry is edited. The last recordings that keyer reads are of 2026-12-07
  and lapse after 30 days (`verify_cache/recording.py::RECORDING_MAX_AGE`).

### A7.10 The capstone: design stage 2

- **A predicate, then a milestone to Leo.** The predicate is dated and re-checks every two days, in the form of
  task 12445. Its script finds its own anchor: the day the home switch (H2) landed, or 21 days after the
  observation switch went live (the day σO landed), whichever is first. It passes when fourteen days have gone by since
  the anchor and the store holds at least ten observed passes since. The report says which anchor
  applied, and so whether its data were taken with both switches in.
- **The milestone** is the task "Design stage 2 of the per-test level". It carries the newest report and
  `plans/verify-result-cache-prd-a7-stage2-design-record.md`: every ruling so far, the direction the design
  took, what was measured, the open defects of the full drafts, and the questions stage 1's data is to
  answer. He reassesses that record in the light of the data. Its text names what is owed with it under
  his ruling of 2026-12-08: the designs of observation on remote verify hosts and of the deep form,
  brought with the first priced report, which is this one.
- **Stage 2 also decides** whether a test is skipped at a verify and under what rules, where a test is
  recorded, and the composition with the schedule.
- **Task 7254** (the gate on widening the task-verify test floor) depends on the milestone from decompose
  on. The milestone's text says: resolving it re-points task 7254 again, or cancels it with a disposition.
  A cancelled task counts as a satisfied dependency, so the milestone is never cancelled without that.

### A7.11 What Leo has ruled, and what is written in

**Ruled, and acted on in stage 1** (every ruling, dated and in his words where we have them, is in the
design record). 2026-12-07: a refusal is a defect with an owner; the key narrowed to the definitions a
test's executed code refers to, with a logged wide fall-back, and patches to it decided at milestones; a
temp working directory per test; the recorder off until rebuilt; task 11957 retired with task 7254
re-pointed; trace every child (his proposal). 2026-12-08: a test that reads the user's files is refused
until fixed, a closed platform list ignored; an empty home directory and a masked git configuration; 10%
at the most for one place that widens a module's keys; remote hosts and the deep form designed together
and brought with the first priced report; committed direct to main, or through the merge queue when it is
busy (his standing note of the same day). His other rulings concern skipping tests and wait for stage 2.

**Proposed by him, adopted for measurement, not ruled:** a key over the full recursive closure, and
recording without a pass of its own. Stage 1 measures the first and prices the second.

**The staging ruling, 2026-12-08, in his words:** "stage it (Write it, /reflect, hand off the decompose).
Capstone of stage 1 = milestone to design stage 2. Record all the decisions we've made so far and the
direction that our design has taken us so far in the capstone to be reassessed in the light of the things
we learned from stage 1."

**Written in unless he objects.** Nothing is "still his": stage 1 can be built without another decision.

1. *Observation rides the audit's own run, and a test that fails there is run again unobserved before the
   audit reports it* (A7.2). **Its prices:** the re-runs (failed tests alone; a whole module only when its
   session broke off); a real flake that fails in an observed run and passes alone misses the flake
   ledger on that pass; a module green under observation is not checked unobserved; and the re-run logic
   and two invariants (I12, I13) must be built and kept right. **The alternative, the strict form:** the
   audit runs unobserved exactly as today, and once a day a second, observed run of the test legs follows
   it. That costs about 2.9 to 4.2 CPU-hours a day (more if child tracing costs more than its lower
   bound), about one more audit's test legs against some six audits a day; it needs no re-run logic and
   neither invariant, and leaves the audit untouched. For scale, by the last critic's own unreviewed
   count of the lane's records for 2026-12-01 to 2026-12-08: 29 of 49 audit detects were red, and the
   median detect took 106 minutes. *If he prefers the strict form:* A7.2's re-run bullet, I12, I13 and
   rows 35 and 36 go, and O6b gains the second run.
2. *One observed pass a day, every test in full.* Price: 0.6 to about 1.3 CPU-hours a day, by arithmetic.
3. *The report files its own rows, slowly, and never files a site twice* (A7.4): table 1, and table 3
   after three passes running; at most ten new tasks a day; a task that carries the finding key is never
   filed again, even when cancelled, which is a third departure from the quality-findings contract. With
   the observation switch on the command line, stage 1 adds no service and needs no redeploy.
4. *Five fall-back places are fixed now; the rest wait* (A7.8). Price: `orchestrator` stays on the widest
   key throughout stage 1.
5. *No guard, no escalation and no tasks for fall-back places in stage 1.* His 10% threshold marks rows
   in the report; the alarm and the ratchet he suggested are stage 2's, priced by the count of places
   added.
6. *The tracer's shim is compiled on the host at the start of an observed pass.* Price: a C compiler on
   the dispatcher; without one, children are not traced and the pass says so.
7. *The test-environment changes do not wait for observation,* their census has its own interval, and it
   files through the report's helper.

### A7.12 Pre-conditions

- Landed, relied on: tasks 13119, 13024, 12802 (the interception layer), 5655 (the audit), 13004 (the
  reload step). The reload step as landed confirms a dotted key of mappings; it cannot name one entry of
  the lane-command list, so leaf E1 adds that.
- Verified present: `sys.monitoring` with free tool ids, its throw event and `sys._current_frames` on the
  dispatcher's CPython 3.13.9; `strace` 6.8, `ptrace_scope` 1 and a C compiler on the dispatcher (the
  pilot); `shared/project_layout.py::main_checkout_of`, by which a lane command finds the main checkout's
  `data/`; `curator_submit.py::submit_task_batch`, which needs only the fused-memory server's address.
- Not verified: `strace` inside the lane's command environment (the tracer's tests are of cost class
  `host`, `docs/test-cost-classes.md`, and run on the lane; πT waits for a green lane pass); a lane command
  reaching the fused-memory server (πR is the proof); `sys.monitoring` on the CPython 3.14 some worktrees
  use; how a full verify with the variables on is run on a remote host (C2).
- No task of the schedule plan is a prerequisite: the split by run reason prints "no producer has written
  here" until task 12427 writes the block.

### A7.13 Seams

| Other plan or task | Seam | Owner |
|---|---|---|
| `plans/rotating-merge-test-schedule-prd.md`, section 14 | each file's run reason in the `merge_verify` event's `schedule` block, read by the report | the schedule (task 12427, or a follow-up leaf); pending |
| the same | how the cache and the schedule compose | stage 2; nothing in either plan's behaviour changes now |
| `docs/quality-findings-contract.md` | the report and the census as instruments, three departures | this plan (F1) |
| The offline lane | the audit's exit status and printed report, unchanged in form and meaning | this plan (O6a, O6b) |
| Task 7254 | depends on the capstone instead of task 11957, which is cancelled once the capstone's task exists | this amendment, at decompose; ruled |
| Tasks 12710, 13026 (follow-ups that edit the plugin) | same file as O2 and X2 | both gain a dependency on X2 |
| Tasks 12729, 12706 | absorbed by load-time records and the "loaded before the observer" list | closed at decompose |
| Task 12737 | closed with the enforcement mode | closed at decompose |
| Task 12738 (the agent-CLI guard makes every `orchestrator` spawn one site) | answered by the site rule of A7.4 | folded into O4 and R1; not parked |
| Tasks 12825, 12707 (the keyer as built) | stage 2 decides the keyer | each gains a dependency on the capstone |
| Ticket `tkt_0RXVH85F5FCJCH4FHGFMJG33VG` (the plan's open question 8) | answered in principle on 2026-12-08; in the design record | stage 2; stays open |

### A7.14 Contract additions

```
# the observer: one observation file per worker, with a format number, appended after each test
TestObservation: nodeid, outcome, seconds, functions, thread_functions, fixtures {fixture: functions, accesses},
                 accesses [(class, path or endpoint, site)], children [(route, final, paths)],
                 loads_started [module], dynamic_imports [(name, path)]
LoadObservation: owner ((path, object id) | package), triggered_in (nodeid | 'collection'), functions, accesses
# verify_cache/audit_run.py
run_audit(..., observe_every_hours: float | None)        # never observed when node ids are given
PassRecord: head, observed ('yes' | 'no' | 'gave up: <why>'), per module (cpu_user, cpu_system, ended,
            rerun_unobserved), failed_only_observed, no_longer_observed, shim, loaded_before_observer
# verify_cache/source_model.py, definition_graph.py, report_key.py, defect_filing.py (all new)
RULE_VERSION: int
def model(source: bytes) -> SourceModel
def fallback_places(model) -> tuple[Place, ...]          # (path, qualified name, reason)
def reporting_key(observation, graph, tree_reader, widest: 'worker' | 'imports' | None) -> str
async def file_rows(base_url, rows, cap: int, since_last_filing_hours: float) -> Filed
                                                         # filed, already keyed, held, not yet filed,
                                                         # dropped, awaiting ticket
```

Invariants added to the plan's list:

- **I11.** Stage 1 writes nothing that a verify reads: no entry and no recording in the registry, and no
  edit to `verify_cache/keys.py`, `per_test.py`, `replay.py`, `recorder.py`, `registry.py` or `policy.py`.
- **I12.** The audit names a test failure from an observed run only when the test also failed run again
  unobserved, and reports a module whose observed session did not complete from an unobserved run of it.
  A narrowed confirm is never observed.
- **I13.** A failure seen only under observation reaches neither the lane's red path, nor the flake
  ledger, nor flake debt. It is in the store under `failed_only_observed`.
- **I14.** The observer opens no file between a test's setup and its teardown. It writes between tests.
- **I15.** The tracer never changes what a test's own call returns or what it passed.
- **I16.** Load-time work is recorded under the module or package that did it, and every record of one
  file content is kept.
- **I17.** Naming an observed function, computing the reporting key and finding a fall-back place are one
  module, and every figure carries its rule version.
- **I18.** The reporting key for a tree is computed on that tree's graph, never carried from another.
- **I19.** The report exits non-zero only when it could not read. "No producer has written here" is a
  printed state, distinct from a zero.
- **I20.** No failure of the store, the pass record, the shim's build or the observer's start changes the
  audit's exit status or its printed report. The pass goes on unobserved, or untraced when only the shim's build failed, and says so.
- **I21.** With the observation variable unset the plugin takes no monitoring tool id, registers no
  listener and hooks no process start. The variable is hidden from every test's children.

### A7.15 Boundary rows (adds; rows 32 to 34 are of cost class `host` and run on the lane)

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 26 | a listing is classified by names | t lists `pkg/`; one change adds a file under `pkg/sub/`, another adds one in `pkg/` | the reporting key holds at the first and moves at the second |
| 27 | a submodule is its pinned commit | t lists a submodule directory | the key moves when the gitlink moves, and for nothing else there |
| 28 | a file of the user is a defect, a platform file is not | t reads a file under the home directory; t2 reads `/etc/nsswitch.conf` | t is one row of table 1 with its site; t2 has no row |
| 29 | a module's loading is the module's | in one worker: file A lists the user's home when imported, test file B imports A, test file C does not | the access is recorded under A; B's tests count as blocked at load, C's do not |
| 30 | a library's work is the package's | test files D and E import a package whose import lists the repository root once | the listing is recorded under the package, whichever file loaded it first |
| 31 | what loads before the observer is listed | a conftest imports a first-party helper above the plugin | the helper is in that module's list |
| 32 | a child is traced | t starts a shell that runs a tracked script, which reads tracked file f | t's observation holds the script and f, with the route |
| 33 | a trace that is not final is recorded, not guessed | t starts a child that is still running when the session ends | the child's record says not final; t is a row of table 2 |
| 34 | the test's view of its child is unchanged | t asserts on `Popen.args`, the exit status, a signal and a timeout of its child | t passes under the tracer |
| 35 | a failure only under observation stays out of the lane | t fails in an observed run and passes run again alone, unobserved; the same in the next two observed passes | the audit's report names no failure; t is flagged; no confirm runs and no flake row is written; from the fourth pass t is not observed |
| 36 | a real red is reported as today | t fails observed and again alone, unobserved | the audit's report names t; the lane's confirm follows, unobserved |
| 37 | one observed pass in the interval; a session that breaks off | two detects within the interval, the first observed; in it one module's session does not complete | the second is unobserved; the module is run again whole, unobserved, and reported from that run; both passes record CPU per module |
| 38 | functions an earlier test started | a generator started in t1 is closed in t2; a thread started in t1 is inside a function when t2 starts | the generator is in t2's set; the thread's function is in t2's thread list, not its set |
| 39 | a wider fixture's work is the fixture's | a session fixture reads f in setup, during t1, and g in teardown, during t9 | f and g are recorded under the fixture, not under t1 or t9 |
| 40 | the closure | t executes `a.f`; `a.f` refers to `a.K` and, without calling it, to `b.g`; `b.g`'s signature names class `c.T` | the key holds for an edit to `b.g`'s body or to a method body of `c.T`; it moves for an edit to `K`, to `b.g`'s signature, or to a field or a method signature of `c.T` |
| 41 | the key is computed on each tree | a landing makes `a.K` refer to `e.L`; a later landing changes `e.L` | the key moves at both |
| 42 | a fall-back place is counted, and nothing fails | a landing adds a computed `getattr` to a function t executes | the report counts one place added, lists it with t's time, and prices t on the widest key both ways; no task is filed for it |
| 43 | no producer is not zero | the report runs before any observed pass; then before task 12427 has written a block | every figure, then the run-reason figure, reads "no producer has written here" |
| 44 | same key, different inputs is counted | t's key holds between two observed passes; its executed functions differ | the report counts t there with what differs; nothing is marked or filed |
| 45 | filing is slow and never repeats | table 1 holds 40 sites: three have open tasks, one has a cancelled task with its key, four are under the user's home before H2; the report runs six times in a day | ten new tasks that day, largest first; the eight are not filed; 22 "not yet filed"; nothing from tables 2 and 4 |
| 46 | the census does not count a flake, and files nothing through the lane | a test fails with both variables on and passes when run again so; another fails both times; a module has no unobserved audit result at that head | the first is not counted; the second counts against the variable it fails under, or both; the module answers "not yet"; the census exits 0 |
| 47 | the home stays masked | a test reads git's global configuration after another test's teardown | it sees the empty file both times |
| 48 | nothing a verify reads is written | an observed pass and a report have run | the registry's entries and recordings are unchanged |
| 49 | enforcement is gone, the old recorder is not | after X2 | the enforcement variable does nothing; `record-run` still runs for the fixtures that use it |
| 50 | a failure of the machinery leaves the audit alone | an observed pass in which the store cannot be written; another on a host with no C compiler | the first goes on unobserved, the second untraced; each pass record says why; exit status and printed report are an unobserved pass's |
| 51 | inert unless asked | a session with the observation variable unset; a nested session started by an observed test | no monitoring tool id is taken, no listener registered, no process start hooked; the nested session does not observe |

### A7.16 Decomposition (stage 1 only; labels are local to this file)

Delivery follows the schedule plan's section 13: a setting switch is its own leaf, followed by a
deterministic reload step; a wait on evidence is a predicate task.

**No redeploy is needed.** Checked against the code: the audit, the report and the census are lane
commands started with `uv run` in the lane tree, so they run the tree's code (`audit_run.py::gate_path`);
the plugin and the test-environment modules are the tree's by nature; the switches edit
`git.offline_lane_commands`, which is hot-reloaded. Two choices keep it so: the observation switch is a
command-line option, and filing is done by the lane commands. It also means the every-pass parts (CPU per
module, the directories outside the tree), which are leaf O6a, run from the first pass after O6a lands,
with no switch; I20 is what makes that safe.

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| O1 | The classification table of A7.3 in its own root module; the platform list with its ratification rows | a new root module, `docs/legibility/exception-ratifications.yaml`, tests | intermediate → O2 | none |
| O2 | The function tracer: the monitoring tool with its three events, a set per test and per wider fixture (setup and teardown), other threads' functions apart; inert with the variable unset, and the variable hidden from children | the observer's root module (new), `df_verify_cache_plugin.py` (arming), tests | intermediate → O3; rows 38, 39, 51 | O1 |
| O3 | Load-time records: the owner on the whole stack, package owners, the "loaded before the observer" list, what dynamic imports returned | the observer's root module, tests | intermediate → O4; rows 30, 31 | O2 |
| O4 | Per-test accesses through the interception layer, with the site rule of A7.4, and the observation file, written after each test | the observer's root module, `df_pytest_interception.py`, tests | intermediate → O5, O6b | O3 |
| O5 | Child tracing: the wrapper, its shim's source and build (the build's one home), the wrapped routes, the routes recorded as not wrappable, the final-record fact. First step: probe ptrace in the agent's sandbox; blocker if refused. Delivers πT's check | a new root module, a C source beside it, the observer's root module, tests of class `host`, a check script | intermediate → πT, O6b; rows 32, 34 | O4 |
| πT | The tracer's tests have run: the lane's `cost-class-off-gate-scripts` entry, at a head containing O5, records the tracer's host tests as passed | deterministic predicate, re-checking daily | intermediate → σO | O5 |
| O6a | The audit runner's every-pass parts: the pass record with CPU per module, the observation store and the log directory outside the tree, and I20 for these parts | `verify_cache/audit_run.py`, `cli.py`, tests | intermediate → O6b, C1, R3 | none |
| O6b | The observed pass: `--observe-every-hours`, the observed environment with the shim built through O5's one home, the unobserved re-run of failed tests and of a broken session, the flag and the three-pass rule, and going on unobserved when any of it fails. Delivers πO's check | `verify_cache/audit_run.py`, `cli.py`, tests | intermediate → σO, R1; rows 35 to 37, 50 | O6a, O4, O5 |
| σO | Add `--observe-every-hours 24` to the `verify-cache-audit` line | root yaml | intermediate → ρO | O6b, πT |
| E1 | The reload step can confirm one lane command: `--expect` names one entry of a list of mappings by a key match, and `--expect-absent` passes when a path resolves to nothing | `scripts/reload_orchestrator_config.py`, tests | intermediate → ρO, ρR, ρC, ρX | none |
| ρO | Reload and confirm the lane commands | deterministic | intermediate → πO | σO, E1 |
| πO | An observed pass exists: a pass record marked observed, with observations for every module that reached a verdict | deterministic predicate, re-checking daily | leaf: passes, or after thirty "not yet" answers escalates with what is missing | ρO |
| K1 | The source model and the definition graph: naming and hashing, the closure rule of A7.5, fall-back places with their reason, the rule version and a test that pins it, per-file parts cached by object id | `verify_cache/source_model.py`, `definition_graph.py` (new), tests | intermediate → K2, B; row 40 | none |
| K2 | The reporting key, and the two tree readers it needs (the names directly inside a directory; a gitlink's commit) | `verify_cache/report_key.py` (new), `verify_cache/tree_objects.py`, tests | intermediate → R2; rows 26, 27, 41 | K1 |
| F1 | Filing: the finding key, the lookup that also finds cancelled tasks, the cap, the stamp, the hold on rows under the user's home, the batch submit; the amendment to the contract | `verify_cache/defect_filing.py` (new), `docs/quality-findings-contract.md`, tests | intermediate → R1, C1; row 45 | none |
| R1 | The report command with its four tables, and the filing of tables 1 and 3 | a new module under `verify_cache/`, `cli.py`, tests | intermediate → R2; rows 28, 33, 43, 48 | O6b, F1 |
| R2 | The key figures of A7.6: keys that would not have moved, same key with different inputs, blocked at load, differing load records, fall-back places with places added and removed per landing | the report's module, tests | intermediate → R3; rows 29, 42, 44 | R1, K2 |
| R3 | The two figures read from other stores: the cost of observing from the pass records, the split by run reason from the schedule's block. Delivers πR's check and πC's check, with A7.10's anchor line in the report | the report's module, `cli.py`, tests | intermediate → σR | R2 |
| σR | Add the lane command `verify-cache-report` after the audit | root yaml | intermediate → ρR | R3, σO |
| ρR | Reload and confirm | deterministic | intermediate → πR | σR, E1 |
| πR | A report exists with every section measured (only the split by run reason may read "no producer has written here"), and its most recent filing attempt reached the task server and stayed within its cap | deterministic predicate, re-checking daily | leaf: passes, or escalates as πO | ρR, πO |
| W1 | The working-directory fixture, dormant behind its variable | a new root module registered where `df_pytest_isolation.py` is armed, tests | intermediate → H1 | none |
| H1 | The session-wide home and git masking, dormant behind its variable; `_df_git_env_hermetic` keeps the masked values | the same root module, `df_pytest_isolation.py`, tests | intermediate → C1, θW; row 47 | W1 |
| C1 | The census command of A7.7, with its own interval. Delivers πW's and πH's check | a script under `scripts/`, tests | intermediate → σC; row 46 | H1, F1, O6a |
| C2 | One full verify on each remote verify host with both variables on, its result added to the census record | the census script, tests | intermediate → πW | C1 |
| σC | Add the census lane command | root yaml | intermediate → ρC | C1 |
| ρC | Reload and confirm | deterministic | leaf: the lane's next pass runs the census | σC, E1 |
| θW | A page under `docs/` for test authors: what a test's working directory, home and git configuration are, and when each switch lands | docs | leaf: a docs-only commit | H1 |
| πW | Working directory: the newest census, at most two days old, lists no failing test for it, on the dispatcher, the lane's heavy entries and each remote host | deterministic predicate, re-checking daily | leaf: passes, or after thirty "not yet" answers escalates with the remaining sites | ρC, C2 |
| W2 | The switch, working directory: on for every run, with a guard test | the root module, `tests/repo_guards/`, tests | leaf: the guard is green at every verify from this landing on | πW, θW |
| πH | Home and git: as πW, read from a census taken after W2 landed | deterministic predicate, re-checking daily | leaf: as πW | W2 |
| H2 | The switch, home and git, with a guard test that the session's home is the empty one and git reports no configuration from outside it | the root module, `tests/repo_guards/`, tests | leaf: the guard is green at every verify from this landing on | πH |
| σX | Take the census command out of the yaml | root yaml | intermediate → ρX | H2 |
| ρX | Reload and confirm | deterministic | leaf: the lane's next pass runs no census | σX, E1 |
| B | Fix the five fall-back places of A7.8, with one test module that pins all five through `source_model` | the five files of A7.8, tests | leaf: A7.8's acceptance for each place | K1 |
| X2 | Retire the enforcement mode | `df_verify_cache_plugin.py`, tests | leaf: row 49 | O5 |
| θ1 | `OPERATIONS.md` § "Per-test recordings" rewritten for stage 1 | docs | leaf: a docs-only commit | X2, σR, σC |
| πC | The capstone's predicate (A7.10) | deterministic predicate, dated, re-checking every two days, in the form of task 12445 | intermediate → μC | πR |
| μC | **Milestone, to Leo: design stage 2 of the per-test level** (A7.10) | task store only | leaf: an escalation to Leo carrying the report and the design record | πC |

At decompose: once μC is filed, task 11957 is cancelled with task 7254 re-pointed at μC in the same
step; the tasks of A7.13 are closed, ordered or parked as it says.

**Same-file order,** by real edges: the observer's root module O2 → O3 → O4 → O5; the plugin O2 → O3 → O4 → O5 → X2 (then
tasks 12710 and 13026); `audit_run.py` and `cli.py` O6a → O6b, then `cli.py` R1 → R3; the report's module R1 → R2 → R3; the test-environment module W1
→ H1 → W2 → H2; the census script C1 → C2 → W2 → H2. The yaml's switches (σO, σR, σC, σX)
are separate edits of one list and are ordered by the scheduler's file locks, not by edges, so that
neither the observation track nor the test-environment track waits for the other. The same holds across
plans: `config.py` (B with tasks 12435 and 12446), `cli.py` (O6b, R1, R3 with 12428 and 12435), `OPERATIONS.md`
(θ1 with 12446). The four new root modules (O1, O2, O5, W1) each add themselves to the yaml's
`lint_command` and to the other places a root module is enrolled; those edits are ordered the same way.

### A7.17 Out of scope: stage 2

Skipping a test at any verify, storing a pass for one test, and what follows from it: the per-test
setting, admission, the composition with the schedule, demotion, the stop rule, the pass marks.
Observation at a task verify or a merge verify. Remote verify hosts. A guard, an alarm or tasks on
fall-back places, and tool rules for them. Reordering conftest imports. The keyer and the recorder as
built.

### A7.18 Open questions (tactical; adds)

9. **How long observations are kept.** Suggested: thirty days. By the stage-1 reviewer's own count an
   observed pass writes about 0.5 GB, so thirty days is about 15 GB. Decide in O6a.
10. **Severity cut-offs for filed rows.** Decide in F1.
11. **The observed run's time limit.** Suggested: one and a half times the module's limit. Decide in O6b.
12. **How a wider fixture's teardown is entered and left;** pytest has no hook around a finaliser. O2.
13. **Where the graph's per-file parts are kept,** and their pruning. Decide in K1.
14. **Whether a wrapper form exists that needs no compiled shim.** If O5 finds one, the build step goes.
15. **A sample for "same key, different inputs" where a key never holds for a day.** A test on the widest
    key changes key at most landings, so two daily passes never compare it, and 72.3% of the sample is on
    it. Suggested: about once a week an observed pass observes its test legs a second time at the same
    head, after the audit's own report is settled and under I20; the report gives the two samples apart.
    Decide in O6b; R2 reports whichever samples exist.
16. **How a site that is a program and a path is written as a finding-key anchor.** The contract's anchor
    is a repository path with an optional `::Type.method`. Decide in F1, in the contract amendment.

### A7.19 Gates walked (author mode, 2026-12-08)

- **G1 (consumer named).** Observation files and pass records → the report (R1 to R3). The source model
  and graph → the reporting key (K2), the report and the B leaves' acceptance. Tables 1 and 3 → F1 →
  tasks; tables 2 and 4 → the capstone. The census → πW, πH. Not met in one respect: the reporting key's
  only consumer in stage 1 is a report; its consumer at a verify is stage 2, which is not designed.
- **G2 (user-observable leaf).** Production signals: πO, πR, ρC, πW, W2, πH, H2, ρX, X2, μC. The O, K, F
  and R leaves are intermediates whose production signal is πO or πR. Leaf B's signal is a test in
  the leaf; its effect on the report is read at πR.
- **G3 (substrate).** A7.12; what is not verified there is a named first step or a predicate.
- **G4 (seams).** A7.13. **G5.** Contract in A7.14, rows in A7.15. There is no integration gate: nothing
  here keys or skips a test; rows 48 and 51 check that observing leaves a verify alone.
- **G6 (premise validity).** Not measured: the cost of an observed pass (arithmetic on ratios taken at
  three workers on four modules, and child tracing on an uncertain base); that ten observed passes arrive
  in fourteen days (`shared` already times out in the audit, task 11848); that B0 to B4 free most of
  `fused-memory`; the closure rule in its exact form.
- **G7 (advisory walk).** INV-1: the observation file's format number; the rule version pinned by a test.
  INV-4: the filing cap with a counted remainder; every predicate escalates after thirty "not yet"
  answers; a test flagged three passes running stops being observed. INV-8: the graph and the report run
  in a lane command's own process. INV-9: one source model, one filing helper. INV-11: "no producer has
  written here", "not yet filed", "loaded before the observer", a pass record that says why it went on
  unobserved. INV-12: the platform list. INV-13: πO before πR, πR before πC. INV-15: no scheduling state is
  added. No waiver.
- **META.** Decomposed and queued without further oversight, stage 1 is complete and coherent, and its
  observing changes no verify. It is deliberately not a complete design of the per-test level: that is
  the capstone's subject, and the design record says what is open.

### A7.20 What the decompose changed (2026-12-08)

The leaves above are as filed. Against the text Leo ruled to commit, the decompose changed what this
section lists. Two sentences of the ruled sections changed with it: A7.2 now says when a pass counts as
observed, and A7.10's predicate re-checks every two days.

- **O6 is two leaves.** O6a holds the parts that run at every pass from the day they land (the pass
  record with CPU per module, the store and the log directory outside the tree) and has no prerequisite,
  so unobserved passes are measured from early on. O6b is the observed pass. "O6" elsewhere means the pair.
- **The five fall-back places are one leaf, B.** Two of the five are `fused-memory` files, whose own suite
  cannot import the source model, so one test module in `orchestrator` pins all five.
- **E1 is new.** The reload step as landed (`scripts/reload_orchestrator_config.py`, task 13004) walks
  mappings only and cannot confirm one entry of `git.offline_lane_commands`. E1 adds a key-match segment
  (`offline_lane_commands[name=verify-cache-audit]`) and `--expect-absent`. Every reload step here depends
  on it. ρO expects the audit entry's exact command line; ρR and ρC expect their entry to exist; ρX expects
  the census entry to be absent.
- **C1, F1 and O3 stay whole,** although the stage-1 review called each several mechanisms. Each is one
  module with one purpose and sits inside the project's size band for a leaf; splitting would add serial
  landings in one file and nothing else.
- **Each predicate's check has a producer and a fixed command line,** run through the generic gate runner
  (`scripts/check_write_triage_readiness_gate.py`) from the main checkout. Each answers 75 for "not yet".

  | Predicate | Delivered by | Command |
  |---|---|---|
  | πT | O5 | `.venv/bin/python scripts/check_lane_entry_green.py --command cost-class-off-gate-scripts --tree-holds tests/scripts/test_df_child_trace_host.py` |
  | πO | O6b | `.venv/bin/orchestrator verify-cache observed-pass-check` |
  | πR | R3 | `.venv/bin/orchestrator verify-cache report --check` |
  | πW | C1 | `.venv/bin/python scripts/verify_cache_env_census.py --check working-directory` |
  | πH | C1 | `.venv/bin/python scripts/verify_cache_env_census.py --check home-and-git` |
  | πC | R3 | `.venv/bin/orchestrator verify-cache report --capstone-check` |

  The lane entries are named `verify-cache-report` and `verify-cache-env-census`. πT's check reads only
  the tracer's own tests in the lane entry's record, so an unrelated red test there does not fail it.
  πC re-checks every two days, not daily: its expected wait is up to five weeks, and the runner escalates
  a check as stalled after thirty "not yet" answers in a row.
- **What πR requires** is narrower than its row first said. Every section is measured, and only the split
  by run reason may still read "no producer has written here". The most recent filing attempt reached
  the task server and stayed within its cap; every attempt looks up existing keys, even with nothing to
  file. No filed task is required: a report whose rows are all held (under the user's home, before H2),
  already filed or waiting on the curator must not hold the capstone.
- **Names the leaves must use,** because a predicate or another leaf reads them. The observation variable
  is `DF_VERIFY_CACHE_OBSERVE`. The two test-environment variables are `DF_TEST_TEMP_WORKDIR` and
  `DF_TEST_EMPTY_HOME`. A tree holds the working-directory switch when it holds the guard test
  `tests/repo_guards/test_test_working_directory_is_temp.py`, and the home switch when it holds
  `tests/repo_guards/test_session_home_is_masked.py`. πH reads a census taken at a head that holds the
  first. The report files a row under the user's home only from an observed pass whose head holds the
  second, so that rows the switch has since removed are never filed.
- **The capstone's two days are read from git history,** because the store is pruned. The home switch
  landed on the day its guard test reached main. Observation went live on the day the audit entry's
  command on main first carried `--observe-every-hours` (leaf σO's landing; ρO applies it within the
  hour). Each is the date of the commit on main's first-parent history.
- **The census** compares a module's suite with the audit's result at the same head, and a
  `cost-class-off-gate` entry with that entry's own lane run at the same head, since the audit never runs
  those tests. It does not run at a head whose audit was observed, and stays due. A remote host's result
  counts for seven days; C2 runs a host's verify again when its result is missing, red, older, or
  taken before a switch that main now holds.
- **Three prerequisites changed.** C1 also waits for O6a, whose pass record says whether an audit result
  was observed; O6a is not an observation leaf (it has no prerequisite and observes nothing), so A7.7's
  "no leaf of theirs waits for an observation leaf" still holds. X2 waits for O5, not O2: O2 to O5
  each declare the plugin file, and X2 edits it after them. θ1 waits for the two lane entries it
  documents (σR, σC).
- **O5's tests of class `host` fail, and do not skip, where ptrace is refused,** so that a pass recorded
  on the lane means they ran. If the agent's sandbox refuses ptrace, its blocker asks for one thing: the
  result of that test file run from the task's worktree by someone with an unsandboxed shell on the
  dispatcher.
- **A pass without child tracing is still an observed pass.** When only the shim does not build, the pass
  record's `shim` field says so and the pass counts; "gave up" is for a pass with no observation at all.
- **New root modules** (O1, O2, O5, W1) are enrolled wherever `df_pytest_interception.py` is: the yaml's
  `lint_command` with its pin in `CONTRIBUTING.md`, `pyproject.toml`, `hooks/project-checks`,
  `orchestrator/tests/_verify_config_corpus.py`, and the copies made by
  `orchestrator/tests/_verify_cache_plugin_fixture.py` and `tests/scripts/nested_pytest_session.py`. W1 is
  also armed in every conftest that arms `df_pytest_isolation.py`, with the pins in
  `tests/scripts/test_basetemp_git_isolation.py`.
- **Report details.** R2 keys each observation at the trees merge verifies verified (the stage-1 review
  names `merge_verify` events' `merge_sha`) and counts the trees it could not read, since a candidate that
  never landed can be pruned. Its work is incremental and bounded per run, because the lane runs the
  report after every audit. R3 decodes the schedule's per-file code in the decisions' order and checks
  the block's `enumeration_digest`. R1's third table says, per test, whether the lane's own run records
  show it cleared in unobserved passes over the same days.
- **Filing goes through the curator.** A submitted row comes back as a ticket, which the curator may turn
  into a task, combine into an existing task or drop. A row counts as filed once its ticket has resolved
  to a task that carries the key; a combined row gives its key to the target task; a refused or
  cancelled one is recorded as dropped and not submitted again; a ticket still open is resolved at the
  next run. `Filed` therefore reports six states (A7.14).
- **No integration-gate task.** Nothing here keys or skips a test. πR is the end-to-end proof: a real
  observed pass, a real report over it, a real filing. What A7.12 lists as not verified is an `OPEN` row
  of the capability manifest, owed by the leaf that meets it first.

### A7.21 Amendment 2026-12-10 (Leo): the audit is off, and the observed pass is its own command

Leo ruled on 2026-12-10 that the offline lane's cache audit is switched off now, and that what stage 1's
observation needs, one pass a day, is pre-authorised: no person decides it. Where this section differs
from A7.2, A7.6, A7.7, A7.10, A7.14 and A7.15, this section governs.

**Why.** The audit exists to catch a cached result that a landing replayed wrongly. Nothing replays today:
all four `verify_cache` modes are `log` and the registry's `consumed` table is empty. So the audit
protected no replay, while in the seven days to 2026-12-10 it finished 37 full-suite passes, about 5.3 a
day, and was inside a pass 58% of the time: about 20 CPU-hours a day by arithmetic (5.3 passes at about
3.7 CPU-hours each), on a host where CPU is scarce.

**What changes.**

- *The audit is off.* Task 13559 sets `enabled: false` on the `verify-cache-audit` entry, and reload step
  13561 applies it to the running orchestrator. A test of the committed config keeps every `verify_cache`
  mode off `on` while that entry is disabled. With the audit go the flaky-test and red-test tasks the lane
  filed from its full runs.
- *The observed pass is its own lane command.* This replaces A7.2's "Which passes": observation no longer
  rides an audit pass. `orchestrator verify-cache observe-run --every-hours 24` (leaf O6b, task 13323)
  runs every module's test suite with the observer on when no usable observed pass has started in the last
  24 hours, and otherwise exits at once. Leaf σO (task 13326) adds it to the lane as the entry
  `verify-cache-observe`; step ρO (task 13329) applies that to the running orchestrator.
- *A usable pass.* A pass is usable when more than half of the modules completed their observed session in
  it and left their observations in the store. The due rule, the check of predicate πO and the capstone's
  count all use that one definition, so a pass in which most modules timed out neither ends the day's
  attempt nor counts toward the capstone.
- *It has no red path.* The command exits 0 when a usable pass ran to its end, whatever its tests did, and
  prints nothing the lane reads as a failing test. A test that fails observed is still run again
  unobserved, to tell a defect of observing (`failed_only_observed`) from a red or flaky test
  (`failed_unobserved_too`). Both go to the store and the report, neither to the lane. So I12 and I13 hold
  by construction: a failure seen under observation never reaches the lane. A module whose observed
  session does not complete is recorded and not run again.
- *It does not fall back to an unobserved pass.* This replaces I20's fall-back. If the store cannot be
  written, the tree cannot be provisioned, the observer does not start, or the pass ends without being
  usable, the command exits non-zero naming no test, and the lane files it as a broken command. A pass
  that was killed part-way is tried again, with at most two passes starting within any 24 hours.
  *Amended 2026-12-30 (task 15649):* a refusal at that bound is not a broken command. It gives the lane no
  verdict (`shared/src/shared/lane_probe.py::NO_VERDICT_EXIT_STATUS`), and exits 1 only when the lane has not
  said it reads that status. A start that failed was already red on its own lane pass, and one that an
  orchestrator restart cut short is not a failure. The bound itself is unchanged.
- *It keeps inside the lane's time limit.* The lane kills a sub-run that outlasts
  `git.offline_lane_run_timeout_secs`, and a killed pass leaves no record. So a pass has one time budget
  taken from that setting: a module whose time limit no longer fits is not started, is recorded as not
  run, and goes first in the next pass.
- *Why not an audit once a day.* A lane command that exits 0 without running is read by the lane as a
  green pass, which would end the audit's open red episodes as "passed". And an audit kept on the lane's
  red path earns further full passes whenever it is red, which it was on 36 of its 59 passes that reached
  a result from 1 to 10 December 2026 (the lane's own run records). Either way "one pass a day" would not
  hold.
- *The census takes its own baseline.* A7.7 compared each module's suite with the audit's unobserved
  result at the same head. No such result exists any more, so the census re-runs the tests that failed
  with both variables on, with neither set, and counts only those that then pass (task 13560; leaves σC
  and C2 wait for it).
- *The cost of observing has no live baseline.* A7.6's figure compares observed with unobserved passes.
  The only unobserved pass records are the audit's of 2026-12-09 and 2026-12-10, which the store drops
  after thirty days. Leaf R3 prints how many pairs it had, and "no producer has written here" when it had
  none; that state does not hold the capstone.
- *The capstone's anchor.* Observation went live on the day main's config first held the entry
  `verify-cache-observe`. A7.10 named an option on the audit entry, which is never added.

**What does not change.** Nothing replays and no pass is stored for a test (I11). The capstone still needs
fourteen days and ten observed passes; each of the ten must be usable.

**Left open, for Leo.** Two measurements lost their plain full-suite baseline: the cost of observing,
above, and the rotating schedule's comparison of a subset replay's time with "the lane's nearest full
audit pass" (plans/rotating-merge-test-schedule-prd.md, leaf A4, and the fourth pass mark of its turn-on
check). That mark cannot be met until Leo has ruled how it gets a baseline; tasks 12428, 12430 and 12450
carry a note. Whether anything like the audit returns is a stage-2 question; section 8 of the design
record states it. Ruled on 2026-12-12: see A7.22.

### A7.22 Amendment 2026-12-12 (Leo): one pass in seven runs plain

A7.21 left one question open. With the audit off, the lane has no plain full-suite run, and two
measurements used the audit's as their baseline. Leo ruled on 2026-12-12: "One daily observed pass in seven
runs plain".

- *The rule.* Every seventh pass of `orchestrator verify-cache observe-run` runs the same test legs without
  the observer: a pass that falls due is plain when the six newest usable passes of the command were all
  observed (`--plain-every`, default 7; task 13736). It takes the place of that day's observed pass, so it
  costs no extra CPU. Its record is marked not observed, says which command wrote it, and carries each
  module's wall seconds and CPU. A plain pass is usable when more than half of the modules completed their
  session.
- *A plain pass that fails does not stop observation.* A plain attempt that left no usable record is tried
  again as plain; after two such attempts in a row the next pass is observed, and the lane shows the
  command red meanwhile.
- *What uses it.* The cost of observing (A7.6; leaf R3, task 13333) compares observed passes with these
  plain ones, and with nothing else. The rotating schedule's subset replay
  (plans/rotating-merge-test-schedule-prd.md, leaf A4, task 12428) takes its baseline from the usable plain
  pass nearest in time on the same host, and the fourth pass mark of that plan's turn-on check is judged
  against it, never against an observed pass. The replay runs its modules one after another, as the plain
  pass does, so that the two times are like for like.
- *What it costs stage 1.* One day in seven has no observations. The capstone's rule is unchanged: ten
  usable observed passes and fourteen days since the anchor. Fourteen days still hold about twelve observed
  passes, so the capstone comes later only if passes fail. The first plain pass comes after the first six
  usable observed ones; until then the cost of observing reads "no producer has written here".
- *The anchor.* Observation went live on 2026-12-12: the lane entry `verify-cache-observe` landed that day
  (task 13326) and was applied to the running orchestrator the same evening (task 13329).
