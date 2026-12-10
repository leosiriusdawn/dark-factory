<!-- DRAFT 5, not committed. This is the draft of a new file, plans/verify-result-cache-prd-a7-per-test.md. Revised for Leo's rulings of 2026-12-08 (two leak counts; decisions 2 to 7 as recommended). Its counterpart is draft 6 of section 14 of plans/rotating-merge-test-schedule-prd.md.

TEXT FOR THE MAIN PLAN (plans/verify-result-cache-prd.md), two insertions:

(1) Header line, after the 2026-12-07 line for task 13049:
> **Amended 2026-12-07** (A7, Leo): the per-test level is redesigned, in `plans/verify-result-cache-prd-a7-per-test.md`. A refusal is a defect with an owner; the key is narrowed toward what a test really depends on; the per-test level works beside the rotating merge-test schedule instead of being switched off by it. The Goal's two per-test lines, § "Per-test tier (DF)", § Admission, A3's "the task role may go `on` first", decisions 2, 3, 5, 7, 8, 12 and 15, invariant I4, R-cache-1's wording, boundary row 17 and open questions 4, 7 and 8 are superseded where that file's section A7.10 says so.

(2) Section, after "Amendment — 2026-11-14 (A6)":
## Amendment — 2026-12-07: the per-test level, redesigned (A7)
The amendment is `plans/verify-result-cache-prd-a7-per-test.md`. It continues this plan's numbering: decisions 20 to 32, invariants I11 to I26, boundary rows 26 to 75, open questions 9 to 14.
-->

# Verify-result cache, amendment A7: the per-test level, redesigned

**Status:** amendment to `plans/verify-result-cache-prd.md` ("the plan"), instructed by Leo on 2026-12-07 after
the per-test investigation of 2026-12-06. Every phase is decomposed now, each leaf behind its real
prerequisites and switched off (A7.16).
**Evidence:** `plans/verify-result-cache-prd.evidence/REPORT.md` ties every figure here to its counting rule;
the scripts that define the key rule and its prices are in that folder, cited by path. They are a record, not
a runnable definition: their path lines were changed for the commit and they need the investigation's scratch
data.
**Code anchors** verified against main `7081ca216a` (2026-12-07), cited by symbol; re-locate them at
implementation time. Measurements are dated provenance, not live counts.

### A7.0 Terms

- A *unit* is the smallest thing the cache keys (the plan, § Units). A *test unit* is one test; a *module
  unit* is one module's whole test, lint or type run; the *tree unit* is the whole verify. The *per-test
  level* is the cache acting on test units.
- The *recorder* is the offline-lane command `verify-cache-record` with the root plugin
  `df_verify_cache_plugin.py` in record mode. The *offline lane* is the background lane that runs commands on
  main's head after landings. A *recording* is what the recorder stores for one test: the list of what that
  test depends on. The recorder is switched off today (task 13119).
- A test's *key* is a hash computed at a verify from its recording and the tree being verified. A *stored
  pass* is a registry entry saying the test passed under one key. A test *replays* when its key matches a
  stored pass: it is deselected and not executed. To *evict* a stored pass is to delete it. A *refusal* is a
  test the recorder does not record; a refused test always runs.
- An *object id* is git's content hash of a file or directory. A *gitlink* is the entry by which git pins a
  submodule to one commit. *First-party* code is code tracked in this repository. A file's *import surface*
  is the hash of its source with every function body cut out (`verify_cache/keys.py::import_print`): it
  keeps every top-level statement, class body, signature, decorator and docstring.
- The *dispatcher* is the host that runs the orchestrator and holds the registry. A *remote host* runs a
  verify the dispatcher sends it. The *toolchain identity* is the set of non-tree inputs in every key: the
  role, the interpreter, the lock file, tool versions, the verify environment and the orchestrator commit
  (`verify_cache/toolchain.py::ToolchainFingerprint`).
- The *schedule* is the rotating merge-test schedule (`plans/rotating-merge-test-schedule-prd.md`), and
  "section 14" is its amendment of the same date. A *move of main* is everything one merge verdict lands. A
  file the schedule runs carries a *run reason*; `VALUE` means its value rule found the file worth running on
  this tree. A file is *credited* when the schedule counts a verify as a real green run of it. The *bound*
  makes a file run once seven moves of main have passed without a credited run. A file *allows replay* when
  the schedule says so (A7.7). An *episode* is the schedule's unit of a red main: the failing checks one
  landing caused.
- The *known-red book* is the schedule plan's record of tests failing on main; a test in it is *armed*. The
  *control run* re-runs a red verify's failing tests on the main commit under it. The *audit* is the
  offline-lane command `verify-cache-audit`, which runs every module uncached on main's head.
- To *demote* a test is to take it out of replay after one of its replays proved wrong (A7.8).
- A *key match* is a test whose key equals that of a stored pass. A *would-replay* is a key match that did
  not replay because nothing may replay yet, in a file that would allow replay; the test runs. A *per-test would-leak* is a would-replay that failed for a cause that was not
  already on main and was not a flake.
- A *level-1 escalation* goes to the automatic watcher; a *level-2 escalation* goes to Leo.

### A7.1 Why

**What the investigation found** (scratch copies; method per figure in the evidence report).

- The recorder records one module, `sampler` (385 tests), and refuses every other whole: 87,310 refusal lines
  in the lane's run at commit `77417b`. About 90 test files (the sum of per-module counts, with overlaps; no single count was taken) do something when pytest loads them that the
  classifier refuses, and `verify_cache/recording.py::_observation` adds every load-time access of a pytest
  process to every test of it.
- Most tests are individually fine: in random samples of 28 to 421 tests per module, under today's
  classifier, 65% to 100% of a module's sampled tests had no refused access of their own.
- Inside a test the observer is nearly complete: against a kernel trace of 3,827 recordable tests it missed
  one access to an existing repository path. Its hole is the time before the plugin is armed.
- The key as built is too wide to pay. Over the 238 merge verifies of seven days, as a share of all test
  time, every refusal ignored, a pass assumed stored at the previous merge verify, tests that start a child
  or open a connection counted as never replayed: the module level alone avoids 15%, the per-test key as
  built 19%, a key of each test's own files 50%. The same model reads about two and a half times high for
  the one figure with a real measurement beside it. In `orchestrator` the key as built replays nothing.
- Tests that start a subprocess or open a connection are 8% of tests and 38% of test time (42% as production runs them, because two modules run some of the same tests).
- A pass is stored under a key built from an older recording's list (the plan, § Per-test tier, corrected by
  task 13049), and a task verify's replay is recorded against no landing.

**What Leo ruled (2026-12-07).** Tests are supposed to be deterministic on the code under test. Each test's
true source dependency is knowable, and the key is to be narrowed toward it. A test that really depends on
something it should not is a test defect, fixed in the test; one that only appears to is a tooling defect,
fixed in the tool or by making the test more legible. The schedule is not to switch the cache off; its
decision D13, which did that, is reopened for the per-test level. The two are composed in a safe form now
and a deep form second.

**What the safe form buys, and its main cost.** Arithmetic from the schedule plan's evidence table (its
evidence 4), not a backtest. It assumes that half of the test-seconds in a file that allows replay can
replay.

| | The schedule alone | With the safe form | With the deep form |
|---|---|---|---|
| One request per merge verify (today) | about 19% of test-seconds run | about 18% (no lower than 16%) | about 12% |
| Batches of eight (not landed, not backtested) | about 38% | about 28% (no lower than 26%) | about 22% |

- At one request: files of non-negative value that are not recently red are 2.5 points, rotation turns
  about 12, and recently red, changed and bound-forced files about 5. The safe form acts on seven dispatches
  in eight (a file really runs on its rotation turn, one dispatch in eight), on the 2.5 points and on the
  recently red files among the 5 that the tree did not change: between 2.5 x 1/2 x 7/8, about 1 point, and
  7.5 x 1/2 x 7/8, about 3. The deep form also acts on rotation turns: 19 - (2.5 + 12) / 2, about 12. In
  batches of eight (23 points of value, 10 of rotation) the safe form saves 10 to 12 points and the deep
  form leaves about 22.
- **The first switch-on reaches less than that.** It acts only on verifies the dispatcher runs itself. Of
  the 524 merge verifies from 2026-11-23 to 2026-12-07 (`merge_verify` events, by their `runner` field), 192
  ran on the dispatcher (37%), 319 on the laptop and 13 on the rented host. On 2026-12-07, the rented
  host's first day, 6 of 29 did (21%). So one to three points are about 0.4 to 1.2 points of merge
  test-seconds on the fifteen-day share and about 0.2 to 0.7 on that day's. Until the next amendment the
  `log` window's counts and the stored passes also come from local verifies only.
- **"Half can replay" is not measured, and the key's own rate is lower than the first drafts said.** With the
  fall-backs priced so far, and once leaf κ0 (A7.16) has rewritten one test guard, about 75% to 80% of tests
  keep their key at a merge verify, and 55% to 65% of `orchestrator`'s (35% of tests, 44% of test time).
  These are counts of tests on an optimistic model (A7.5). Until κ0 lands every `orchestrator` test falls
  back to the widest key. The files that allow replay at one request are also the ones the schedule has just
  judged most likely to catch something, many of them whole-repository checks whose keys move at most
  landings.
- So the safe form on local verifies pays about a point or less, and its share is falling. That is its main cost, and Leo chose "safe then
  deep" with the table before him. Phase 1 pays whatever the replay rate: refusals as owned defects, the
  report, per-file recording, child tracing. Phases 2 and 3 are built behind it, switched off (ruled
  2026-12-08). What makes the two complementary in size is the deep form and replay on remote hosts: their
  design is the next amendment, drafted from the day this one is committed and brought to him with the
  first priced report (ruled 2026-12-08). The deep form's switch stays his decision on the data.
- **The date of the first saving is not known.** It needs phase 3 built, the schedule switched on, fourteen
  days of `log` with the leak probe live, and the pass marks met.

### A7.2 A refusal is a defect with an owner

The recorder's report stops printing one line per refused test (1.2 GB a run). It prints, per module, the
count recorded and three tables. Each row is one *defect site* with the tests it affects and their summed
test time. The site is the innermost repository frame that makes the access; for load-time work, the test
file or helper; for a file a child process reads, the program and the path, so that one environment fix is
one row and not hundreds.

- **Depends on what it should not** (test defects): files of the user or of another checkout, untracked
  state inside the checkout, the network, the desktop's sockets, git's own history, a probe asking whether
  systemd is running, the host's package database.
- **The tool cannot see** (tool gaps): a child whose trace is not complete or that could not be traced, a
  process start by a route the tracer does not wrap, a test whose lists differ between two orders (A7.4), an
  access whose path the recorder could not place.
- **Passes at the gate, fails in the recorder**, in two parts. *Fails when run alone*: the test's file,
  re-run by itself with the observer and the tracer off, fails too (a test defect). *Fails only under the
  observer or the tracer*: it passes in that re-run (a tool defect). The re-run is the one task 12728 landed
  (`verify_cache/record_run.py::_rerun_red_unrecorded`). A test the known-red book or the audit's last pass
  also has red is main's and is listed in neither part.

Rules:

- **The lane command is red only when the recorder itself broke**: no verdict, no shard, a malformed shard,
  an unreadable tree or registry. A test that fails under recording is a row. This changes task 12728's
  behaviour, where such a test failed the run.
- **Three outcomes besides red**, each printed and written to the run record: `complete`; `incomplete` (the
  wall limit of A7.4 was reached; the files not reached are listed and go first next time); `skipped` (the
  last run that ended `complete` or `incomplete` is less than a day old). `orchestrator verify-cache status`
  prints the time and outcome of the last run.
- **A row becomes a task without a person and without a flood.** A background service of the orchestrator
  (the pattern of `flake_debt_drain.py`) files the rows through `curator_submit.py::submit_task_batch`: one
  task per defect site, at most ten new tasks a run, ordered by test time at stake; a row over the cap waits
  and the report counts it as "not yet filed". A row whose site a leaf of this plan already removes (the
  user's git configuration and home files, phase H; a relied-on working directory, phase W) names that
  phase's switch as its owner and is not filed again.
- **The quality-findings contract governs the filing** (`docs/quality-findings-contract.md`, "any later
  instrument"), and the plan points at it. The service mints the finding key of §2 with the defect site as
  anchor, the area by §3's path rule, and a primary tag naming the table (`kind:test-reads-outside-tree`,
  `kind:recorder-cannot-see`, `kind:fails-under-recording`). It runs §8's step 1 (the key lookup) and relies
  on step 3 (the curator's own net). It stamps §8's metadata. Two departures, which leaf κ10 lands as one
  amendment to the contract itself, naming the recorder as an instrument: it does not run §8's step 2, a
  search by paraphrase that needs a reader's judgement; and its run record is a file under `data/`, not a
  committed report (§5), because a lane command cannot commit. The record still carries `run_id`,
  `as_of_sha` and `since`.
- `@pytest.mark.repo_state` stays as the opt-out for a test that is to stay out of replay for good. Each use
  names its owner: a live task, or a row of `docs/legibility/exception-ratifications.yaml` (design invariant
  INV-12, exceptions are owned or ratified). The report lists every marked test and flags a mark whose task
  is closed.
- The enforcement mode (`df_verify_cache_plugin.py::ENFORCE_ENV`) and task 11957 are retired. No verify
  environment ever set the variable.

### A7.3 What the recorder keys instead of refusing

One table classifies every access, whether the test's own process or a traced child made it (A7.4).

| Access | Today | A7 |
|---|---|---|
| A listing of a tracked directory | keyed by the directory's tree id (everything beneath it) | keyed by the names and entry types directly inside it in the git tree |
| A listing of the repository's top directory | refused | keyed the same way |
| A listing or a read below a submodule directory | refused as untracked | keyed by the commit git pins for the submodule |
| A probe or read of a submodule's own path | keyed as absent (`verify_cache/tree_objects.py::keyed_ids` returns nothing for a gitlink) | keyed by the pinned commit |
| A tool cache inside the checkout (`__pycache__`, `.pytest_cache`, `.ruff_cache`, `.hypothesis`); an existence probe of the checkout's own `.git` entry | refused | ignored |
| The record and audit lanes' own log directories | refused, and created inside the tree they measure | moved outside the tree (`record_run.py::DEFAULT_LOG_DIR`, `audit_run.py::DEFAULT_LOG_DIR`) |
| A platform file every process reads, from a closed list; the socket of the name-service cache daemon | refused | ignored, like the interpreter's own files (ruled 2026-12-08) |
| The directory uv keeps its managed interpreters in | refused | treated as the interpreter's own files: the toolchain identity covers it |
| A probe that finds nothing, outside the repository (a search of a `PATH` directory for a program) | refused | ignored. Residual: a program installed there later changes behaviour without moving a key |
| A directory that is only passed through on the way to a file (the directories above the checkout; those leading to uv's interpreter) | refused | ignored |
| A connection to a loopback port that the test's own process tree bound | allowed for the test's own process only | not an input |
| A file of the user or of another checkout (the user's git or tool configuration, the production checkout's account file or `.env`); the systemd runtime directory; the host's package database | refused | refused; listed under "depends on what it should not" (ruled 2026-12-08; phase H removes the largest class) |
| Untracked state inside the checkout that is not a tool cache (`data/`) | refused | refused, listed the same way |
| Any other connection (the network, another loopback port, the desktop's display or message-bus socket); a read of git's object store, refs or `HEAD` | refused | refused, listed the same way |

- **Two tree readers are new**: the names and entry types directly inside a directory, and a gitlink's pinned
  commit. `verify_cache/tree_objects.py` has neither.
- **Listings by names: the residual.** An untracked entry changes what a real listing returns without moving
  the key. `OPERATIONS.md` § "Per-test recordings" lists this residual today; A7 extends it to the top
  directory.
- **Listings by names: what it removes.** The over-wide tree-id key catches, by accident, changes that reach
  a test by routes the recorder cannot see. On 217 judged real failures of ten days, with listings keyed as
  built, no key had a confirmed miss. With listings removed altogether (harsher than keying by names), the
  key as built failed to move in 12 cases and narrower keys in 30 to 54; at least two are real, both through
  a shared pass that runs in child processes. Child tracing and the attribution rules of A7.4 are the fix,
  and they land in phase 1 before the recorder is switched back on.
- **`.hypothesis`** holds stored failing examples, so ignoring it leaves a residual: a pass may replay that
  a stored counterexample would have broken. Two test files import Hypothesis. Phase W moves the default
  database into the test's temp directory, where it is empty on every run.
- **The closed platform list** starts from what the tracing pilot's children touched: the dynamic linker's
  cache; the system's program and library directories (`/bin`, `/sbin`, `/lib`, `/lib64`, `/usr`); locale
  and time-zone data; name-service configuration (`/etc/nsswitch.conf`, `/etc/hosts`, `/etc/resolv.conf`,
  `/etc/host.conf`, `/etc/gai.conf`); `/etc/ssl`; `/etc/mime.types`; `/etc/os-release`; terminal data. The
  pilot was unsure of three: `/usr/local` (tools installed by hand on this host), `/etc/passwd` and
  `/etc/group` (they carry the user's home and shell) and `/etc/ld.so.preload`. It found three outside the
  list that behave like platform files: `/etc/selinux`, `/etc/gnutls`, `/etc/gitattributes`. Leaf κ1 fixes
  the list, with a ratification row per entry (INV-12: the list silences the classifier).
- The recorder clears `OLDPWD` for its pytest processes: a shell probes the directory it names (388 of the
  pilot's 656 tests met the launching shell's).

### A7.4 Attribution: whose access is it

- **One pytest process per test file, in the recorder only.** What a file and its imports do while loading
  is charged to the tests of that process and no others. Files that share an `xdist_group` mark share one
  process, because the mark means they share state; 78 test files carry such marks (a grep), group names are
  often computed, so the recorder learns the groups by collecting. The largest group, the shared parse of
  the repository in `orchestrator/tests`, joins 26 files (a grep for its constant); the report prints how many files share a process.
  Measured on 24 random files recorded alone: all passed; 21 had no refused load-time access under today's
  classifier; an `orchestrator` file's process imported about 436 repository modules against 1,141 in a
  shared worker.
- **A pass earned alone is not a pass earned together.** The gate runs tests in shared workers, so the
  recorder's own outcome is never a stored pass (A7.6). Every passing test is recorded; the rule that a
  module is recorded only when its whole session is green goes.
- **The observer starts with the interpreter.** A tracked `sitecustomize` module, in a directory the
  recorder puts on its pytest processes' `PYTHONPATH`, starts the one interception layer
  (`df_pytest_interception.py`) and a `sys.addaudithook` listener for opens, listings, process starts and
  connections, so reads made before the plugin is armed are seen. The wrapped stat family stays: CPython
  raises no audit event for a stat. The module does nothing unless the record variable is set, and both that
  variable and the `PYTHONPATH` entry are hidden from every test's children
  (`df_verify_cache_plugin.py::_hide_session_env`). No `sitecustomize` exists in the environment today. No
  `.pth` file is written and the pre-provision command is untouched, so no key moves because of it.
- **Every child process is traced** (Leo's proposal, 2026-12-07). In the recorder only, every child a test
  starts runs under a tracer that follows its descendants, and every path the child tree touches is
  classified by A7.3's table. A tracked file a child tree read is keyed whole, by object id. Nothing is
  inferred from a child's arguments or working directory: `df_verify_cache_plugin.py::classify_subprocess`
  and `::_runs_python` go.
  - *The mechanism* is `strace` around each child's process tree, as the pilot measured it
    (`plans/verify-result-cache-prd.evidence/tracing-pilot/`, section "The wrapper as measured"): `/usr/bin/strace -DD -f --seccomp-bpf`
    over file, process, directory-change and connect calls, called by its full path, with its own standard
    streams on `/dev/null`. The hook is `subprocess._fork_exec`, after every check that reads the test's own
    arguments, with `subprocess._USE_POSIX_SPAWN` forced off so that every `subprocess` child goes through
    the hooked call.
  - *Start routes.* Wrapped: `subprocess._fork_exec`; `multiprocessing.util`'s own call of
    `_posixsubprocess.fork_exec`; `os.posix_spawn`, `os.posix_spawnp` and `os.system`. Not wrappable, so the
    test is refused: `os.fork` and `os.forkpty` (the child is a copy of the observed process) and `os.exec*`
    in the test's own process. The observer sees every start through its audit listener; a start it saw that
    did not go through a wrapped route refuses the test. In the pilot's sample every child went through the
    first route; the others were not exercised. Residual: a start made by compiled code without an audit
    event is seen by neither.
  - *Completeness is a rule.* The tracer holds a lock for its whole life. A child's record is final when
    the recorder can take that lock, the trace file exists and every process in it has an exit line. The
    recorder waits at most one second for it at the test's teardown (the longest wait seen was 0.3 s, one
    observation). A test with a child whose record is not final is refused for that run and listed under
    "the tool cannot see". In the pilot 6 of 656 tests fail the check with the wait and 19 without it.
  - A child started in the setup of a fixture that serves several tests is charged to the fixture, and so
    to every test that can see it; its record must be final by the end of the session. The pilot confirmed
    the need: a fake store server that a fixture starts in one test's setup and stops later.
  - *The test's view of its child is unchanged*: `Popen.args`, the arguments a call returns, `argv[0]`,
    exit status, death by signal, timeouts, standard streams, open file descriptors, parent, process group
    and session. What differs: a child can see that it is traced; a program that uses ptrace itself, or
    needs new privileges (`sudo`), fails; the tracer is one more process of the user. A test with such a
    child changes outcome under the tracer, is listed in the third table of A7.2 and stays refused. No test
    of the pilot's sample did.
  - *The observer opens no file while a test runs* (Leo's ruling through the record-only-reds investigation,
    2026-12-06): `_runs_python` is gone, and traces are read after the test phase has closed.
  - *Pilot.* 656 sampled tests of `scripts` that start a child, each in its own temp working directory,
    with and without the tracer; the repeat on the module's full list was not done. 655 passed and 1 skipped
    both ways; no test changed outcome. CPU at least 1.26 times plain recording (771 against 614
    user-plus-system seconds): a lower bound, because the tracer processes are re-parented away from pytest
    and their own CPU is not counted. 2,663 of 2,664 children were wrapped; the other starts a program that
    does not exist and is left to fail as it would. Tracked files read by a test's children: none for 210 of
    655 tests; median 2, 90th percentile 26, maximum 5,687.
  - *Interposition* (a preloaded library that logs the C library's file calls) was measured beside it and is
    a cheaper partial mechanism, not the mechanism. It cost no measurable CPU. But with its second version 1
    test changed outcome and 27 tests lacked a repository path that `strace` saw (3 of them a tracked file).
    It cannot see statically linked programs or calls made inside the C library. It reports no gap when it
    misses one: its first version missed every stat by a Python child, in 156 tests. And it gives no signal
    that a child's record is final.
  - *What the pilot says about phase H and the ruling on files of the user*, on the same 656 tests. Without phase H, 297
    (45%) are recordable: 1 that nothing disqualifies, and 296 whose only issue is a probe of a path that
    does not exist, which A7.3 ignores (225 of them also met the `OLDPWD` probe). Phase H adds the tests
    whose only real file of the user is git's configuration, 137: about 434 (66%). Treating uv's
    directories as toolchain and fixing the nine reads of the production checkout gives about 455 (69%; 457 with every remaining file of the user ignored, 70% and 35%
    of the sample's test time). An upper bound beyond that: if the 48 tests first disqualified by the
    name-service cache socket (ignored under A7.3) and the 61 first disqualified by a loopback connection
    (mostly the tests' own fake servers; the pilot did not check which ports the tests' process trees bound)
    all become recordable, at most 566 (86%, and 58% of the test time). What then stays refused: the
    desktop's display or message-bus socket (45 and 10 tests), a connection off the host (7 tests, 18% of
    the sample's test time), git's own store or refs (30), and a child record that is not final (6 to 19).
  - The earlier figure "tracing at five times the CPU" was for tracing the whole pytest process and does
    not apply.
- **Data is charged to every test of the process.** A data read, a listing or a child's access made anywhere
  in a recorder process is charged to every test that process ran. The gate spreads one file's tests over
  workers, so a test that found a value warmed by an earlier test in the recorder may read the file itself
  at the gate; and files share a process exactly because they share state.
- **Executed code is charged per test, with three exceptions.** Code that ran while the process loaded is
  charged to every test of the process. The setup of a fixture scoped wider than a test is charged to every
  test that can see it (`df_verify_cache_plugin.py::_FixtureBucket`, unchanged). Two fall-backs of A7.5
  (`memoised_function`, `global_assigned_in_function`) key code another test may have run on this test's
  behalf. Beyond those, dependence on what an earlier test left in the process is a test defect, and the
  next rule is its machine check.
- **Two orders, one answer.** On every run the recorder records a rotating fourteenth of the test files a
  second time with the tests reversed. A test whose lists differ between the two orders is marked
  order-dependent and listed under "the tool cannot see". While marked it is keyed on the union of the lists
  of every test of its process, in every later run. The mark is lifted when a later two-order run of its
  file shows equal lists. The report gives a false-alarm rate: marked tests whose lists also differ between
  two consecutive same-order runs. It is an upper bound, since two days' runs also differ by real changes.
- **What A7 drops, stated openly.** Today's key charges every module a worker imported to every test, by
  import surface. That protects against state left by the import of a module the test never refers to, and
  it is why the key is too wide to pay. What replaces it: the `cross_module_mutation` fall-back; the
  two-orders check; the would-leak count of the `log` window before anything replays; and after switch-on
  the bound and the demotion of A7.8, whose cause class `passes_alone` names this route. Declaring a shared
  helper's reads by hand (`declare_read` in an earlier draft) is dropped: wider fixtures and process-wide
  data already cover it, and no check could have caught a missing call.
- **The lane's budget.** The recorder runs once a day inside the offline lane's one worker
  (`offline_lane.py`), after the audit's run of the same pass. A run counts for "once a day" when it ended
  `complete` or `incomplete`. It takes test files oldest recording first. Expected cost: at least 7 to 12
  CPU-hours (rule: the test share of one full verify, 63% to 88% of 3.70 CPU-hours (the schedule plan gives those shares for wall time; they are applied to CPU here as an approximation); times 1.5 to 2.4 for
  recording a file alone; times 1.26, a lower bound, on the 38% of test time that starts children; one
  fourteenth more for the second order; plus 3 CPU-hours of process starts). It runs four file processes
  side by side at idle priority: two to three hours of wall time if each gets a core. That is optimistic:
  as built, about 4.7 to 6.5 CPU-hours took 1.5 to 4.7 hours of wall time, on a host whose verifies queue.
  Wall limit: four hours, then `incomplete`; files not reached keep their recordings until those pass the
  age limit of A7.6. Two consecutive `incomplete` runs raise one level-1 escalation. While the recorder runs
  nothing else on the lane does: the audit, the lane's other commands, the red path's rechecks and the
  tracer's own tests wait, by at most the wall limit a day. The census of phases W and H is one more full
  suite a day while it lasts (the audit's median pass is put at 82 minutes by a reviewer; no measurement is recorded); a leak probe (A7.8) is minutes. As
  built the recorder ran in every pass and moved passes from every 2 to 5 hours to every 7 to 10, which is
  why it was switched off. The weekly report prints the audit's lag behind landings, the recorder's wall
  time and outcome, and the share of recorded tests with no usable recording; the first is a pass mark
  (A7.9).
- **Each test's working directory is its own temp directory, on every run** (Leo, 2026-12-07): phase W. It
  changes every test run, so it has a census first. Pilot: `orchestrator`'s 2,711 tests that start a
  subprocess, recorded with the working directory moved; all passed.
  `orchestrator/tests/conftest.py::_no_mock_repr_stray_entries` lists the working directory, so its listing
  moves with it.
- **Each test run gets an empty home directory and a masked git configuration**: phase H (ruled 2026-12-08).
  - *Set for the session, before collection*, not per test: `HOME` and `XDG_CONFIG_HOME` point into an empty
    directory made for the session, and git's global and system configuration are pointed at an empty file.
    Work done while a file loads or in a session fixture's setup is covered, which a per-test fixture would
    miss. The directories the toolchain needs (uv's managed interpreters, its cache and its config file) are
    pointed at explicitly.
  - *The existing guard is changed with it.* `df_pytest_isolation.py::_df_git_env_hermetic` deletes
    `GIT_CONFIG_GLOBAL` and `GIT_CONFIG_SYSTEM` at every test's setup and teardown
    (`::_GIT_REDIRECT_ENV`), which would unmask the user's configuration; it is changed to restore the
    masked values.
  - *What is expected to break*, and so the classes the census names: commits that rely on the user's
    identity; `init.defaultBranch`; the user's global ignore file changing `git status` output; uv's and
    npm's caches and pyright's; ssh; the agent CLI's settings.
  - A fixed `PATH` stays out of scope.

### A7.5 The key: narrowed toward what the test depends on

Leo ratified one key on 2026-12-07: the definitions a test's executed code refers to, with a recorded
fall-back to a wider key that is sound by construction.

A recorded test is keyed on: (1) its test file and conftest chain, by object id (the plan's 2026-09-29
amendment A4, unchanged); (2) the data of its process: reads, listings, submodule pins and files a child tree
read; (3) the functions it executed, each by its source with positions removed (`ast.dump`); (4) the
definitions that executed code refers to, by the rule below; (5) the fall-backs below; (6) the module's test
command and the toolchain identity (A7.7).

**The rule for items 3 and 4.** It was measured with the scripts in
`plans/verify-result-cache-prd.evidence/key-rule/`: `fn.py` (the variant it names `F2c`), `srcmodel.py`, and
`closure.py`, which decides which file an import names. In words: a *defining statement* is a top-level
function or class definition, a plain assignment to names, or an import statement, each for the names it
binds. It is hashed with function bodies cut out, so a function contributes its signature, decorators and
docstring, a class its body with method bodies cut, an assignment or an import the whole statement. A *side
statement* is any other top-level statement that is not a docstring: an `if` or `try` block, a bare call, an
assignment to an attribute or an item, `from x import *`.

For each Python file in which the test executed a function:

- (a) each executed function;
- (b) all of the file's side statements, in order;
- (c) the defining statements of a set of top-level names. The set starts from the names the executed
  functions load and do not bind, the names the side statements refer to, the top-level statement enclosing
  each executed function, and the names defined or referred to by any top-level statement that ran a line
  during the test. It is closed under "a defining statement refers to another top-level name of the file";
- (d) one import step: for each name in the set that the file imports from a first-party module, the
  defining statements of that name in the file the import names, closed the same way, with that file's side
  statements and the names they refer to.

For the test file and each conftest, which item 1 keys whole, every first-party name they import is followed
as in (d). A file that is not Python, or does not parse, is keyed whole.

**Measured**, on 2,096 sampled tests of nine modules with per-test line coverage, over the 238 merge verifies
of seven days: the share of tests whose key does not move at a merge verify, pooled by each module's test
count. A count of tests, not test time (the sample carries no durations). A pass is assumed stored at the
previous merge verify; every refusal and the schedule are ignored; `tests/scripts` stands in for `scripts`.
Where a row is a range, its ends are two stand-ins for "the files the test's process loaded" (below).

| Code keyed as | Pooled | `orchestrator` |
|---|---|---|
| every module the test's file imports, directly or indirectly, by import surface | 61% | |
| executed files whole, plus modules imported directly by executed code, by import surface | 75% | |
| executed files whole, and nothing for what they refer to | 89.1% | |
| the rule above, without its fall-backs | 87.9% | |
| the same, with functions that ran at import keyed by their source (as A7.4 writes it) | 87.7% | 78.7% |
| the same, with the three process-wide fall-backs, as the sample's tests stand | 63.7% to 75.2% | 22.9% to 50.5% |
| the same, once leaf κ0 (A7.16) has rewritten one test guard | 77.0% to 82.2% | 59.8% to 70.0% |
| **the same, with the second-step fall-back as well: the figure to plan on** | **74.8% to 80.0%** | **55.2% to 65.3%** |

- **What is priced and what is not.** The three process-wide fall-backs are priced by
  `plans/verify-result-cache-prd.evidence/fallbacks/`. The last row adds `second_step_reference`, and with
  it `re_export` and `unresolved_name`, which alone cost 0.2 to 0.3 points: it is the delta critic's figure,
  on the same sample and pooling, and has not been reviewed. The other fall-backs, the patch-by-string rows
  and the differences listed below are priced by the weekly report. Every one can only lower the rate.
- **How many tests fall back process wide.** 44% of the sampled tests, pooled, and every `orchestrator`
  test, because one guard that runs around every `orchestrator` test
  (`orchestrator/tests/_spawn_seam_guard.py`) looks its targets up by computed name in two functions. With
  that file's sites taken out: 22% pooled and 38% of `orchestrator` (three validators in
  `orchestrator/src/orchestrator/config.py`, 63 or 64 tests each; a package `__getattr__`, 30); counting
  only sites outside test directories, 19% pooled. Rule: a test counts when a function it executed, in its
  own coverage context or a visible wider fixture's, holds a site of the three process-wide rows; files at
  the repository root are left out. It is a lower bound: it sees only calls by bare name, and no site in a
  statement the key holds under (b) to (d).
- **The two ends of a range.** The sample was not recorded one file per process. The low end uses every
  file the sample's one shared worker had loaded (2,318 for `orchestrator`: 2,263 imported files, test files
  included, and 54 Python files read as data), which overstates the set. The high end uses the static
  import closure of the test's own files (a median of 572 for `orchestrator`, against about 436 modules
  measured in one process per file). The high end is not an upper bound: the closure misses computed
  imports and plugins that pytest loads by name. Keying the loaded files by object id instead of import
  surface gives 0.3 to 0.7 points less at every figure: the grain matters little, the number of tests that
  fall back matters much.
- **So the narrow key is bought for safety, and its rate depends on removing sites.** Without fall-backs it
  already moves more often than whole executed files (87.9% against 89.1%); what it adds is that a constant
  or a class a test uses from a module it never runs a line of is in the key. The whole-module ways of
  covering that hole reach 61% to 75%. Leaf κ0 removes the largest site. After it every `orchestrator`
  test's key holds the side statements of `orchestrator/verify.py` and the defining statements of the
  guarded names, which the "after κ0" rows price at nothing. That is optimistic for a file that changes
  often. The other sites are left to the first
  milestone (μ1, A7.16), with the report's table of sites by tests widened, which is what Leo ratified.

**Where the written rule differs from the measured rows.** Each can only lower the rate; the weekly report
prices them.

- A first-party import made inside a function is followed like a top-level one (the measured rows treated
  such a name as local: 664 statements in 85 of the 1,239 covered files).
- Data and children's files are charged to every test of the process (A7.4).
- The fall-backs that the table above does not price.

**The fall-backs.** Counts are sites in the 1,239 files the sample covered
(`plans/verify-result-cache-prd.evidence/key-rule/soundness.json`, `soundness2.json`). *File whole* means the
file's object id replaces items 3 and 4 for that file, and every first-party name it imports is followed as
in (d). *Process wide* means: every first-party Python file the test's recorder process loaded, by import
surface; the functions the test executed, and those that ran while the process loaded, are already keyed by
source.

| Reason recorded | What the analysis sees | In the sample | Grain |
|---|---|---|---|
| `second_step_reference` | a followed defining statement that refers to a name its own file imports (`K = BASE * 2` where `BASE` comes from a third file) | 90% of tests have at least one | each further file, file whole. μ1 may narrow it: many such references are type annotations |
| `re_export` | a followed name that the target file itself imports, typically through a package's `__init__` | 1,070 follows | the chain is followed to the defining file; each file past the first step, file whole |
| `base_beyond_one_step` | a keyed class whose base is imported into its file from a further file | covered by `second_step_reference` | the same |
| `metaclass_or_class_keywords` | a keyed class with a metaclass or class keywords | 6 classes in 4 files | the class's file, file whole |
| `global_assigned_in_function` | a referred module-level name that a function of its file assigns through `global` | 34 names in 23 files; 17 functions in 11 files read one | that file, file whole |
| `memoised_function` | a referred function wrapped by `functools.cache`, `lru_cache` or `cached_property` that did not run in this test | not counted | that function's source is keyed although it did not run |
| `cross_module_mutation` | a loaded file with a top-level statement that assigns to an attribute or an item of an object imported from another module | 4 statements in 3 files | that file, file whole, for every test of the process |
| `star_import` | `from x import *` in an executed or followed file | not counted | the imported module, file whole |
| `unresolved_name` | a followed name that is not a top-level name of the target, or a target that does not parse | 66 follows; 2 targets | the target, file whole |
| `patched_by_string` | a name patched or looked up through a string that a library resolves (`mock.patch('pkg.mod.attr')`), with a literal string | not counted | followed like an import of that name |
| `computed_attribute` | `getattr`, `hasattr`, `setattr` or `delattr` with a name that is not a literal, called bare or through a helper (`monkeypatch.setattr(obj, name, ...)`, `mock.patch` with a computed string); `__dict__`; `vars()` | 141, 7, 20 and 1 bare sites; 8; 11 | process wide |
| `dynamic_namespace` | `globals()`, `locals()`, `eval`, `exec` | 2, 2, 1 | process wide |
| `computed_import` | `importlib.import_module` or `__import__` with a computed name; a followed module that defines `__getattr__` | 9 calls in 7 files; 2 files | process wide |
| `unplaced_import` | an import that names neither a first-party file nor an installed package | not counted | process wide |

- **Why process wide is sound.** Whatever a computed lookup reaches and runs is executed code, which the key
  holds by source. Whatever it reaches and does not run can change the result only through its existence,
  its signature, decorators or docstring, a class body or a module-level value, and the import surface of
  its file holds all of those (`verify_cache/keys.py::_ImportSurface` cuts function bodies and nothing
  else). Residual: the body of a function that is reached and not run by this test still matters when the
  test reads its source or code object, or when an earlier test of the process ran it and its result was
  kept; the two-orders check is the net for the second.
- A fall-back applies to a test when the site is in a function the test executed, or in a statement its key
  holds under (b) to (d). **Every fall-back is recorded** (Leo, 2026-12-07): the recording stores, per test,
  the reason and the site (`path::symbol`), and the reports count tests and test time by site.
- **One module holds the rule** (`verify_cache/source_model.py`, new): the recorder's ingest and the
  verify-time keyer both call it (heuristic 11, SPOT, `docs/code-quality.md`). It carries a *rule version*,
  stored with each recording and written on the verify event; a recording of another version keys nothing.
  A test pins the version to the model's output on a small corpus, so that a change of the rule without a
  change of the version fails.
- **One alarm, so that a later computed lookup cannot silently widen a module again.** When a single
  fall-back site puts more than half of a module's recorded tests on the widest key, the weekly report
  raises one level-1 escalation naming the site.
- **Why the second-step and patch-by-string rows are written in now.** Leo ruled that soundness and
  narrowing patches are decided at the milestones. These two are in early because the route is already
  known, and adding them later would change the rule version and restart the fourteen-day window. μ1 may
  narrow or remove them.
- **Residual, stated.** Load-time effects of a loaded module that a test neither executes nor refers to are
  not in its key, except through `cross_module_mutation`. A bare top-level call that registers something
  elsewhere is the unrecognised form (69 such calls in 37 covered files). Keying the side statements of
  every loaded file for every test of the process is the candidate patch for μ1.

### A7.6 Where a stored pass comes from, and what limits a stale recording

- **A pass comes from a verify, never from the recorder.**
- **Admission is per test.** Today a test's pass is stored exactly when its module's whole test run is
  admitted (`verify_cache/per_test.py::_settled_by_verdict` hands every test unit the module's leg, and
  `verify_cache/recorder.py::_admission` judges that leg, with "a flake was suppressed" true for the whole
  verify). So one red test, or one flake rescue anywhere in the verify, stores no pass for any test of the
  module. Under A7 a test's pass is stored when: the test itself passed in a session that ran to completion
  (the report's test count equals the collected count, no timeout, no worker death, pytest's exit status
  "all passed" or "tests failed": the predicate the known-red subtraction uses, schedule plan 6.7, one
  definition); it was not rescued by a flake re-run (`FlakeSuppression.test_ids`); it is not in the set of
  armed tests the dispatch hands the cache, which is empty until the schedule's leaf wires it; and the
  module is not never-cache, the run was not trivial and the setting is not `off`. The plan's § Admission
  gains this paragraph; module, lint, type and tree units keep today's rule.
- **A recording can be stale**: a landing can make a test read something its recording does not list, and a
  pass is then stored under a key built from the old list.
- **What limits it in the safe form.** The recorder runs daily, and when a new recording's list differs
  from the one it replaces, the passes stored under the old list are evicted. Replay acts only in files that
  allow it, so every test still really runs within the bound, and a wrong replay shows there (A7.8). A
  changed test file or conftest voids the recording at once (A4).
- **A recording keys nothing once it is older than two full recorder cycles, and never sooner than two
  days.** A cycle is the time the recorder last took to reach every recordable test file once. Its test
  then runs. The purpose: a recorder that has stopped must not leave lists trusted for 30 days, which is
  today's limit (`verify_cache/recording.py::RECORDING_MAX_AGE`). And a run that reaches a test file
  replaces every recording of that file: a test it did not record, because it is refused now or fails under
  recording, has none. The price: none while a full pass fits in a day; with a slower recorder the limit
  stretches with it. The weekly report prints the share of recorded tests with no usable recording.
- **Not adopted in the safe form: a recording usable only while every input it lists is unchanged.** On its
  price (A7.10); the bound catches a stale-recording leak within eight moves. Whether the deep form needs
  it is not decided here (section 14 rule 12).

### A7.7 Beside the rotating schedule

Section 14 carries the schedule's side. Seam owners: A7.13.

- **Which tests may replay.** Two facts, both the schedule's (section 14 rule 2). A file *allows replay* at
  a dispatch only when its run reason is `VALUE`, it is not bound-due and it is not on its rotation turn:
  the safe form as Leo ratified it. The planner decides `VALUE` before it tests the bound and the rotation
  turn (`merge_test_schedule/plan.py::_decide`), so a run reason alone would let a file that is always worth
  running replay without limit. The rotation-turn condition costs about nothing: a credited rotation-turn
  run takes the place of the bound's forced run, one dispatch in eight either way. And a dispatch *may
  replay* only when neither the schedule nor the per-test level is tripped. The schedule owns the first
  fact and tells the dispatch (its `mode_state`, section 6.9); this plan owns the second, which lives in the
  demotions store (A7.8). Both survive a restart there.
- **Every merge verify is treated alike.** A train's verify, the solo re-verify and the gate re-verify all
  go through `merge_lane/post_merge_verify.py::run_post_merge_verify`, where the schedule computes its one
  selection per dispatch (schedule plan 6.4), so the per-file rule applies to them as to the lane's own
  verify. When the plan is unavailable there are no run reasons, so nothing replays: a consequence, not a
  restriction.
- **Keyed is not the same as allowed to replay.** The cache keys every recorded test of every file that
  runs, so that a real pass can be stored whatever the run reason, and honours a match only in a file that
  allows replay, at a dispatch that may replay. Other tests are a miss with the reason and run.
- **A replay is not a run.** The schedule credits a file no run at a verify in which any of its tests
  replayed (section 14 rule 3), so its rotation turn and the bound still bring a real run of every test.
- **The key ignores the selection, and nothing else.** For a run of kind `SCHEDULED`, a test's key carries
  the module's test command as planned for a full run: the spec hash (`verify_evidence.py::run_spec_hash`)
  is taken with the excluded targets removed and the scope set back to the full suite. A run that is narrow
  for any other reason keeps its own command. The schedule's task 12428 must keep the exclusions out of the
  raw command. What this gives up: a pass earned beside one set of files replays beside another, which the
  schedule already accepts for a subset run (its decision D7).
- **The module-level test unit and the tree unit stay off under the schedule** (its decision D13). A subset
  run never becomes a module-level hit: `verify_cache/per_test.py::_wholly_replayed` is to be guarded (κ14).
- **A hole, and why it is latent.** The schedule's S9 was to be applied through
  `verify_cache/policy.py::decide`'s never-cache argument, which returns a miss that still carries a key,
  and `verify_cache/replay.py::_tests_decided_one_by_one` admits such a miss. Leaf κ8 closes it: under the
  per-test setting `off` no recorded test is keyed at a merge verify. Until then nothing can replay through
  it: `merge_mode` is `log` and no leaf sets it `on`.
- **A verify keys only the recorded tests of the files it runs,** at both roles. Today
  `verify_cache/replay.py::_test_decisions` keys every recorded test of a module (task 12825 measured 38 to
  47 s for 20,000 synthetic recordings). For the task role this keeps the cost small: a task verify runs
  changed test files, whose recordings are void, and guard files.
- **The setting.** `verify_cache.per_test_merge_mode: off | log | on`, default `off`, hot-reloadable. It
  governs the merge role's test units; `verify_cache.merge_mode` keeps governing tree, module, lint and type
  units; neither widens the other (ruled 2026-12-08). The table is the normative copy; section 14 rule 5
  repeats it word for word. Where two rows fit a merge verify, the one lower in the table wins.

| The schedule's effective mode | Per-test setting `off` | Per-test setting `log` | Per-test setting `on` |
|---|---|---|---|
| `off`, or a project with no schedule | Nothing is keyed. | Nothing is keyed: no file has a run reason, so no key match could be judged. | Refused when the config loads. |
| `log`, set in the config (record-only) | Nothing is keyed. | Every recorded test of every file is keyed. Every test runs. Admitted passes are stored. Key matches are counted by run reason; one in a file that would allow replay is a would-replay. | Refused when the config loads. |
| `on` | Nothing is keyed. | As the row above, for the files the schedule runs. | A test whose key matches a stored pass replays if its file allows replay. Every other test of a file that runs is executed, and its admitted pass is stored. |
| `log`, because the stop rule tripped the schedule | Nothing is keyed. | As the record-only row. | As the record-only row: the dispatch may not replay. |
| `on`, while the per-test level is tripped | Nothing is keyed. | As the `on` row's `log` cell. | As the `on` row's `log` cell: the dispatch may not replay, and the schedule keeps leaving files out. |
| `log` or `on`, and the plan is unavailable for this dispatch | Nothing is keyed. | Every recorded test is keyed, every test runs and admitted passes are stored. No key match is counted by run reason: no file has one. | The same as `log`: nothing replays. |
| `log` or `on`, a merge verify on a remote host | Nothing is keyed. | The remote host keys no test, and no per-test pass is stored from it, until the next amendment. | The same as `log`. |
| Any mode, a task verify | Not governed by this setting. `verify_cache.task_mode` governs it and stays `log`: the tests of the files the verify runs are keyed, every test runs, nothing replays. | The same. | The same. |

- **Refused when the config loads:** `per_test_merge_mode: on` unless `merge_test_schedule.mode` is `on`; and
  `per_test_merge_mode` other than `off` with `merge_mode: off` (the merge role's cache is then off before
  any read). The refusal names the fix.
- **The other switches.** The plan's decision 8 (three days of `log`) is the role's. The per-test level has
  its own window: fourteen days from the day the setting and the leak probe are both live, then pass marks
  (A7.9). The kill switch of the plan's § Audit still forces a miss at every level.
- **Remote hosts: nothing in this amendment.** A remote merge verify keys no test, replays nothing and
  stores no per-test pass: the plan's rule A5.3, that the per-test level acts on the dispatcher only,
  stays. So until the next amendment the `log` window's counts and the stored passes come from local
  verifies only, 37% of merge verifies over fifteen days and 21% on the rented host's first day (A7.1). The
  next amendment's first piece is observation: the dispatcher keying a remote verify's tests afterwards,
  from the tree it pushed and the toolchain identity the remote reported. Three things stand in its way and
  are that amendment's first requirements. A remote result carries no per-test outcomes (task 12335,
  pending, brings them back) and no per-leg "the session ran to completion", and once the schedule is `on`
  the remote's own module admission is refused, so nothing says which passes may be stored. Counts made
  after the verdict has returned need an event of their own and a redeploy. And a pass stored from a remote
  verify would later replay in a local one, which is new for test units. Replay itself on a remote host
  further needs: a list of tests to replay that travels as a file (a remote holds no recordings, and a list
  of node ids can exceed the 131,072-byte limit of one command argument); a bound on the verdict's size; the
  clean-working-copy check (`verify_cache/replay.py::_working_copy_changes`) on the remote; and a counted
  fall-back when a mismatch runs everything (INV-4, a fall-back needs an alarm).
- **The known-red book.** A must-run file never allows replay. A book entry is cleared only at a move whose
  verify credited the file. Arming a check evicts its stored passes (section 14 rule 8).
- **Where the cache is not consulted.** A verify consults the cache only when its caller hands it a
  `CacheAccess` (`verify.py::_joined_cache_access`). The control run, the search, the batch scan, the flake
  gate's re-run and the subset replay hand it none; one test enumerates the callers that do.
- **After a redeploy** every per-test key changes (the orchestrator commit is in the key). Files that allow
  replay run on every verify unless replayed, so they re-earn their passes at the first verify afterwards.

### A7.8 When a replay was wrong: demotion, cause, fix, return

Leo ruled that a wrong replay demotes the one test, and on 2026-12-08 that replay leaks are counted apart
from the schedule's leaks. He asked how demoted tests are tracked, how a leak is root-caused, how causes are tracked and fixed, and how a
test returns.

- **Two counts.** The schedule's stop rule counts only its own leaks; its ruled text is unchanged (section
  14 rule 10). An episode in which a test replayed is a *replay leak*. The schedule's search classifies it
  and reports it to the cache, which demotes every replayed test of the episode and counts the episode
  once in the per-test level's own stop rule. Test units add nothing to the plan's decision 7 (two leaks in
  seven days), which keeps governing tree, module, lint and type units. This answers the plan's open
  question 8. The cost of two counts: the total accepted is the sum, 1.25 leaks per 100 landings at the
  defaults.
- **The per-test level's stop rule** (`verify_cache/replay_stop.py`, pure; its state beside the demotions).
  The setting is an accepted rate of wrong replays per 100 landings, default 0.25, Leo's to set. The trip
  count is the smallest number whose chance at that rate, in a trailing window of 300 landings, is at most
  the schedule's own false-trip chance (0.012): 4 at the default, 3 at 0.1, 6 at 0.5. Two trips: replay
  leaks in the window reach the trip count; or a replay leak has stayed unfixed for the schedule's
  `max_red_hours`. A trip returns only per-test replay to `log` and files one level-1 escalation; the
  schedule keeps leaving files out. The level re-arms itself when a full trailing window holds fewer
  settled per-test would-leaks than the trip count and no expired replay episode is open. No person is
  needed.
- **One path classifies** every late failure, whichever detector found it: the schedule's search for the
  causing landing (its 6.8). The cache answers "did this test replay at this verdict" from its consumed rows
  (`verify_cache/recorder.py::consume_replayed` already writes one per replayed test against the verified
  commit). So that "no row" can be told from "no record", the dispatcher writes one marker row for every
  merge verdict while the per-test setting is not `off`, with the fact it records: tests could replay here,
  or none could (a remote verify, an unavailable plan, a caller without a book). A verdict under `off`
  answers "did not replay" from the setting on its event. Only a verdict whose marker is gone answers
  "missing", and the search then classifies unsettled, never "ran and passed". The search maps an advance of
  main to its verdict's commit before asking (section 14 rule 9), so a replay inside a batch is found.
- **A demotion is idempotent on state.** A test already demoted and not yet returned is not demoted again,
  whatever the landing or the detector (the audit charges the head it ran on, usually a later landing than
  the cause). "Again" means after a return.
- **Tracking.** One home that survives deleting the registry: `data/orchestrator/verify_cache_demotions.db`,
  written only through `verify_cache/demotion.py`. A demotion row holds the test, its state, the tree its
  replayed pass was earned at and the verdict it replayed at, the first commit where it failed, the list its
  dropped recording held, how many times it has been demoted, its cause class and its cause task. A second
  table holds the probe result of each per-test would-leak, which demotes nothing. A demoted test's stored
  passes are evicted, its recording is dropped, and it is never replayed; the daily recorder still records
  it. If the store cannot be read, nothing replays. `orchestrator verify-cache status` prints the count;
  both reports list every demoted test with its age and cause.
- **Finding the cause, mechanically first.** A demotion, or a per-test would-leak, queues a *leak probe*
  for that one test. It runs as a step of the daily record command, oldest first. It gets each tree and its
  environment the way the schedule's search does: a throwaway worktree at the commit, provisioned as the
  gate provisions its own (`git_ops.py::GitOps.ephemeral_worktree`, as the batching plan's tree run uses it,
  task 11050, landed). Provisioning a tree took 99 s in the audit's narrowed confirm; a probe needs two
  trees, so about four minutes and the recording of one process. Its steps:
  1. Run the test alone at the first red commit, with every observer on and the whole process tree traced.
     If it passes, its failure depends on company or on something that is not code: class `passes_alone`.
  2. If it fails: compare what it used with what its dropped recording listed, among the paths that differ
     between the two trees of the wrong replay. If no changed input turns up: `unexplained`.
  3. If one does, record the test the same way at the commit of the dropped recording. The input absent
     there means the test acquired it later: `stale_recording`. Present there means the daily recorder
     missed it, and the place the full trace found it gives the class.

  | Cause class | Meaning | Whose defect | Returns by |
  |---|---|---|---|
  | `stale_recording` | the test reads the input now; its recording predates that | none: the window A7.6 limits | the list rule |
  | `incomplete_trace` | a child read it and its record was wrongly taken as final | tool | the list rule |
  | `before_observer` | read before the observer started | tool | the list rule |
  | `key_too_narrow` | a definition the key's rule did not follow | tool | the list rule |
  | `listing_residual` | an untracked entry of a listed directory | the test, or the checkout's hygiene | the test rule |
  | `passes_alone` | the failure does not reproduce alone: company in the process, the clock, the machine | the test | the test rule |
  | `unexplained` | fails alone, and no changed input was found | open | a re-run probe naming a class |

- **Tracking and fixing causes.** The probe's result is filed by the rule of A7.2: one task per cause site,
  so a second leak with the same cause joins the first task. The breakage itself, main being red on that
  test, is the known-red path's and has its own fix task.
- **Returning, with no person and no task writing the store.** The filing service reads each cause task's
  status.
  - *The list rule*: the cause task is done (or the cause is `stale_recording`), the test has been recorded
    at a commit containing the fix, and the key from that recording differs between the tree its replayed
    pass was earned at and the verdict it replayed at. Those are the two trees of the wrong replay itself, so
    a difference is the proof that the new list holds what was missed.
  - *The test rule*: the cause task is done, and the test's own function or a fixture it uses has changed
    since the demotion, read through the source model. An edit elsewhere in its file does not count.
  - *`unexplained`*: when the cause task is done, the probe is re-run at a commit containing the fix and the
    class it finds then applies.
  - *A limit on repeats, and no test left stuck* (INV-4, a fall-back needs an alarm). At a third demotion,
    or when a cause task has been done for seven days and the test has not returned, the filing service
    files one task that gives the test the owned opt-out marker of A7.2, and one level-1 escalation names
    it. A marked test is not recorded. It returns when a later task removes the marker.
- **A test's stored passes are also evicted when it is armed** in the known-red book.

### A7.9 Measuring before switching on

- **The recorder keeps what it observed**, outside the lane tree, for fourteen runs (about 260 MB a run as
  built), and stores each test's measured duration with its recording.
- **Three producers, one figure each.**
  - *The verify event* (κ13) carries what only a real verify can count: key matches by run reason, for all
    nine reasons, with their seconds (each test's recorded duration) and how many ran red; the would-replays
    among them, which are the matches in files that would allow replay; the keying seconds; the rule
    version. Matches under the rotation and bound reasons are the deep form's reach at real verifies.
  - *The weekly report* (`scripts/verify_cache_per_test_report.py`, κ9, and a lane command that runs it when
    the last report is seven days old) computes everything off-line from the kept observations, the verify
    events and the schedule's record: the share of tests whose key did not move, by test time and by count,
    for the key and for whole executed files, overall and by run reason; fall-backs by site, with the alarm
    of A7.5 when one site widens more than half of a module; the tables of
    A7.2; the share of merge verifies by host and by caller; the lines of A7.4's budget; demoted tests by
    cause; and, for each recorder run, whether phase H was live. It settles the event's red would-replays
    into per-test would-leaks, using the flake verdict and the main-red verdict of the same verify. Where a
    producer has not written it prints "no producer has written here".
  - *The per-test stop rule* (κ15, phase 3) holds settled per-test would-leak rows for its re-arm, beside
    the demotions.
- **Per-test would-leaks are the measured source for the expected cache-leak rate.** Each queues the leak
  probe of A7.8, demoting nothing.
- **Two biases of the `log` window, stated.** In record-only a `VALUE` file is credited at every move, so it
  is never bound-due and would-replays are counted on eight dispatches in eight: about a seventh high. And a
  test's seconds are the recorder's, taken alone and observed, not the gate's.
- **The switch-on has pass marks,** Leo's to change, and is offered as pre-authorised on them in the form he
  ruled for the schedule on 2026-12-06 (ruled 2026-12-08). A predicate with a daily re-check runs the
  report's `--turn-on-check`: on a pass the switch proceeds; a mark that is only late answers "not yet"; a
  mark that fails escalates to him and the level stays in `log`. The marks:
  1. fourteen days in `log` under the current rule version, counted from the day the setting and the leak
     probe are both live;
  2. over the window, the per-test stop rule would not have tripped on settled per-test would-leaks:
     fewer of them than the trip count among the window's landings whose verify keyed tests. "Not yet" while
     a red would-replay of the window is unsettled;
  3. no per-test would-leak of the window is `unexplained` ("not yet" while a probe is queued);
  4. at the median dispatch, the would-replays' seconds exceed the keying seconds;
  5. the recorder's last run ended `complete` ("not yet" otherwise), and every row of "fails only under the
     observer or the tracer" has an owner task ("not yet" for a row still waiting behind the filing cap);
  6. the audit's median lag behind landings over the window is at most one and a half times the baseline
     that ρ1 stored when the recorder was switched back on (the days since 2026-12-07, when the old recorder
     went off). The budget of A7.4 takes at most 5.4 hours in 24, which lengthens the average wait by under
     a third.
- **After switch-on** the nets are the bound, the known-red path and the per-test stop rule, with the audit
  second.

### A7.10 Resolved design decisions (continues the plan's list), and the text they change

20. **A refusal is a defect with an owner** (Leo, 2026-12-07). Three tables; enforcement and task 11957 go.
21. **A replay is not a run, and replay acts only where the schedule's file allows it** (Leo: the safe
    form). The deep form is a second step with its own switch and his decision.
22. **A wrong replay demotes the test and counts in the per-test level's own stop rule** (Leo, 2026-12-07
    and 2026-12-08), one episode once: not in the schedule's stop rule and not in the plan's decision 7.
23. **One key: executed functions and the definitions they refer to, with recorded fall-backs** (Leo).
24. **One process per test file in the recorder; shared workers at the gate.**
25. **Children are traced in the recorder; nothing is inferred** (Leo's proposal).
26. **Data is charged to every test of the process; executed code to the test.**
27. **A pass is admitted per test.**
28. **The per-test key ignores the schedule's selection and nothing else** (not objected to by Leo).
29. **The task role stays observe-only** (not objected to by Leo). The ground of the plan's amendment A3,
    that the gate runs every unit a task-role replay skipped, stops holding once the schedule leaves files
    out.
30. **Each test's working directory is its own temp directory, on every run** (Leo), as its own phase.
31. **The cache is never consulted in a control run, a search, a scan, a flake re-run or a subset replay.**
32. **Replay needs a recording young enough (A7.6) and an available plan.**

**Ruled or decided text of the plan that this amendment changes.**

| Where | Today | Under A7 |
|---|---|---|
| R-cache-1 (ruled 2026-09-19) | "a per-unit green replay under an identical spec hash and identical keyed inputs is evidence" | For a test unit under the schedule, "identical spec hash" reads "identical module command": the module's test command as planned for a full run. The cache still never narrows a plan; the schedule does, by its own ruling. |
| Decision 2; invariant I4 | "Spec hash in every key"; "Spec hash inequality ⇒ different key" | For a test unit the spec is the module command. Task-role and merge-role entries still never serve each other: the role is a toolchain input. |
| Decision 3 | registry, policy, events, audit and kill switch are tier-agnostic | Admission is per test for test units. The kill switch does not count test units. |
| Decision 5 | "Observed keyable inputs, declared unkeyable inputs ... a mandatory marker" | Observed inputs; a refusal is a defect with an owner; the marker is an owned opt-out; observation includes a tracer around each child. |
| Decision 7; open question 8 | two attributable leaks in seven days disable the cache; each charged test unit counts | Test units do not count. Open question 8 is answered; its ticket closes at decompose. |
| Decision 8 | "Log mode three days, then rely on the audit" | For the merge role's test units: fourteen days in `log`, then pass marks; afterwards the bound and the known-red path, with the audit second. |
| Decision 12 | "Registry is derived state ... deleting it is a cold start" | Still true of the registry. Demotions live in their own store. A verdict whose record is gone classifies as unsettled. |
| Decision 15; amendment A3 | "the task role may go `on` before ε" (ε is the plan's audit leaf, task 5655) | Withdrawn. The task role stays `log` until decision task τ. The merge role's test units have their own setting. |
| Decision 17; A5.3 | the per-test level is dispatcher-host-only | Unchanged. The next amendment changes both. |
| § Goal | "task-leg post-rebase re-verify demand ... falls by 3 to 5 h/day at the per-test tier"; "a further 0.5 to 2 h/day" | Both withdrawn; A7.1 replaces the merge figure. A task-role turn-on needs: the rule that a file with a task-replayed test counts as changed at that request's merge verify; a record of task replays against a landing; and Leo's ruling on gate 7254. |
| § Per-test tier (DF); § Units, row "test" | declared unkeyable inputs; "spec hash keeps their entries apart"; the row's key inputs | A7.2 to A7.5. The role in the toolchain identity keeps the entries apart. |
| Boundary row 17; open questions 4 and 7 | enforcement; the audit lane's wall with the tracer on; the per-test tier on remote runners | Row 17 withdrawn. 4 is superseded by A7.4's budget. 7 is the next amendment. |

**Considered and priced.**

- *A recording usable only while every input it lists still has the content it had when recorded.* On the
  key-width sample (same rule as A7.5's table) the share of tests that replay falls from 87.9% to 32% with
  one recording a day (26% to 40% by the hour), 49% every eight hours, 60% every four, 68% every hour; even
  a recording after every landing loses two runs per key change instead of one. Not adopted in the safe
  form, on that price. (`plans/verify-result-cache-prd.evidence/strict-rule/`.)
- *Observing a test at the verify whenever it has to run.* The one design that gets soundness and the full
  rate. Out of scope: accesses cannot be attributed inside the gate's shared workers; it puts the tracer on
  the merge path; remote hosts would need the recorder.
- *Charging executed code to every test of the file.* The share falls from 87.9% to at most 87.6% (only
  sampled tests could be united; computed ad hoc from the sample's arrays, no script kept, so the evidence
  report marks it not reproducible). Not adopted: such dependence is a test defect and the two-orders check
  finds it. It is the simpler sound alternative if μ1 finds the check too weak.
- *Re-recording a test file only when one of its recorded inputs has changed.* Sound to the extent the list
  was complete when made. About 16% of sampled tests had no key move in 24 hours (also ad hoc and not
  reproducible), so at one run a day it saves about a sixth of a run. Not adopted at a daily cadence.
- *Keying by import surface as a first step*, and *hashing files of the machine or the user into the key*:
  not offered; the first misses definitions two imports away, the second is never complete.

### A7.11 What Leo has ruled, what is written in, and the decision that is still his

**Ruled on 2026-12-07.** Reopen the schedule's cache-off rule for the per-test level. Safe form now, deep
form second behind its own switch, decided by him once observe-only data has priced it. A wrong replay
demotes the one test. Keys narrowed to the definitions a test's executed code refers to, with a logged wide
fall-back and milestones to review leaks and fall-backs. A temp working directory per test on every run.
The recorder off until the rebuild lands (done). Task 11957 retired and task 7254 re-pointed in the same
step. Not objected to: the per-test key drops only the schedule's selection; task verifies stay
observe-only; the schedule's turn-on is not held for any of this, so its task 12446 gains no dependency on
a leaf of this plan. Proposed by him: trace every child process.

**Ruled on 2026-12-08.**

- Replay leaks and the schedule's leaks are counted separately (A7.8). Nothing in the schedule plan's stop
  rule changes.
- The designs of replay on remote hosts and of the deep form are written now and brought to him with the
  first priced report, at μ1. The deep form's switch stays his decision on the data.
- A test that reads a file of the user or of another checkout is refused and listed as a test defect until
  fixed, one task per site; the closed list of platform files is ignored like the interpreter.
- Per-test replay for merge verifies is switched on by a check against the pass marks of A7.9, with no
  further decision from him unless a mark fails.
- The per-test setting is its own switch and does not need the cache's merge mode `on`. This amends the
  plan's decision 15.
- Everything is built before the first priced report, switched off.
- Every test run gets an empty home directory and a masked git configuration (phase H).
- This amendment and section 14 are committed direct to main.
- Not objected to: one leak is one episode; the recorder joins `docs/quality-findings-contract.md` as an
  instrument with two departures; the opt-out marker names an owner, and a test demoted three times is
  given it by a filed task; demotions are kept in their own store; this amendment is a file of its own with
  its evidence committed as a record.

**Written in unless he objects.** Proposed to him on 2026-12-08 in this form; his answer is awaited.

1. *A recording's age.* A recording keys nothing once it is older than two full recorder cycles, and never
   sooner than two days (A7.6). Why: a recorder that has stopped must not leave lists trusted for 30 days.
   Price: none while a full pass fits in a day; with a slower recorder the limit stretches with it; the
   weekly report prints the share of recorded tests with no usable recording.
2. *No special case for a train's verify, the solo re-verify or the gate re-verify.* The earlier draft
   refused replay there. The reason given concerned where a late failure shows up, not where a replay may
   happen, and the restriction was unpriced; it is dropped. Those verifies get the schedule's selection
   like any merge verify. That nothing replays when the plan is unavailable is a consequence, not a
   restriction.
3. *The test guard is rewritten* so that its lookups are static (leaf κ0). What follows from it: every
   `orchestrator` test's key then holds the top-level statements of `orchestrator/verify.py` and one
   function's signature, which the priced figures count as nothing, optimistically; 38% of `orchestrator`
   tests still fall back to the widest key through other sites, which are left to μ1. What guards against a
   repeat: the weekly report raises one level-1 escalation when a single site puts more than half of a
   module's recorded tests on the widest key.
4. *The key closes the second import step and follows a patch made by string* (A7.5). Price: about three
   points pooled and seven for `orchestrator`, the delta critic's unreviewed figure. He ruled that such
   patches are decided at the milestones; this one is in early because the route is already known and
   adding it later would change the rule version and restart the fourteen-day window. μ1 may narrow or
   remove it.

**Still his.**

| Decision | Recommendation | If set otherwise |
|---|---|---|
| The accepted rate of wrong replays, per 100 landings. It sets when per-test replay switches itself off. It comes on top of the 1.0 he accepted for the schedule's own leaks. | 0.25, which trips at the fourth replay leak in a trailing 300 landings, at the schedule's own false-trip chance. The total accepted is then 1.25 per 100 landings. | 0.1 trips at the third; 0.5 at the sixth. One setting (`verify_cache.per_test_stop`), and pass mark 2 of A7.9 follows it. |

### A7.12 Pre-conditions (adds to the plan's § Pre-conditions for activating)

- Section 14 of the schedule plan, committed with this amendment.
- Landed, relied on: tasks 13024 (the observer's re-entrancy guard), 13049 (per-test audit attribution),
  12802 (one interception layer), 12728 (the unrecorded re-run), 12426 (the schedule's planner and store),
  11050 (the batching plan's tree run), 5655 (the audit).
- Pending, with real dependency edges: the schedule's tasks 12427 and 12428 (phase 2); 12439, 12440 and
  12446 (phase 3).
- **The November study's precondition.** The test-selection study
  (`plans/portfolio-review-2026-11-01/followups/test-selection.md` §0, ruled 2026-11-04) named the per-test
  level as the operating point at the merge gate, "in log mode first, and `on` only once the main-tip sweep
  has a real red path and the main-red hold exists". The sweep was ruled off on 2026-11-29 and the
  schedule's known-red path takes the hold's place. The precondition holds in that form by construction:
  `per_test_merge_mode: on` is refused unless the schedule is `on`, which is refused unless the known-red
  path and its search are on.
- No new third-party substrate. Verified present: `sys.addaudithook` events for opens, listings, process
  starts and connections on CPython 3.13.9 (none for a stat); coverage 7.13.5's dynamic contexts;
  `git ls-tree` for names, entry types and a gitlink's commit; `strace` 6.8 with `ptrace_scope` 1 on the
  dispatcher; `flake_debt_drain.py` and `curator_submit.py`; predicate tasks with re-check and the generic
  gate runner; the reload step (task 13004) and the single-unit redeploy (task 13015).
- Not on main, built here: the two tree readers; `verify_cache.per_test_merge_mode`; a caller for
  `Registry.prune`, which has none.
- **Where the tracer's tests run.** ptrace is verified on the dispatcher only, not inside a task agent's
  sandbox or on a remote verify host. So every test that needs the tracer is of cost class `host`
  (`docs/test-cost-classes.md`) and runs on the offline lane, never at a gate. A leaf that builds on the
  tracer therefore cannot rely on its own verify: κ5's and κ15's first step probes ptrace in the agent's
  sandbox and stops with a blocker if it is refused, and a predicate after each waits for a green pass of
  the lane's `cost-class-off-gate` entries at a head containing the leaf before the next leaf starts.
- Not verified, a pre-condition of κ5: that `multiprocessing`'s spawn and fork-server start methods reach
  `_posixsubprocess.fork_exec` through the binding κ5 wraps, on CPython 3.13 and 3.14. κ5 probes it first.

### A7.13 Cross-PRD relationship (adds rows to the plan's table)

| Other PRD / task | Direction | Seam mechanism | Owner | Status |
|---|---|---|---|---|
| `plans/rotating-merge-test-schedule-prd.md` | consumes | whether a file allows replay, per dispatch, and its record per file | the schedule (task 12427, or its follow-up leaf A2b) | pending |
| the same | produces | the allowance into `verify_cache/replay.py::plan_replay`; a match honoured only where allowed; the key without the exclusions | this plan (κ14) | phase 2 |
| the same | produces | which files had a replayed test at a verdict; "did this test replay at this verdict", with the marker | this plan (κ13, κ14); consumed by the schedule's leaf C4 | phase 2; C4 phase 3 |
| the same | consumes | the report of a replay episode from the search; whether the schedule is tripped; the armed tests | the schedule (leaf C4) | phase 3 |
| the same | produces | demotion, the eviction at arming, and the per-test level's own stop rule and tripped state | this plan (κ15); `report_replay_episode` is called by C4 | phase 3 |
| the same, task 12446 | none | no edge either way (section 14, "Why task 12446 needs no edge") | not applicable | ruled: the turn-on is not held |
| Task 7254 (gate on widening the task-verify floor) | re-pointed | depends on decision task τ instead of task 11957 | this amendment, at decompose | Leo ruled 2026-12-07 |
| Task 11957 | retired | none | cancelled with 7254 re-pointed in the same step | Leo ruled 2026-12-07 |
| Tasks 12332, 12335 (per-test outcome store; remote outcomes) | consumed by the next amendment | per-test outcomes of a remote verify | those tasks | pending |
| `docs/quality-findings-contract.md` | amends | the recorder as an instrument, two departures | this plan (κ10) | written in unless Leo objects |
| The next amendment (replay on remote hosts; the deep form) | produces for | the event's key matches by run reason; the weekly report | drafted from this amendment's commit; brought at μ1 | ruled 2026-12-08 |
| Tasks 12825, 12707 (keying cost, stored input lists) | absorbed | lists interned and stored once; a verify keys only the files it runs | this plan (κ7, κ8, κ11) | close at decompose |
| Tasks 12729, 12706, 12737, 12738, 12735 | superseded or absorbed | the platform list; the start-up observer and tracer; enforcement retired; the classifier leaves the plugin | this plan (κ1, κ4, κ5) | close at decompose |
| Tasks 12710, 13026 (held follow-ups that edit the plugin) | ordered | same file as κ1, κ4, κ5 and κ6 | at decompose both gain a dependency on κ6 and are re-read against the rewritten plugin | keep |
| Tasks 11848; 8396, 8397 | parallel | none | unchanged | keep |
| Ticket `tkt_0RXVH85F5FCJCH4FHGFMJG33VG` (open question 8) | answered | A7.8 | this amendment | close at decompose |

### A7.14 Contract additions (B+H)

```
# verify_cache/tree_objects.py
async def directory_entries(repo, tree, path) -> tuple[tuple[str, str], ...] | None   # (name, entry type)
async def gitlink_commit(repo, tree, path) -> str | None

# verify_cache/source_model.py (new; the one home of function and statement naming and hashing)
RULE_VERSION: int
def model(source: bytes) -> SourceModel                     # functions, defining statements, side statements
def referred(model, executed: Collection[str]) -> Referred  # names, follows, fall-backs (reason, site)

# verify_cache/keys.py
@dataclass(frozen=True)
class RecordedInputs:                                       # stored in a new table with a format number
    rule_version: int
    seconds: float                                          # the test's duration as the recorder measured it
    test_file: tuple[str, str]
    conftest_chain: tuple[tuple[str, str], ...]
    process_data: ProcessData                               # shared by every test of the process
    functions: tuple[tuple[str, str], ...]                  # (path, qualified name)
    definitions: tuple[tuple[str, str], ...]                # (path, top-level name)
    side_statement_files: tuple[str, ...]
    whole_files: tuple[str, ...]
    surface_files: tuple[str, ...]                          # the process-wide fall-back
    fallbacks: tuple[Fallback, ...]                         # reason, site, grain
    order_dependent: bool
def per_test_spec(run: PlannedRun) -> str                   # changes only a run of kind SCHEDULED
def test_unit_key(nodeid, recorded, tree_reader, run, toolchain) -> UnitKey | None

# verify_cache/replay.py: what a merge dispatch hands the cache
class NoSchedule: ...                                       # nothing is keyed
@dataclass(frozen=True)
class KeyOnly:                                              # keyed and stored; no replay, no would-replay
    reason: str                                             # plan unavailable
@dataclass(frozen=True)
class Allowance:
    allows_replay: Mapping[str, bool]                       # per file that runs
    armed: frozenset[str]                                   # tests whose pass is never stored; empty until C4
    may_replay: bool                                        # the schedule's fact, set by the dispatch: false while
    why_not: str | None                                     # the schedule is tripped. The cache adds its own
                                                            # per-test tripped state, false until κ15 wires it
async def plan_replay(..., allowance: NoSchedule | KeyOnly | Allowance | None)   # None: a task verify
def replayed_files(record: CacheRecord) -> frozenset[str]

# verify_evidence.py
class PerTestTally: ... by_reason: Mapping[str, ReasonTally]   # key matches, the would-replays among them,
                        keying_seconds: float; rule_version: int   # their seconds, how many ran red; nine reasons

# verify_cache/registry.py
async def replayed_at(verdict_sha: str, nodeid: str) -> bool | None    # None: the verdict's marker row is gone

# verify_cache/demotion.py (new; the only writer of the demotions store)
class CauseClass(StrEnum): STALE_RECORDING, INCOMPLETE_TRACE, BEFORE_OBSERVER, KEY_TOO_NARROW,
                           LISTING_RESIDUAL, PASSES_ALONE, UNEXPLAINED
async def report_replay_episode(store, registry, episode: ReplayEpisode) -> None   # called by the schedule's
                                                            # search: demotes each replayed test, counts once
async def demote(store, registry, nodeid, leak: LeakRecord) -> Demotion | None   # None: already demoted
async def evict_armed(registry, nodeid) -> int
async def record_cause(store, nodeid, cause: CauseClass, site: str, cause_task_id: str | None) -> None
async def record_probe(store, verdict_sha, nodeid, result: ProbeResult) -> None   # demotions and would-leaks

# verify_cache/replay_stop.py (new; pure). Config: verify_cache.per_test_stop
@dataclass(frozen=True)
class ReplayStopRule:
    wrong_replays_per_100_landings: float = 0.25; window_landings: int = 300; false_trip: float = 0.012
def trip_count(rule) -> int       # 4 at the defaults
def decide(episodes, would_leaks, open_episodes, tripped, rule, max_red_hours, now) -> TripReason | Literal['rearm'] | None
async def returnable(store, nodeid, new_recording, tree_reader, cause_task_done: bool) -> bool
```

**Bounds** (estimates, each with its rule).

- *The per-test lists on a verify event*: at most 50 entries each with an overflow count, about 15 KB per
  module unit; the counts that consumers need are in `by_reason`, which is fixed-size. Unbounded, a verify
  replaying 15,000 tests would write about 2 MB.
- *Consumed rows.* A row for a test unit stops copying the entry's input list (4.3 KB on average for the 385
  test entries in the registry on 2026-12-07) and is about 0.4 KB. Rows and markers are kept for the newest
  32 moves of main, and longer while a known-red entry whose range reaches further back is open (C4 hands
  the prune the oldest commit still needed). Size, assuming test-seconds spread evenly over the 131,578
  tests of the nine sampled modules and half of the tests in files that allow replay replaying: about 1,600
  rows and 0.7 MB a verdict at one request, about 20 MB in all; about 15,000 rows and 6 MB a verdict in
  batches of eight, under 200 MB in all.
- *Stored passes*: a test entry holds its key and the id of the recording's list, at most two per test and
  role, about 0.3 KB each: about 80 MB for every test at the merge role. The task role keys only the files
  a task verify runs, so its share is small.
- *Recordings*: function and statement references are interned; about 1.5 KB a test, about 200 MB in all.
  Process data is stored once per process.
- `Registry.prune` has no caller on main today. The daily record run calls it.

Invariants added to the plan's list:

- **I11.** A recording is never a pass, and the recorder writes no entry.
- **I12.** No test replays outside a file that allows replay, at a dispatch that may replay. `NoSchedule`,
  `KeyOnly`, a dispatch that may not replay, an unreadable demotions store and a recording past its age
  limit all mean no replay.
- **I13.** Under `per_test_merge_mode: off` no recorded test is keyed at a merge verify. A verify keys only
  the recorded tests of the files it runs.
- **I14.** A test's pass is admitted on that test's own outcome in a completed session; never for a test
  that replayed, was rescued by a flake re-run, or is armed.
- **I15.** The observer performs no audit-visible file open between a test's setup and its teardown.
- **I16.** A test is recorded only if every process start the observer saw went through a wrapped route and
  has a final trace.
- **I17.** The naming and hashing used to record a function or a definition and to key it are one module,
  a recording keys a test only under the rule version that made it, and a test pins that version to the
  module's output.
- **I18.** The dispatcher writes a marker row for every merge verdict while the per-test setting is not
  `off`, before the verdict returns (as I6 does for consumed rows). A verdict whose marker is gone is
  "missing", never "nothing replayed".
- **I19.** `verify_cache/demotion.py` is the only writer of demotions; no task writes the store. A demoted
  test is never replayed, is not demoted again until it has returned, and at its third demotion is given
  the owned opt-out by a filed task.
- **I20.** The record command exits non-zero only when the recorder broke; `incomplete` and `skipped` are
  named outcomes.
- **I21.** A reader that meets a recording table of a format it does not know skips it and keys nothing
  from it.
- **I22.** An order-dependent mark is lifted only by a two-order run that shows equal lists.
- **I23.** A replay leak is counted per episode, once, whatever the number of its tests or detectors, in the
  per-test level's own stop rule and never in the schedule's.
- **I24.** The tracer never changes what a test's own call returns or what it passed.
- **I25.** A recorder run that reaches a test file replaces every recording of that file.
- **I26.** The per-test stop rule is pure; its rows and its tripped state are restored from the demotions
  store after a restart, and a trip switches off per-test replay only.
### A7.15 Boundary-test sketch (adds rows; the integration gate's signal)

Rows that need the tracer (34 to 38, 65 and the probe's row 58) are tests of cost class `host` and run on the
offline lane.

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 26 | a listing is keyed by names | t lists `pkg/`; one change adds a file under `pkg/sub/`, another adds one in `pkg/` | first change: t's key is unchanged; second: it moves |
| 27 | the top directory can be listed | a library scan lists the repository root while a test file loads | that file's tests are recorded; adding a top-level file moves their keys |
| 28 | a submodule is keyed by its pinned commit | t lists a submodule directory; t2 probes the submodule's own path | moving the gitlink moves both keys; nothing else does |
| 29 | tool caches and empty probes are not inputs | t globs a directory that holds `__pycache__`; t2 searches a `PATH` directory for a program that is not there | both are recorded |
| 30 | a file of the user is a test defect | t reads a file under the home directory; t2 reads `/etc/nsswitch.conf` | t is refused and its site is one row of "depends on what it should not"; t2 is recorded |
| 31 | load-time work stays in its process | file A lists the user's home directory when imported; file B does nothing | A's tests are refused with the site listed; B's are recorded |
| 32 | one failure does not block a file | one test of a file fails under recording and passes re-run alone unobserved | every passing test of the file is recorded; the failing one is a row of "fails only under the observer or the tracer"; the command exits 0 |
| 33 | a read before the plugin is armed is keyed | a conftest reads a tracked data file at import | changing that file moves the keys of the tests under the conftest |
| 34 | a child is traced | t starts a shell that runs a tracked script, which reads tracked file f | t is recorded; changing the script or f moves t's key |
| 35 | every start route is covered or refuses | tests that start a child through `subprocess`, `os.posix_spawn`, `os.system` and `multiprocessing` (spawn); tests that call `os.fork` and `os.execv` | the first four are traced and recorded; the last two are refused and listed under "the tool cannot see" with the route |
| 36 | a record that is not final refuses | t starts a child that outlives its teardown by more than the one-second wait; a fixture serving two tests starts a server that it stops at the end of the session | t is refused with the reason; the server is charged to the fixture's tests, which are recorded |
| 37 | the test's view of its child is unchanged | t asserts on `Popen.args`, the exit status, a signal and a timeout of its child | t passes under the tracer |
| 38 | a program that cannot be traced | t starts a program that uses ptrace | t fails under the tracer, passes re-run alone, and is a row of the third table |
| 39 | data is charged to the process | t1 reads f and caches the result; t2 of a second file in the same `xdist_group` uses the cache | f is in both keys |
| 40 | two orders, one answer, and the mark stays | t2's lists differ when the file's tests run in reverse | t2 is marked, keyed on the union of its process's lists and listed; a later one-order run keeps the mark; a later two-order run with equal lists lifts it |
| 41 | the narrow key | t executes `a.f`, which refers to constant `a.K`, to `b.g` without calling it, and to `c.h` through `from c import h` | editing the body of `a.h2`: unchanged; editing `K`, a side statement of `a`, `b.g`'s signature, or the import to `from d import h`: the key moves |
| 42 | a fall-back is sound and visible | `a.f` does a computed `getattr`; `c.m` is `lru_cache`d and referred to but not run | t's key moves when the import surface of any file its process loaded changes, and does not move for an edit to the body of an unexecuted function there; an edit to `c.m`'s body moves t2's; both recordings carry the reason and the site |
| 43 | an older reader skips a newer format | recordings written in the new table; a reader built before it | the reader keys nothing and raises nothing |
| 44 | a rule version separates recordings | a recording of version n; the keyer at version n+1 | the test is not keyed until recorded again; the event carries n+1 |
| 45 | a pass is admitted per test | a module's run has one failing test, one test rescued by a flake re-run and one test in the armed set | every other passing recorded test stores a pass; those three store none |
| 46 | a new list evicts old passes | t is recorded again and its list gains a file | the passes stored under the old list are gone; t runs at the next verify |
| 47 | off means no keying | recordings present; `per_test_merge_mode: off` | no per-test unit on a merge verify's event; no recorded test is keyed |
| 48 | refused combinations | `per_test_merge_mode: on` with the schedule in `log`; `log` with `merge_mode: off` | the config does not load; the message names the fix |
| 49 | replay only where the file allows it | schedule `on`, per-test `on`; F runs for `VALUE`, is not bound-due and not on its rotation turn; G is `VALUE` on its rotation turn; every key matches | F's tests replay and F is not credited; G's tests run, store passes, and G is credited |
| 50 | no plan, no schedule, a tripped schedule | (a) the plan is unavailable; (b) the schedule is off; (c) the stop rule has tripped the schedule, per-test `on` | (a): tests are keyed and passes stored, nothing replays, no would-replay is counted; (b): nothing is keyed; (c): the dispatch may not replay, and would-replays are counted |
| 51 | the key ignores the selection only | a pass for t earned in a scheduled verify that left out files X; a later one leaves out Y; a narrow gate's verify | t replays in the second; the narrow verify computes another key |
| 52 | replay needs a fresh recording | per-test `on`; the recorder's last full cycle took one day; t's recording is three days old; a run then reaches t's file, records its other tests and refuses t | t is not keyed and runs; after the run t has no recording, and the other tests of its file have today's. With a cycle of three days the limit is six, and t would still be keyed |
| 53 | the event counts by reason | a `log` verify with key matches in a `VALUE` file that would allow replay and in a file on its rotation turn, one of which ran red | `by_reason` holds both reasons with matches, seconds and the red one; only the first file's matches are would-replays; the capped lists overflow without losing a count |
| 54 | a verdict where nothing could replay is not "missing" | the cause landing was verified on a remote host, or under the per-test setting `off` | `replayed_at` answers "did not replay", from the marker or from the setting on the event; the search classifies "ran and passed" |
| 55 | a wrong replay is one replay leak | thirty tests replay at a landing that broke them; their file then runs on its bound turn | one episode, counted once in the per-test stop rule; all thirty demoted, their passes evicted and recordings dropped; the schedule's count and the plan's decision 7 streak are unchanged |
| 56 | a demotion is not repeated | the audit, at a later head, charges a test the search has already demoted | no second demotion; the count stays 1 |
| 57 | a missing record is unsettled | the registry is deleted between the landing and the search | `replayed_at` answers "missing"; the search classifies unsettled; the demotions store is intact |
| 58 | the probe names the cause | (a) t replayed through a change to f, which t began to read after its recording; (b) the same, but t read f at the recording's commit through a child; (c) t passes when re-run alone at the first red commit; (d) t fails alone and no changed input is found | (a) `stale_recording`; (b) `incomplete_trace`; (c) `passes_alone`; (d) `unexplained`; one cause task per site; a second test with the same cause joins it |
| 59 | the list rule | t demoted with `key_too_narrow`; the cause task is done; t recorded at a commit with the fix | t returns when its new key differs between the tree its replayed pass was earned at and the verdict it replayed at, and not before |
| 60 | the test rule | t demoted with `passes_alone`; the cause task is done | t returns when its own function or a fixture it uses has changed; an edit elsewhere in its file does not return it |
| 61 | no test is left stuck | t is demoted a third time; u's cause task has been done for seven days and u has not returned | for each, one task is filed that marks the test with the owned opt-out, and one level-1 escalation names it; neither is recorded while marked |
| 62 | arming evicts | t has a stored pass; the audit arms t | t's stored passes are gone |
| 63 | the recorder's outcomes | a malformed shard; only failing tests; the wall limit reached; a run inside a day | exit non-zero; exit 0 with rows; `incomplete` listing the files not reached; `skipped` |
| 64 | rows become tasks without a flood | a run's tables hold 40 sites, three of which already have tasks | ten new tasks, the largest by test time, each with the finding key of its site; the three are not filed again; 27 "not yet filed" |
| 65 | a child's read of a user file is one site | 200 tests whose `git` children read the user's git configuration | one row and one task, naming the program and the path |
| 66 | an owned opt-out | a test marked `repo_state` naming a closed task | the test is not recorded; the report flags the mark |
| 67 | the second step is keyed | t runs `a.f`, which uses `b.K`; `b` has `from c import BASE` and `K = BASE * 2`; t runs no function of `b` or `c` | changing `BASE` in `c` moves t's key; the recording carries the reason and the site |
| 68 | a patch by string is followed | t calls `mock.patch('pkg.mod.attr')`; t2 builds that string at run time | t's key holds `attr`'s defining statement in `pkg/mod.py`; t2 is keyed process wide |
| 69 | the tracer is tested where it can run | κ5 lands; the gate deselects its `host` tests | the next leaf starts only after a green pass of the lane's `cost-class-off-gate` entries at a head containing κ5 |
| 70 | the census counts a both-on failure against both | a test fails only with both variables on; a module has no audit baseline at that head; a test fails in one census and passes in the next | neither predicate passes for the first; the module answers "not yet"; the third is not filed |
| 71 | the per-test level trips alone | the fourth replay leak inside a window of 300 landings; the schedule has two leaks of its own | per-test replay returns to `log` with one level-1 escalation; the schedule keeps leaving files out and its own count is two |
| 72 | a replay leak left unfixed | a replay episode still failing after `max_red_hours` | the per-test level trips; the schedule does not |
| 73 | the per-test level re-arms itself | the level tripped; a full window follows with fewer settled per-test would-leaks than the trip count and no expired replay episode open; then a restart | replay resumes with a re-arm row; the state is the same after the restart; no person acted |
| 74 | a wrong replay in a train's verify | a train's verify replays t under the per-file rule at a landing that broke it | the search classifies a replay leak; t is demoted and the episode counted, as for the lane's own verify |
| 75 | one site must not widen a module unseen | a computed lookup lands in a helper that 60% of a module's recorded tests execute | the next weekly report raises one level-1 escalation naming the site |

### A7.16 Decomposition (adds leaves; labels are local to this file)

Every phase is decomposed now, each leaf behind its real prerequisites and switched off (ruled 2026-12-08).
Delivery follows the form Leo ruled for the schedule on 2026-12-06 (its section 13): a setting switch is its
own leaf through the merge lane, followed by a deterministic reload step that confirms the key took effect;
code the orchestrator imports gets one deliberate redeploy of the Dark Factory unit per bundle, with a
confirmation; clocks count from the day a thing is live; a wait on evidence is a predicate task.
`OPERATIONS.md` is edited by one doc leaf per phase, after that phase's last code leaf: no code leaf edits
it, and no doc leaf describes what has not landed.

Labels: κ a code leaf; θ a doc leaf; σ a setting switch; ρ its reload step; ν a redeploy with its
confirmation; π a predicate; μ a milestone that comes to Leo; τ a decision task; ω a leaf of the two
test-environment phases. An intermediate leaf names what it unlocks.

**Phase 1: the recorder rebuilt, and priced.** Nothing replays. Two leaves change what a deployed verify
does, both in `log`: κ8 stops merge verifies keying recorded tests while the setting is `off` and limits a
task verify to the files it runs; κ1 changes how a recorded listing is keyed, which applies to the 385 old
`sampler` recordings while those live (30 days). New recordings go to a new table that no deployed keyer
reads before κ11 (row 43).

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| κ0 | Make the spawn-seam guard's lookups static. Each seam carries a read and a write that name its attribute on the module (`import orchestrator.verify as v` then `v._run_cmd`), so the module is still looked up at each call; a `from ... import` would freeze the value and defeat the guard. `SpawnSeam`'s shape changes, and the guard's own tests build seams for a throwaway module | `orchestrator/tests/_spawn_seam_guard.py`, `test_spawn_seam_guard.py` | intermediate → ρ1 (the report's fall-back table lists no site in that file) | none |
| κ1 | The classification table of A7.3 in its own root module; the two tree readers; the platform list with a ratification row per entry | `df_verify_cache_plugin.py`, a new root module, `verify_cache/tree_objects.py`, `keys.py`, `recording.py`, `docs/legibility/exception-ratifications.yaml`, tests | intermediate → κ2; rows 26 to 30 | none |
| κ2 | The report: three tables by defect site, the outcomes, the wall limit, oldest recording first, the lane directories outside the tree, the owned opt-out | `verify_cache/record_run.py`, a new report module, `audit_run.py`, `cli.py`, tests | intermediate → κ3, κ10; rows 63, 66 | κ1 |
| κ3 | One process per test file and per `xdist_group`, four side by side; every passing test recorded; a file's recordings replaced together; the re-run that splits the third table | `verify_cache/record_run.py`, `recording.py`, `registry.py`, tests | intermediate → κ4; rows 31, 32 | κ2 |
| κ4 | The start-up observer: the tracked `sitecustomize`, the audit listener into the one interception layer | a new tracked directory, `df_pytest_interception.py`, `df_verify_cache_plugin.py`, `record_run.py`, tests | intermediate → κ5; row 33 | κ3 |
| κ5 | Child tracing: the wrapped routes, the refusing routes, the final-record rule; `classify_subprocess` and `_runs_python` removed. Its first step probes ptrace in the agent's own sandbox and stops with a blocker if it is refused | a new root module, `df_verify_cache_plugin.py`, tests of class `host` | intermediate → π5; rows 34 to 38, 65 | κ4 |
| π5 | The tracer's tests have run: a green pass of the lane's `cost-class-off-gate` entries at a head containing κ5 | deterministic predicate, re-checking daily | intermediate → κ6; row 69 | κ5 |
| κ6 | Attribution: data charged to the process; the two-orders check and its mark | `df_verify_cache_plugin.py`, `recording.py`, `record_run.py`, tests | intermediate → κ7; rows 39, 40 | π5 |
| κ7 | The key's lists at ingest: `source_model.py` with its rule version and the test that pins it, executed functions, referred definitions, every fall-back with reason and site, each test's duration, the new table with its format number, the pure key function | a new module, `verify_cache/recording.py`, `registry.py`, `keys.py`, tests | intermediate → κ9, ν1, κ11; rows 41 to 44, 67, 68 | κ6 |
| κ8 | The per-test setting: `per_test_merge_mode`, the two load-time refusals, keying only the files a verify runs, the `status` line | `config.py`, `verify_cache/replay.py`, `per_test.py`, `status.py`, tests | intermediate → ν1; rows 47, 48 | none |
| κ9 | The weekly report script, with `--turn-on-check`, the one-site alarm of A7.5, and its lane command | a script under `scripts/`, tests | intermediate → σ1; row 75 | κ7 |
| κ10 | Defect filing: the background service of A7.2, and the amendment to `docs/quality-findings-contract.md` | a new module, `harness.py`, the contract, tests | intermediate → ν1; row 64 | κ2 |
| θ1 | `OPERATIONS.md` § "Per-test recordings" and § 11a rewritten for phase 1 | docs | intermediate → σ1 | κ7, κ8, κ9, κ10 |
| ν1 | Redeploy the Dark Factory orchestrator onto a main containing κ7 (and so κ1 to κ6), κ8 and κ10, and confirm it | deterministic tasks, in the form of tasks 13006 and 12431 | leaf: `orchestrator verify-cache status` on the running unit prints `per_test_merge_mode: off` | κ7, κ8, κ10 |
| σ1 | Switch the recorder back on at one run a day, with the report command | root yaml | intermediate → ρ1 | κ0, θ1, ν1 |
| ρ1 | Reload and confirm `git.offline_lane_commands`; store the audit-lag baseline of A7.9's mark 6 | deterministic, in the form of task 12433 | leaf: the first record run on main prints a recorded count above zero for every module that may be recorded, and the three tables; between one and ten tasks carrying `x_finding_key` and `source: verify-cache-record` exist from it; a second run inside a day prints `skipped`; the first weekly report exists | σ1 |
| π0 | The running orchestrator writes each file's run reason and replay allowance: a real `merge_verify` row carries the per-file code | deterministic predicate with a daily re-check | intermediate → μ1, σ2 | 12433; 12427 or its follow-up A2b |
| μ1 | **Milestone, to Leo: the first priced report**, fourteen days after ρ1 and π0. He reads fall-backs by site, the key's measured rate, the share of merge verifies by host, and, where phase 2's window has started, would-replay and would-leak counts and the deep form's reach. He rules on which narrowing or soundness patches to build, if any, and on the next amendment, which is brought with the report | task store only | leaf: an escalation to Leo carrying the report and the draft | ρ1, π0 |

At decompose, in the task store: task 11957 is cancelled with task 7254 re-pointed at τ in the same step;
the superseded tasks and the open-question-8 ticket are closed; tasks 12710 and 13026 gain a dependency on
κ6; the schedule's pending tasks' text is amended as section 14 says.

**Phases W and H: the working directory, and the home directory with git's configuration.** Their switches
change every test run: task verifies, merge verifies, the lane's heavy tests and agents' own runs. One
census serves both, and the working directory goes first.

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| ω1 | The working-directory fixture and the session-wide home and git masking of A7.4, each dormant behind its own variable, with `_df_git_env_hermetic` changed to keep the masked values. A census command: once a day, every module's full suite with both variables on, compared with the audit's run of the same head; a test that fails only then is re-run with each variable alone, and one that fails only with both on counts against both; a module with no audit baseline at that head answers "not yet"; a test is filed only when it fails in two censuses running. The census also runs the lane's `cost-class-off-gate` entries, and one full verify on each remote verify host, with the variables on. Rows are filed by κ10's service, one task per site, under the classes A7.4 names | a new root module registered where `df_pytest_isolation.py` is armed, `df_pytest_isolation.py`, a script, tests | intermediate → ω2; row 70 | κ10 |
| ω2 | Switch the census on (one lane command), and reload | root yaml; deterministic reload | leaf: the first census run lists, per module and per variable, the tests that fail only with it on, by site | ω1, ν1, σ1 |
| ω3 | Predicate, working directory: the newest census, at most two days old, lists no failing test for it, on the dispatcher, the lane's heavy entries and each remote host | deterministic predicate, re-checking daily | leaf: passes, or after thirty "not yet" answers escalates with the remaining sites | ω2 |
| ω4 | The switch, working directory: the fixture is on for every run, with a guard test that fails when a test's working directory is not under its temp directory | the root module, `tests/repo_guards/`, tests | leaf: the guard test is green at every verify from this landing on | ω3 |
| ω5 | Predicate, home and git: as ω3, read from a census taken after ω4 landed | deterministic predicate, re-checking daily | leaf: as ω3 | ω4 |
| ω6 | The switch, home and git, with a guard test that fails when the session's home is not the empty one or git reports configuration from outside it | the root module, `tests/repo_guards/`, tests | leaf: the guard test is green at every verify from this landing on | ω5 |
| θW | A page under `docs/` for test authors: what a test's working directory, home and git configuration are | docs | leaf: a docs-only commit | ω6 |
| ω7 | Take the census command out of the yaml, and reload. Until then the census skips itself, visibly, once both switches are in | root yaml; deterministic reload | leaf: the lane's next pass runs no census | ω6, σ3 |

**Phase 2: observing at real verifies, in `log`.**

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| κ11 | Verify-time keying with the narrow key: source models cached by object id, one batch of tree reads per verify, the new table read, a recording past its age limit (A7.6) skipped | `verify_cache/per_test.py`, `keys.py`, `registry.py`, tests | intermediate → κ12; row 52 | κ7, κ8 |
| κ12 | Per-test admission, with the armed set as a parameter that is empty for now; eviction when a new recording's list differs | `verify_cache/per_test.py`, `recorder.py`, `recording.py`, tests | intermediate → κ13; rows 45, 46 | κ11 |
| κ13 | Bounds and counts: the capped lists, `by_reason`, keying seconds and the rule version on the event; consumed rows without input lists; the marker row for every merge verdict and `replayed_at`; two entries per test; the prune caller | `verify_evidence.py`, `verify_cache/registry.py`, `recorder.py`, `record_run.py`, tests | intermediate → κ14; rows 53, 54 | κ12 |
| κ14 | The cache's side of the seam: the three things a dispatch can hand `plan_replay`, a match honoured only where the file allows it and the dispatch may replay, `per_test_spec`, the subset guard, `replayed_files`, the census of `CacheAccess` callers | `verify_cache/replay.py`, `keys.py`, `per_test.py`, `verify.py`, `verify_runner.py`, tests | intermediate → ν2; rows 49 to 51 | κ13, 12427, 12428 |
| θ2 | `OPERATIONS.md`: the per-test setting, the mode table, reading the event's counts | docs | intermediate → σ2 | κ14, θ1 |
| ν2 | Redeploy onto a main containing κ11 to κ14, and confirm it | deterministic tasks | intermediate → σ2 | κ14 |
| σ2 | Switch `per_test_merge_mode: log` | root yaml | intermediate → ρ2 | ν2, θ2, ρ1, π0, ω2 |
| ρ2 | Reload and confirm | deterministic | leaf: a `merge_verify` event of a local verify carries key matches by run reason, would-replay counts, keying seconds and the rule version | σ2 |

**Phase 3: switching on.** Built behind phase 2 and the schedule's own turn-on code, switched off.

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| κ15 | When a replay was wrong: the demotions store and its one writer, `report_replay_episode`, the per-test stop rule with its setting and its tripped state, the audit hook scoped by level, the leak probe as a step of the record command with its two trees, cause filing, the return rules, the opt-out task. Its first step probes ptrace as κ5's does | `verify_cache/demotion.py` and `replay_stop.py` (new), `config.py`, `audit.py`, `audit_hook.py`, `registry.py`, `record_run.py`, `cli.py`, tests | intermediate → C4, π15; rows 55 to 62, 71 to 73 | κ13, κ5, κ10 |
| π15 | The probe's tests have run: a green pass of the lane's `cost-class-off-gate` entries at a head containing κ15 | deterministic predicate, re-checking daily | intermediate → η2 | κ15 |
| C4 | The schedule's side (section 14, its work table): the credit rule with replays, clearing by credit, the armed set, the per-test lookup, and the report of a replay episode to the cache | the schedule plan's modules | intermediate → η2; row 74 | κ14, κ15, 12439, 12440, 12446 |
| η2 | Integration gate: rows 26 to 75 here and the schedule plan's rows 49 to 60, end to end on the fixture workspace with the schedule `on`; the tracing rows on the offline lane | `orchestrator/tests/` | leaf: every row green on main | C4, π15 |
| θ3 | `OPERATIONS.md`: demotion, the probe, the trips, what to do on each escalation | docs | intermediate → σ3 | η2, θ2 |
| ν3 | Redeploy onto a main containing κ15 and C4, and confirm it | deterministic tasks | intermediate → π1 | η2 |
| π1 | Fourteen days with the `log` setting and the leak probe both live, under the current rule version | deterministic predicate, delayed milestone, in the form of task 13010 | intermediate → λ | ρ2, ν3 |
| λ | The turn-on check against the pass marks of A7.9. A predicate with a dated milestone, which is what lets it re-check daily | deterministic predicate, in the form of task 12450 | leaf: passes, or escalates to Leo with the report | π1, 13011 (the schedule is on) |
| σ3 | Switch `per_test_merge_mode: on` | root yaml | intermediate → ρ3 | λ, θ3, σ2 |
| ρ3 | Reload and confirm | deterministic | leaf: a local `merge_verify` event lists `cache_hit` test units only in files whose run reason is `VALUE`; `orchestrator merge-test-schedule plan --tip` shows such a file's uncovered moves still counting | σ3 |
| μ2 | **Milestone, to Leo: the leak review**, thirty days after ρ3: leaks and demoted tests by cause; which soundness patches to build | task store only | leaf: an escalation to Leo carrying the report | ρ3 |
| τ | **Decision task, to Leo: the task role's turn-on**, with the three requirements of A7.10's § Goal row. Its text says: resolving it re-points task 7254 at the reload step of the task role's switch, or cancels 7254 with a disposition | task store only | leaf: an escalation to Leo | μ2 |

**Declining the switch-on** after a failed check means cancelling the whole chain in order: σ3, ρ3, μ2 and
τ, and with τ giving task 7254 its disposition. A cancelled task counts as a satisfied dependency: cancelling
σ3 alone would release ρ3, whose check fails; cancelling μ2 alone would fire τ, and τ's resolution would
then release 7254 before its premise holds.

**Same-file order.** Inside this plan, by real edges: the root plugin κ1 → κ4 → κ5 → κ6 (then tasks 12710
and 13026); `record_run.py` κ2 → κ3 → κ4 → κ6 → κ13 → κ15; `recording.py` κ1 → κ3 → κ6 → κ7 → κ12;
`registry.py` κ3 → κ7 → κ11 → κ13 → κ15; `keys.py` κ1 → κ7 → κ11 → κ14; `per_test.py` κ8 → κ11 → κ12 → κ14;
`recorder.py` κ12 → κ13; `cli.py` κ2 → κ15; `config.py` κ8 → κ15; the root yaml σ1 → ω2 → σ2 → σ3 → ω7; the test-environment
root module ω1 → ω4 → ω6; `OPERATIONS.md` θ1 → θ2 → θ3. Across plans the rule is one: a leaf of this plan
and a task of another plan that touch the same file are ordered by the scheduler's file locks, not by an
edge, because an edge either way would hold one plan behind the other's chain. The known pairs:
`config.py` (κ8 with tasks 12435 and 12446); `verify_runner.py` (κ14 with 12335, 12439 and 12446);
`verify.py` (κ14 with 12439); `harness.py` (κ10 with 12427, 12435 and 12446); `cli.py` (κ2 and κ15 with
12428 and 12435); `OPERATIONS.md` and this plan's file (the θ leaves with 12446).

### A7.17 Out of scope (adds)

- Restructuring whole-repository checks so that each case depends on one file, and with it a way for a
  shared helper to declare what each test reads, checked against a traced run.
- Running verifies with a fixed `PATH`.
- Replay on remote hosts, the observation of remote verifies in `log`, and the deep form: the next
  amendment. Task-role replay: decision task τ.
- Keying a child that only reads git's index by the tree's path list.

### A7.18 Open questions (tactical; adds)

9. **Where the tracked `sitecustomize` lives** and how the recorder's `PYTHONPATH` is composed beside
   `df_pytest_child_env.py::workspace_child_env`. Decide in κ4.
10. **Retention of kept observations.** Suggested: fourteen runs. Decide in κ2.
11. **Severity cut-offs for filed rows**, and which tables' rows declare `metadata.defects`. Decide in κ10.
12. **How many leak probes a recorder run takes.** Each needs two provisioned trees, about four minutes.
    Suggested: five, oldest first. Decide in κ15. (The earlier question here, which tracer, is closed:
    `strace`, A7.4.)
13. **A worker of its own for the recorder,** outside the lane's single worker. It would take nothing from
    the audit. Its price: a second persistent worktree with its own prune exemptions and lock in
    `git_ops.py`, and the recorder's CPU beside the audit's and the verifies' at the same time. Revisit at μ1
    on the report's lines for the recorder's wall time and the audit's lag.
14. **The sample of the two-orders check.** Suggested: one fourteenth of the test files a run. Decide in κ6.

### A7.19 Gates walked (author mode, 2026-12-07)

- **G1 (consumer named).** Recordings → the verify-time keyer (κ11) and the weekly report (κ9). The report's
  tables → the filing service (κ10) → tasks. The weekly report → μ1, λ and μ2. The allowance → `plan_replay`
  (κ14). The event's counts → the weekly report and the next amendment. `replayed_files`, `replayed_at` and
  the demotions store → the schedule's leaf C4 and κ15. Every producer has a filed consumer.
- **G2 (user-observable leaf).** Each phase ends in leaves observed on production: ν1, ρ1, μ1; ω2 to ω7;
  ρ2; η2, λ, ρ3, μ2, τ. Code leaves are intermediates with fixture rows. Not met in one respect: κ1 to κ7
  have no production signal of their own until ρ1, because the recorder is off.
- **G3 (substrate).** A7.12 lists what was verified and what is built. Not verified: ptrace outside the
  dispatcher, which is why κ5 and κ15 probe first and π5 and π15 wait for the lane; `multiprocessing`'s
  route on CPython 3.14; and how the census dispatches a full verify to a remote host (ω1 decides it).
- **G4 (seam ownership).** A7.13 and section 14's table name one owner per seam. Cross-plan same-file pairs
  are listed in A7.16 with the one rule that orders them.
- **G5.** B+H: contract in A7.14, rows in A7.15, the integration gate η2 before anything can replay.
- **G6 (premise validity).** Mark 2's 1.5 is the schedule plan's own; mark 4 compares two measured
  quantities and its bias is stated; mark 6's one and a half rests on the budget of A7.4. "A recorded count
  above zero for every module" rests on the 65% to 100% sample; for `scripts` the pilot gives 45% of the
  tests that start a child without phase H. Every replay-rate figure carries its rule and none is a leaf
  signal. Not met: the key's rate in one process per file is unmeasured, one of its rows is an unreviewed
  figure, and several fall-backs are unpriced; A7.5 says which, and the weekly report measures them.
- **G7 (advisory walk, by invariant).** Contracts machine-checked (INV-1): the setting and refusals are
  schema; the three allowance values are types; a final record is a lock, not an inference; the rule version
  is pinned by a test. A fall-back needs an alarm (INV-4): the cap on filed tasks with a counted remainder;
  the opt-out task at a third demotion or a stuck test; the escalation after two `incomplete` runs; the
  per-test stop rule as outer bound. One fact, one home (INV-9, INV-5): one source model; one filing rule;
  each leak count in its own plan's store; the mode table is repeated in section 14 by instruction, with this copy
  normative. No silent fail-soft (INV-11): `incomplete`, `skipped`, "not yet filed", "missing", "no producer
  has written here", an unreadable demotions store. Exceptions owned (INV-12): the platform list and the
  opt-out marker. Readers prove their producer (INV-13): π0 before μ1; the turn-on check answers "not yet"
  for a mark with no producer. Scheduling state survives a restart (INV-15): demotions from their store;
  markers from the registry; the per-test level's stop-rule rows and tripped state from the demotions store;
  the schedule's tripped state from its own store. No waivers.
- **META.** Decomposed and queued without further oversight, every phase is complete and coherent and
  departs from no ruling, and nothing can replay before the pass marks. One setting is still Leo's, the accepted rate of wrong
  replays, and four written-in items await his answer. Not designed, and named as such: replay on remote hosts and
  its observation in `log`, the deep form's implementation, the task role's turn-on. Not known: the key's
  real rate, and the date of the first saving.
