<!-- DRAFT 6, not committed. This is the draft of a new file, plans/verify-result-cache-prd-a7-per-test.md. Rewritten on 2026-12-08 around two design changes Leo asked for (recording in the test's ordinary run; a key that covers the full recursive closure of names) and four measurements of that day. Its counterpart is draft 7 of section 14 of plans/rotating-merge-test-schedule-prd.md.

TEXT FOR THE MAIN PLAN (plans/verify-result-cache-prd.md), two insertions:

(1) Header line, after the 2026-12-07 line for task 13049:
> **Amended 2026-12-08** (A7, Leo): the per-test level is redesigned, in `plans/verify-result-cache-prd-a7-per-test.md`. A refusal is a defect with an owner; a test is observed in its ordinary run at the merge gate, with no separate recording pass; the key is narrowed to the closure of the names a test's executed code refers to; the per-test level works beside the rotating merge-test schedule instead of being switched off by it. The Goal's two per-test lines, § "Per-test tier (DF)", § Admission, A3's "the task role may go `on` first" and its recording lane command, decisions 2, 3, 5, 7, 8, 12 and 15, invariant I4, R-cache-1's wording, boundary row 17 and open questions 2, 4, 7 and 8 are superseded where that file's section A7.10 says so.

(2) Section, after "Amendment — 2026-11-14 (A6)":
## Amendment — 2026-12-08: the per-test level, redesigned (A7)
The amendment is `plans/verify-result-cache-prd-a7-per-test.md`. It continues this plan's numbering: decisions 20 to 33, invariants I11 to I28, boundary rows 26 to 81, open questions 9 to 15.
-->

# Verify-result cache, amendment A7: the per-test level, redesigned

**Status:** amendment to `plans/verify-result-cache-prd.md` ("the plan"), instructed by Leo on 2026-12-07 and
2026-12-08 after the per-test investigation of 2026-12-06. Every phase is decomposed now, each leaf behind
its real prerequisites and switched off (A7.16).
**Evidence:** `plans/verify-result-cache-prd.evidence/REPORT.md` ties every figure here to its counting rule.
The scripts and reports are in that folder, cited by path. They are a record, not a runnable definition:
their path lines were changed for the commit and they need the investigation's scratch data.
**Code anchors** were located by symbol at main `ab8ba650f0` (2026-12-08); re-locate them at implementation
time. Measurements are dated provenance, not live counts.

### A7.0 Terms

- A *unit* is the smallest thing the cache keys (the plan, § Units). A *test unit* is one test; a *module
  unit* is one module's whole test, lint or type run; the *tree unit* is the whole verify. The *per-test
  level* is the cache acting on test units.
- The *dispatcher* is the host that runs the orchestrator and holds the registry. A *remote host* runs a
  verify the dispatcher sends it. The *toolchain identity* is the set of non-tree inputs in every key: the
  role, the interpreter, the lock file, tool versions, the verify environment and the orchestrator's own
  code (`verify_cache/toolchain.py::ToolchainFingerprint`).
- The *observer* is the root plugin `df_verify_cache_plugin.py` when a verify's test session runs with
  observation on. Every test of such a session has its *function set* taken: the functions it executed. A
  test is *observed in full* when its file accesses, its child processes and its connections are taken too.
- A *recording* is what the cache stores for one test from a run in which it was observed in full: what it
  executed and what it read. A test *needs a recording* when it has none, or when its key has moved since
  its recording was made (A7.4). A *load record* is the same for one module: what loading it did.
- A test's *key* is a hash computed at a verify from its recording and the tree being verified. A *stored
  pass* is a registry entry saying the test passed under one key. A test *replays* when its key matches a
  stored pass: it is deselected and not executed. To *evict* a stored pass is to delete it. A *refusal* is a
  test the observer does not record; a refused test always runs.
- An *object id* is git's content hash of a file or directory. A *gitlink* is the entry by which git pins a
  submodule to one commit. *First-party* code is code tracked in this repository. A file's *import surface*
  is the hash of its source with every function body cut out (`verify_cache/keys.py::import_print`): it
  keeps every top-level statement, class body, signature, decorator and docstring.
- The *offline lane* is the background lane that runs commands on main's head after landings. The *daily
  report* is the lane command of A7.2.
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
  not replay because nothing may replay yet, in a file that would allow replay; the test runs. A *per-test
  would-leak* is a would-replay that failed for a cause that was not already on main and was not a flake.
- A *level-1 escalation* goes to the automatic watcher; a *level-2 escalation* goes to Leo.

### A7.1 Why

**What the investigation found** (scratch copies; method per figure in the evidence report). "The recorder
as built" is the offline-lane command `verify-cache-record`, switched off by task 13119 and retired by this
amendment (A7.4).

- The recorder as built recorded one module, `sampler` (385 tests), and refused every other whole. About 90
  test files do something when pytest loads them that the classifier refuses, and one refusal at load
  blocked every test of the process (`verify_cache/recording.py::_observation`). Most tests are
  individually fine: in random samples, 65% to 100% of a module's tests had no refused access of their own.
- Inside a test the observer is nearly complete: against a kernel trace of 3,827 recordable tests it missed
  one access to an existing repository path. Its hole is the time before the plugin is armed.
- The key as built is too wide to pay: on an optimistic model of 238 merge verifies it avoids 19% of test
  time, against 15% for the module level alone, and nothing in `orchestrator`.
- Tests that start a subprocess or open a connection are 8% of tests and 38% of test time.
- A pass was stored under a key built from an older recording's list (the plan, § Per-test tier, corrected
  by task 13049), and a task verify's replay is recorded against no landing.

**What Leo ruled.** On 2026-12-07: tests are supposed to be deterministic on the code under test. Each
test's true source dependency is knowable, and the key is to be narrowed toward it. A test that really
depends on something it should not is a test defect, fixed in the test; one that only appears to is a
tooling defect, fixed in the tool or by making the test more legible. The schedule is not to switch the
cache off; its decision D13, which did that, is reopened for the per-test level. The two are composed in a
safe form now and a deep form second. On 2026-12-08 he asked two things that reshape this amendment. Why is
there a separate recording pass, when a test whose key moved has to run anyway and could be recorded in that
run? And why does the key stop after one or two import steps, when the closure of names can be computed once
for the whole code base? A7.4 and A7.5 are written to those two questions.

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
- **Recording now has a price on the merge path.** A dispatcher-run merge verify pays about 3% of CPU on
  every test it runs, and about 13 points more, plus child tracing, on the tests that need a recording.
  With the schedule on, at one request per verify, that comes to about 3 to 4 points of a full run's
  test-seconds (A7.4, "What it costs", with the rule). So at one request per verify recording costs as much
  as the safe form saves, or more. It pays in batches of eight and under the deep form. Leo rules on this
  price in A7.11.
- **The first switch-on reaches less than that.** It acts only on verifies the dispatcher runs itself. Of
  the 524 merge verifies from 2026-11-23 to 2026-12-07 (`merge_verify` events, by their `runner` field), 192
  ran on the dispatcher (37%), 319 on the laptop and 13 on the rented host. On 2026-12-07, the rented
  host's first day, 6 of 29 did (21%). So one to three points are about 0.4 to 1.2 points of merge
  test-seconds on the fifteen-day share and about 0.2 to 0.7 on that day's. Until the next amendment
  recordings, stored passes and the `log` window's counts also come from those verifies only.
- **"Half can replay" is not measured, and the key's own rate is lower than every earlier draft said.** As
  the code stands, 47% to 68% of tests keep their key at a merge verify, and 23% to 50% of `orchestrator`'s
  (35% of tests, 44% of test time). Once the ten sites of A7.5 are fixed, which this plan does before the
  `log` window starts, 76% to 80%, and 59% to 64% for `orchestrator`. The ceiling, with no test on the
  widest key, is 83% and 68%. These are counts of tests on an optimistic model (A7.5), not test time. The
  earlier figure of 75% to 80% missed lookups in code that runs while a module loads. The files that allow
  replay at one request are also the ones the schedule has just judged most likely to catch something, many
  of them whole-repository checks whose keys move at most landings.
- So the safe form on dispatcher-run verifies, at one request per verify, saves about a point or less and
  costs more than that to observe. Leo chose "safe then deep" with the saving's table before him; the
  observing cost is new. What phase 1 pays for whatever the replay rate: refusals as owned defects, the
  report, a key whose rate is measured on real verifies, and passes that are never stored under a stale
  list. What makes the cache and the schedule complementary in size is the deep form and replay on remote
  hosts: their design is the next amendment, drafted from the day this one is committed and brought to him
  with the first priced report (ruled 2026-12-08). The deep form's switch stays his decision on the data.
- **The date of the first saving is not known.** It needs phase 3 built, the schedule switched on, fourteen
  days of `log` with the leak probe live, and the pass marks met.

### A7.2 A refusal is a defect with an owner

The per-test level reports through one command, `orchestrator verify-cache report`, run once a day on the
offline lane as the lane command `verify-cache-report`. It reads what dispatcher-run merge verifies have
observed since the last report (A7.9); it runs no test. It prints, per module, the count of tests recorded
and four tables. Each row is one *defect site* with the tests it affects and their summed test time. The
site is the innermost repository frame that makes the access; for load-time work, the module that owns it
(A7.4); for a file a child process reads, the program and the path, so that one environment fix is one row
and not hundreds.

- **Depends on what it should not** (test defects): files of the user or of another checkout, untracked
  state inside the checkout, the network, the desktop's sockets, git's own history, a probe asking whether
  systemd is running, the host's package database.
- **The tool cannot see** (tool gaps): a child whose trace is not complete or that could not be traced, a
  process start by a route the tracer does not wrap, an access whose path the observer could not place, an
  error inside the observer, and a test whose inputs differ between two runs under one key (A7.4, "same
  key, different inputs").
- **Fails only under observation** (tool defects): a test that failed while observed in full and passed
  when re-run unobserved (A7.4). A test that the known-red book or the audit's last pass also has red is
  main's and is not listed.
- **On the widest key**: one row per fall-back site (A7.5), with the tests and the test time it puts on the
  widest key.

Rules:

- **The command is red only when it could not do its job**: an observation file it cannot read, an
  unreadable tree or registry. A test that fails under observation is a row. A day with nothing new to read
  prints the last tables again and says so.
- `orchestrator verify-cache status` prints the time of the last report and how many dispatcher-run verifies
  it read.
- **A row becomes a task without a person and without a flood.** A background service of the orchestrator
  (the pattern of `flake_debt_drain.py`) files the rows through `curator_submit.py::submit_task_batch`: one
  task per defect site, at most ten new tasks a run, ordered by test time at stake across the four tables; a
  row over the cap waits and the report counts it as "not yet filed". A row whose site a leaf of this plan
  already removes (the user's git configuration and home files, phase H; a relied-on working directory,
  phase W; the sites A7.5 names) names that leaf as its owner and is not filed again.
- **The quality-findings contract governs the filing** (`docs/quality-findings-contract.md`, "any later
  instrument"), and the plan points at it. The service mints the finding key of §2 with the defect site as
  anchor, the area by §3's path rule, and a primary tag naming the table (`kind:test-reads-outside-tree`,
  `kind:observer-cannot-see`, `kind:fails-under-observation`, `kind:widest-key-site`). It runs §8's step 1
  (the key lookup) and relies on step 3 (the curator's own net). It stamps §8's metadata. Two departures,
  which leaf κ14 lands as one amendment to the contract itself, naming the report as an instrument: it does
  not run §8's step 2, a search by paraphrase that needs a reader's judgement; and its run record is a file
  under `data/`, not a committed report (§5), because a lane command cannot commit. The record still carries
  `run_id`, `as_of_sha` and `since`.
- `@pytest.mark.repo_state` stays as the opt-out for a test that is to stay out of replay for good. Each use
  names its owner: a live task, or a row of `docs/legibility/exception-ratifications.yaml` (design invariant
  INV-12, exceptions are owned or ratified). The report lists every marked test and flags a mark whose task
  is closed.
- The enforcement mode (`df_verify_cache_plugin.py::ENFORCE_ENV`) and task 11957 are retired. No verify
  environment ever set the variable.

### A7.3 What the observer keys instead of refusing

One table classifies every access, whether the test's own process, a module's loading or a traced child
made it (A7.4).

| Access | Today | A7 |
|---|---|---|
| A listing of a tracked directory | keyed by the directory's tree id (everything beneath it) | keyed by the names and entry types directly inside it in the git tree |
| A listing of the repository's top directory | refused | keyed the same way |
| A listing or a read below a submodule directory | refused as untracked | keyed by the commit git pins for the submodule |
| A probe or read of a submodule's own path | keyed as absent (`verify_cache/tree_objects.py::keyed_ids` returns nothing for a gitlink) | keyed by the pinned commit |
| A tool cache inside the checkout (`__pycache__`, `.pytest_cache`, `.ruff_cache`, `.hypothesis`); an existence probe of the checkout's own `.git` entry | refused | ignored |
| The audit lane's own log directory; the directory a verify's observations are written to | refused, and the first is created inside the tree it measures | both outside the tree (`audit_run.py::DEFAULT_LOG_DIR` moves) |
| A platform file every process reads, from a closed list; the socket of the name-service cache daemon | refused | ignored, like the interpreter's own files (ruled 2026-12-08) |
| The directory uv keeps its managed interpreters in | refused | treated as the interpreter's own files: the toolchain identity covers it |
| A probe that finds nothing, outside the repository (a search of a `PATH` directory for a program); a shell's probe of the directory `OLDPWD` names | refused | ignored. Residual: a program installed there later changes behaviour without moving a key |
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
  a test by routes the observer cannot see. On 217 judged real failures of ten days, with listings keyed as
  built, no key had a confirmed miss. With listings removed altogether (harsher than keying by names), the
  key as built failed to move in 12 cases and narrower keys in 30 to 54; at least two are real, both through
  a shared pass that runs in child processes. Child tracing and the charging rules of A7.4 are the fix, and
  they land before anything is recorded.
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

### A7.4 Observing a test in its ordinary run

**There is no separate recording pass** (Leo's question of 2026-12-08; his decision, A7.11). A test whose
key has moved has to run anyway, and what it depends on may have changed with it. So it is observed in that
run: at a merge verify the dispatcher runs, whenever the per-test setting is `log` or `on` (A7.7). Task
verifies and remote hosts observe nothing.

**What this retires, and why.** The lane command `verify-cache-record` goes (it is switched off today by
task 13119). With it go, because each existed only to serve a pass that ran apart from the gate:

- one pytest process per test file, which kept one file's load-time work away from another's (the gate's
  shared workers are observed directly, and load-time work is charged to its module, below);
- the daily budget of at least 7 to 12 CPU-hours and four hours of the offline lane, with its `skipped`
  and `incomplete` outcomes;
- the rule that a recording keys nothing past a certain age, and the rule that replay needs the pass to
  have run lately (a recording is now made by the run that earns the pass, A7.6);
- the second recording of a sample of files in reversed order (every run now compares what a test did with
  what its recording says, below);
- the tracked `sitecustomize` module on that pass's path (what loads before the observer is listed, below).

**What is observed, and when.**

- *The function set, for every test that runs.* The observer registers a tool with the interpreter's
  monitoring hook (`sys.monitoring`, Python 3.12 and later) for three events: a function starts, a generator
  or coroutine resumes, an exception is thrown into one. Each code object is reported once per test and
  then switched off until the next test begins. It replaces the line tracer the recorder as built ran from
  interpreter start-up (`df_verify_cache_plugin.py::_startup_coverage`).
  - *Measured* (`plans/verify-result-cache-prd.evidence/observe-at-verify/`): 1.03 times the CPU of an
    unobserved run (user plus system CPU, summed over 10 rounds of `sampler`, `escalation` and `shared` in
    full and 2,785 sampled `orchestrator` tests, at three workers; the recorder as built cost 2.42 times). No
    test changed outcome in any round. In 200 random tests per module, run with both tools in one process,
    the hook missed no function the line tracer saw.
  - *Two gaps the pilot found, and their fixes.* A coroutine or generator that an earlier test started and
    this test cancels or closes: the throw event reports it; with it on, a re-run of `escalation` had no
    such miss. Its CPU was not in the cost runs. A thread that an earlier test started and that is still
    inside a function (5 of 3,696 `escalation` tests): at each test's start the observer adds the functions
    on every live thread's stack. That fix is not measured.
- *Everything else, only for a test that needs a recording.* Its file accesses in its own process, its
  child processes and its connections are observed through the one interception layer
  (`df_pytest_interception.py`), classified by A7.3's table. A test *needs a recording* when it has none, or
  when the part of its key that comes from the tree, or the toolchain identity apart from the orchestrator's
  own code, differs from what its recording was made under. The dispatcher knows which tests these are
  before the session starts, because it has just computed every key, and hands the session the list. A test
  the session collects that the list does not name is new and is observed in full.
  - *Measured:* with today's access observer and no line tracer the total is 1.16 times an unobserved run
    (same rule). Child tracing costs at least 1.26 times on the tests that start children (below).
  - A redeploy of the orchestrator changes every key but not this comparison, so it forces no re-observing.
    A change of the key's rule version does: each test is observed in full once at its next run.
- *The observer opens no file while a test runs* (Leo's ruling through the record-only-reds investigation,
  2026-12-06). It reads its list before the first test and writes what it saw when the session ends; a
  child's trace is read after the test phase has closed.

**Whose work it is.** The gate runs many test files in one worker, so work done once per process must not
be charged to whichever test happened to trigger it.

- *A test's own work is the test's.*
- *A wider fixture's work is the fixture's.* What the setup and the teardown of a fixture scoped wider than
  one test execute and read is charged to every test that can see the fixture. The setup half is what the
  plugin's fixture buckets do today (`df_verify_cache_plugin.py::_FixtureBucket`, entered in
  `::_VerifyCachePlugin.pytest_fixture_setup`). The teardown half is new: today a wider fixture's teardown
  is charged to the test in whose teardown it happens to run. The pilot's tracer kept no per-fixture sets, so this
  bookkeeping is not in its cost.
- *A module's loading is the module's.* While any module is being imported, the owner of an access or of an
  executed function is the innermost first-party module being imported at that moment, found on the whole
  stack. The pilot's first analysis cut stacks at 60 frames and so found no owner for 14 of 530 refused
  load-time accesses; the stack of the one it re-ran uncut was 139 frames deep. Work that library code does
  is charged to the third-party package that first-party code imported, not to the first-party file that
  happened to import it first. The pilot's case: one library lists the repository's top directory once per
  process, under whichever file imports it first. Charged to that file, the listing would reach 1,106 of
  `escalation`'s 3,700 tests; all 3,700 have a file in their closure that imports the library.
  - *The load record.* What a module's loading did (accesses, children's files, refusals, the functions it
    ran) is stored once per module, by path and object id for a first-party file and by the toolchain
    identity for a third-party package. Loading is observed in every observed session, so each session
    writes the record of every module it loads.
  - *Which records a test depends on.* Those of its *load closure*: the files reached from its test file
    and conftests by following, file to file, the imports that run when a file loads (top-level imports,
    and imports in other top-level statements outside a type-checking guard), together with the imports
    made inside the functions the test executed and inside the functions those loads ran; and any module
    the test's process was seen to start loading while the test ran. Why this closure: these are the
    modules the test's own files cause to load, whatever its company. A module in the worker only because
    another test's file imported it is company, which the comparison below is for. The closure is computed
    at key time on the tree being verified (A7.5).
  - *What a record adds to a key.* The data and children's files it lists, by their content at the tree;
    the functions it lists, by body, where A7.5's rule holds them; and, for every file
    of the load closure, its side statements (A7.5), which are what a file runs while loading beside its
    definitions. The price of this in key width is not measured. The nearest figure: keying the side
    statements of every file the name closure enters cost 0.2 points (A7.5), and the load closure is
    larger (a median of 572 files for an `orchestrator` test's static import closure, against 209 files
    the name closure enters).
  - *When a file has changed since its record was made.* The key is computed before any session has loaded
    the new content, so it uses the newest record for that path. If the file's side statements changed,
    the key moves and the test runs. Otherwise the older record stands in until the verify's own sessions
    write the new one. When the new record lists something the older one did not, every stored pass whose
    key used the older record is evicted. The exposure is one verify wide: a test that replays at that
    verify and depends on the new work by a route that is neither a name it reaches nor a side statement.
    A wrong replay through it has its own cause class (`stale_load_record`, A7.8). Checking the record
    inside the session, before any test is deselected, would close it for modules loaded at collection; it
    is a candidate for the first milestone, not built now.
  - *Measured.* With A7.3's reclassification applied, 5.1% to 5.2% of the tests outside `fused-memory`
    (3.2% of their test time) have a file with a refused load-time access in their closure; the two figures
    are the closure of imports that run at load and the closure of every import, between which the load
    closure lies. Under today's rule, where one refusal blocks every test of the process, 87.9% would stay
    blocked (rule: tests and times of the 2026-12-06 merge verify's junit files; a test counts when its
    file's static import closure, conftests included, holds a file that owns a refused collection-time
    access). `fused-memory` stays blocked whole through one library that reads a file in the user's home
    when imported; with it counted the shares are 17.4% and 34.3%. Phase H is expected to remove that read
    (the session's home is then empty); that is not measured.
- *What loads before the observer.* As built the plugin is armed in each test root's `pytest_configure`
  (`df_verify_cache_plugin.py::arm_verify_cache_plugin`). By then the module's `tests/conftest.py` has run
  its top-level imports: by a static count at main `ab8ba650f0`, 477 first-party files for `orchestrator`,
  162 for `dashboard`, 89 for `fused-memory`, 40 for `shared` and 11 or fewer for each other module (this
  revision's own count, no script kept). Charged whole to every test, that would undo the narrow key. So
  the observer starts when the plugin's module is first imported, which is the earliest point first-party
  code controls. What can load before that is then: the interpreter's own start-up; pytest and its
  third-party plugins, which the toolchain identity covers; and the few first-party modules a conftest
  imports above the plugin's import line. Each such module is found in `sys.modules` at arming, is keyed
  whole for every test of the process, and is listed in the report as "loaded before the observer". What
  those modules read while loading is not seen: a residual, kept small by a guard test that fails when a
  conftest imports first-party code above the plugin outside a closed list.
  - *The alternative, if that residual is not wanted:* a start-up module on the verify's Python path, which
    sees everything from the interpreter's first line. Its cost: it changes the keyed verify environment,
    so every module and tree key moves once; and every verify, a task agent's included, then runs a
    tracked start-up hook.

**Every child process is traced** (Leo's proposal, 2026-12-07). Every child started by a test that is
observed in full, by a wider fixture's setup or by a module's loading runs under a tracer that follows its
descendants, and every path the child tree touches is classified by A7.3's table. A tracked file a child
tree read is keyed whole, by object id. Nothing is inferred from a child's arguments or working directory:
`df_verify_cache_plugin.py::classify_subprocess` and `::_runs_python` go.

- *The mechanism* is `strace` around each child's process tree, as the pilot measured it
  (`plans/verify-result-cache-prd.evidence/tracing-pilot/`, section "The wrapper as measured"):
  `/usr/bin/strace -DD -f --seccomp-bpf` over file, process, directory-change and connect calls, called by
  its full path, with its own standard streams on `/dev/null`. The hook is `subprocess._fork_exec`, after
  every check that reads the test's own arguments, with `subprocess._USE_POSIX_SPAWN` forced off while a
  traced test runs so that every `subprocess` child goes through the hooked call.
- *Start routes.* Wrapped: `subprocess._fork_exec`; `multiprocessing.util`'s own call of
  `_posixsubprocess.fork_exec`; `os.posix_spawn`, `os.posix_spawnp` and `os.system`. Not wrappable, so the
  test is refused: `os.fork` and `os.forkpty` (the child is a copy of the observed process) and `os.exec*`
  in the test's own process. The observer sees every start through the interception layer; a start it saw
  that did not go through a wrapped route refuses the test. In the pilot's sample every child went through
  the first route; the others were not exercised. Residual: a start made by compiled code is seen by
  neither.
- *Completeness is a rule.* The tracer holds a lock for its whole life. A child's record is final when the
  observer can take that lock, the trace file exists and every process in it has an exit line. The observer
  waits at most one second for it at the test's teardown (the longest wait seen was 0.3 s, one
  observation). A test with a child whose record is not final is refused for that run and listed under "the
  tool cannot see". In the pilot 6 of 656 tests fail the check with the wait and 19 without it.
- A child started in a wider fixture's setup is charged to the fixture; its record must be final by the end
  of the session. The pilot confirmed the need: a fake store server that a fixture starts in one test's
  setup and stops later.
- *The test's view of its child is unchanged*: `Popen.args`, the arguments a call returns, `argv[0]`, exit
  status, death by signal, timeouts, standard streams, open file descriptors, parent, process group and
  session. What differs: a child can see that it is traced; a program that uses ptrace itself, or needs new
  privileges (`sudo`), fails; the tracer is one more process of the user. A test with such a child fails
  under the tracer, passes in the unobserved re-run below and is listed in the third table of A7.2. No test
  of the pilot's sample did.
- *Pilot* (656 sampled tests of `scripts` that start a child, each in its own temp working directory, with
  and without the tracer; the repeat on the module's full list was not done). No test changed outcome. CPU
  at least 1.26 times the same run untraced (771 against 614 user-plus-system seconds): a lower bound,
  because the tracer processes' own CPU is not counted. 2,663 of 2,664 children were wrapped; the other
  starts a program that does not exist and is left to fail as it would. Tracked files read by a test's
  children: none for 210 of 655 tests; median 2, 90th percentile 26, maximum 5,687.
- *Interposition* (a preloaded library that logs the C library's file calls) was measured beside it and is
  a cheaper partial mechanism, not the mechanism: no measurable CPU, but 27 tests lacked a repository path
  that `strace` saw, it cannot see statically linked programs, it reports no gap when it misses one, and it
  gives no signal that a child's record is final.
- *What the pilot says about phase H*, on the same 656 tests. Without phase H, 297 (45%) are recordable.
  Phase H adds the tests whose only real file of the user is git's configuration, 137: about 434 (66%).
  Treating uv's directories as toolchain and fixing the nine reads of the production checkout gives about
  455 (69%). If the tests first disqualified by the name-service cache socket (ignored under A7.3) and by a
  loopback connection (mostly their own fake servers; not checked) all become recordable, at most 566
  (86%, and 58% of the sample's test time). What then stays refused: the desktop's display or message-bus
  socket, a connection off the host (7 tests, 18% of the test time), git's own store or refs, and a child
  record that is not final.

**Every run checks the recording** (this replaces the reversed-order sample). The gate hands tests to
workers differently on each run, so two runs of one test are two runs in different company, at no cost.

- Every test that runs has its function set taken. When its key has not moved, the set is compared with its
  recording's.
- One in fourteen of the tests that run with an unchanged key is observed in full as well, chosen by a hash
  that rotates with the dispatch (`verify_cache.per_test_sample_one_in`, a setting), and its accesses are
  compared too.
- A test whose key did not move but whose observed inputs differ from its recording is marked *same key,
  different inputs*: it depends on company, order or timing. It is a row of "the tool cannot see", with the
  entries that differ, and is filed like any row. While the mark stands every later observation of the test
  is merged into its recording, never substituted, so the list only grows; the passes stored under the
  shorter list are evicted. The mark is lifted when a later run, observed in full, has inputs equal to the
  merged list. A test marked a third time keeps the merged list until its task is done.
- *What will show up*, from the pilot's comparison of two separate runs (0 to 7 of 200 sampled tests per
  module differed), and what the charging rules already absorb:
  - a wider fixture's setup and teardown landing on the first and last test of whichever worker: absorbed,
    they are the fixture's;
  - a module's first import happening inside a different test: absorbed, it is the module's load record;
  - a memoised function running in whichever test calls it first: partly absorbed. The function itself is
    keyed for every test that refers to it (A7.5, `memoised_function`). What it called and read is not,
    until the test meets a cold cache in some run, is marked, and has the difference merged in. Until then
    it is a residual, and the `log` window's would-leak count measures it. Charging a memoised function's
    work to the function, as a module's is charged to the module, is the candidate patch for the first
    milestone;
  - paths that depend on timing (whether a child had already been reaped): not absorbed; they are what the
    mark is for.

**Observation never turns a verdict red.**

- A test that fails while observed in full is judged by the flake gate's isolated re-run
  (`verify.py::confirm_isolated_rerun_verdict`, in the serial form of `verify.py::_node_id_test_config`).
  That re-run hands the cache nothing (`verify.py::_merge_gate_isolated_rerun`) and so runs without the
  observer and the tracer. If the test passes there,
  the verdict takes that outcome as it does for any flake today, the test is not recorded, stores no pass,
  and is listed under "fails only under observation". One re-run cannot tell an observer defect from an
  ordinary flake, so the row carries how often the test has failed observed and unobserved. The cost falls
  only on failures.
- The flake gate attempts no re-run when a session left tests unjudged (a worker died). So a test leg whose
  session did not run to completion while observation was on is run once more with observation off before
  the verdict is used. If that run completes, its verdict stands and the event names the first run
  `observed_session_truncated`. Three in a trailing day raise one level-1 escalation. The cost falls only on
  truncated sessions.
- An error inside the observer is caught, never raised into the test; the test is not recorded and the
  error is a row of "the tool cannot see".

**Remote hosts record nothing in this amendment.** A remote merge verify observes no test, stores no
recording and no per-test pass: the plan's rule A5.3 stays. Recordings, stored passes and the `log` window
come from verifies the dispatcher runs: 37% of merge verifies over fifteen days and 21% on the rented
host's first day (A7.1). A test that only remote hosts have run since its key moved is observed at its next
dispatcher-run verify. The next amendment's first requirement is that a remote host observes and returns
what it saw, which needs `strace` and permission to trace on each verify host (A7.7).

**What it costs.** Three measured ratios, and one share that is arithmetic.

- *Measured:* 3% on every test that runs; 13 points more on a test observed in full (1.16 against 1.03);
  at least 26% more on a traced test that starts children, which are 38% of test time. Not in those
  figures: the gate's eight workers (the pilot ran three), the throw event, the per-fixture sets, the
  live-thread fix, the whole-stack owner search during loading, and the tracer processes' own CPU.
- *The share of what a verify runs that needs a recording: about 60% to 80% with the schedule on. Not
  measured.* The derivation, at one request per verify: of the 19 points the schedule runs, rotation turns
  are about 12. A file on its rotation turn last ran eight dispatches before, and was last recorded longer
  ago, because only dispatcher-run verifies record. The nearest measured figure is from the pricing of an
  older rule (`plans/verify-result-cache-prd.evidence/strict-rule/`): the share of tests with every listed
  input unchanged since a recording made every four hours, eight hours or day was 60%, 49% and 32%, on the
  one-step key without fall-backs, when a merge verify came every 42 minutes. So about 55% to 70% of such
  tests need a recording. Tests of `VALUE` files that actually run under `on` are those whose key moved,
  plus the rotation turn: nearly all need one. Changed test files all do. Under `log` with the schedule
  only recording, every test runs at every verify and the share is lower, about 35% to 45%.
- *Per dispatcher-run merge verify, schedule on, one request:* 0.03 x 19, about 0.6 points; 0.13 x 19 x
  (0.6 to 0.8), about 1.5 to 2.0; child tracing 0.26 x 0.38 x 19 x (0.6 to 0.8), about 1.1 to 1.5. Together
  about 3 to 4 points of a full run's test-seconds, which is about a fifth more CPU in that verify's test
  legs. This applies a CPU ratio to test-seconds, an approximation.
- *Per day:* 192 dispatcher-run merge verifies in fifteen days is about 13 a day. With the test share of
  one full verify at 2.3 to 3.3 CPU-hours (63% to 88% of 3.70; the schedule plan gives those shares for
  wall time), that is about 1 to 2 CPU-hours a day with the schedule on, and about 4 to 5 while the
  schedule only records (12% of every test leg). The retired pass was at least 7 to 12 CPU-hours a day,
  none of it on the merge path.
- *The lever.* The access observer is 13 of the 16 points, and it is today a set of Python-level wrappers
  around each file call (`df_pytest_interception.py`). The function tracer shows what an
  interpreter-level hook costs instead.

**Each test's working directory is its own temp directory, on every run** (Leo, 2026-12-07): phase W. It
changes every test run, so it has a census first. Pilot: `orchestrator`'s 2,711 tests that start a
subprocess, observed with the working directory moved; all passed.
`orchestrator/tests/conftest.py::_no_mock_repr_stray_entries` lists the working directory, so its listing
moves with it.

**Each test run gets an empty home directory and a masked git configuration**: phase H (ruled 2026-12-08).

- *Set for the session, before collection*, not per test: `HOME` and `XDG_CONFIG_HOME` point into an empty
  directory made for the session, and git's global and system configuration are pointed at an empty file.
  Work done while a file loads or in a session fixture's setup is covered, which a per-test fixture would
  miss. The directories the toolchain needs (uv's managed interpreters, its cache and its config file) are
  pointed at explicitly.
- *The existing guard is changed with it.* `df_pytest_isolation.py::_df_git_env_hermetic` deletes
  `GIT_CONFIG_GLOBAL` and `GIT_CONFIG_SYSTEM` at every test's setup and teardown (`::_GIT_REDIRECT_ENV`),
  which would unmask the user's configuration; it is changed to restore the masked values.
- *What is expected to break*, and so the classes the census names: commits that rely on the user's
  identity; `init.defaultBranch`; the user's global ignore file changing `git status` output; uv's and
  npm's caches and pyright's; ssh; the agent CLI's settings.
- A fixed `PATH` stays out of scope.

### A7.5 The key: the closure of the names a test's executed code refers to

Leo ratified a narrow key with a recorded fall-back on 2026-12-07, and on 2026-12-08 asked that it cover
the full recursive closure of names, computed once for the code base. An earlier draft followed one import
step, then two. The measurement shows why that was never the end: the closure stops growing at three to six
import steps for 94% of the sampled tests, and at two steps for 6% (pooled, on the rule that follows every
import of a whole file).

**What a recorded test is keyed on.**

1. Its test file and conftest chain, by object id (the plan's 2026-09-29 amendment A4, unchanged).
2. Its data: the reads, listings, submodule pins and children's files that its recording lists, those of
   the wider fixtures it can see, and those of the load records of its load closure (A7.4).
3. The functions it executed, and those of the wider fixtures it can see, each by its source with
   positions removed (`ast.dump`).
4. Every definition in the closure of the names that executed code refers to, by the rule below.
5. The side statements of every file of its load closure (A7.4).
6. The fall-backs below.
7. The module's test command and the toolchain identity (A7.7).

**The rule for item 4.** A *defining statement* is a top-level function or class definition, a plain
assignment to names, or an import statement, each for the names it binds. It is hashed with function bodies
cut out, so a function contributes its signature, decorators and docstring, a class its body with method
bodies cut, an assignment or an import the whole statement. A *side statement* is any other top-level
statement that is not a docstring: an `if` or `try` block, a bare call, an assignment to an attribute or an
item.

- *Where the closure starts:* the names the executed functions load and do not bind; the top-level
  statement that encloses each executed function; and the names that the side statements of the files in
  which the test executed a function refer to.
- *How it grows, to a fixed point:* a defining statement contributes every name it refers to, annotations
  included. A name that its file imports from a first-party module is followed, through re-exports, to the
  file that defines it, and the closure continues there. A reference keeps its attribute chain
  (`mod.Cls.attr`), resolved through submodules. The names a side statement refers to are followed for the
  files in which the test executed a function and for the files the closure enters at its first import
  step; for a deeper file only when a reached name is bound inside one.
- *Functions that ran while a module loaded.* A defining statement can call something while its module
  loads: a decorator, a class body, a default value, an assignment's value (31,207 of the code base's
  119,347 defining statements do). A signature does not key what such a call ran. So a function that any
  load record lists is keyed by body, and the names its body refers to are followed, when it is in a file
  in which the test executed a function or when the closure reaches its top-level name.
- *Files keyed whole,* by object id: the test file and its conftests (item 1); a file that is not Python or
  does not parse; a first-party module that executed code uses as an object (passes or stores it) instead
  of reaching through it; a file that a followed name leads to and that does not bind the name. From a file
  keyed whole, only the imports that can run for this test are followed: its top-level imports, the imports
  in its side statements outside a type-checking guard, and the imports inside the functions the test
  executed.

**The graph, built once per tree.** The closure is not walked per test from source. A graph of the whole
code base holds one node per top-level name of each file and one edge per reference or import; each file's
part is cached by the file's object id; each node carries one hash that covers everything it reaches.

- *Size and cost* (`plans/verify-result-cache-prd.evidence/recursive-closure/`): 5,560 first-party Python
  files, 211,056 definitions, 213,448 edges; the largest cycle is 15 definitions inside one file. Building
  it cold took 162 CPU-seconds, unoptimised (144 of them parsing, each file twice). After a typical landing
  (a median of 7 Python files changed) the update took 5 to 8 CPU-seconds, and 21 when the landing adds a
  file, because that update rebuilt every edge.
- *What a recording holds, and what is computed at key time.* A recording holds only what cannot be known
  without running: the executed functions, the data accesses and the children's files. Load records hold
  the same for modules. The closure, the side statements and the fall-backs are computed at key time, on
  the graph of the tree being verified, from those entry points. So a landing that makes a keyed statement
  refer to a file the test never touched before is followed into that file from that landing on.
- The set of functions that ran while modules loaded is taken from all load records together, so that one
  hash per definition still serves every test. That is a superset for any one test, as it was in the
  measurement.
- **One module holds the rule** (`verify_cache/source_model.py`, new; the graph beside it in
  `verify_cache/definition_graph.py`): the keyer, the ingest that names observed functions, the daily
  report and the guard test of the ratchet below all call it (heuristic 11, SPOT, and heuristic 12,
  structured data instead of meaningful strings, `docs/code-quality.md`). It carries a *rule version*,
  which is part of every key and is written on the verify event. A test pins the version to the model's
  output on a small corpus, so that a change of the rule without a change of the version fails.

**Measured**, on 2,096 sampled tests of nine modules with per-test line coverage, over the 238 merge
verifies of seven days: the share of (merge verify, test) pairs whose key does not move, pooled by each
module's test count. A count of tests, not test time (the sample carries no durations). A pass is assumed
stored at the previous merge verify; every refusal and the schedule are ignored; `tests/scripts` stands in
for `scripts`. No test is on the widest key in this table.

| Code keyed as | Pooled | `orchestrator` |
|---|---|---|
| every module the test's file imports, directly or indirectly, by import surface | 60.7% | 48.8% |
| executed functions and one import step (the first drafts) | 87.7% | 78.7% |
| the same, with the second step's files keyed whole (draft 5) | 84.5% | 71.7% |
| the full closure, every import of a whole file followed | 79.8% | 67.0% |
| **the full closure, only imports that can run followed: the adopted rule** | **83.4%** | **67.7%** |

- So the closure costs 4.3 points against one step (87.7% to 83.4%), and 11 for `orchestrator`. It is
  bought for soundness: one step does not key a constant built from another module's constant.
- **The definitions that move the most keys.** Ranked by the tests that reach a definition times the merge
  verifies at which its defining statement changed. Tests are of the 2,096 sampled; the share is pooled.

| Definition | Tests reaching it, every import followed | Changed at, of 238 | Tests, only imports that can run |
|---|---|---|---|
| `orchestrator/src/orchestrator/config.py::OrchestratorConfig` | 502 (38%) | 13 | 230 |
| `escalation/src/escalation/categories.py::EscalationCategory` | 362 (36%) | 9 | 331 |
| `fused-memory/src/fused_memory/services/memory_service.py::MemoryService` | 387 (29%) | 7 | 53 |
| `orchestrator/src/orchestrator/merge_lane/types.py::InflightEntry` | 296 (33%) | 6 | 290 |
| `orchestrator/src/orchestrator/event_store.py::EventType` | 352 (34%) | 5 | 347 |
| `orchestrator/src/orchestrator/git_ops.py::GitOps` | 334 (32%) | 5 | 289 |

**Readings adopted**, from the pricing's section 7. For each one priced the other way, the price is given.
A price "against the cautious rule" is measured from the 79.8% row, not on top of the adopted row.

- *A whole file follows only the imports that can run for the test.* Following every import it makes,
  those inside functions the test never ran and those under a type-checking guard included, costs 3.6
  points (79.8%).
- *Imports inside executed functions are followed.* Following no function-local import anywhere gives
  82.8%, about 3 points above the cautious rule. Not adopted: such an import runs.
- *Annotations are followed.* Not following them gains 0.5 points on the adopted rule (83.9%) and 0.9 on
  the cautious one. Not adopted: a class's field annotations decide behaviour in this code base's config
  and data classes, and the definitions that move keys are reached through code as well.
- *A first-party module used as an object keys that module whole.* Keying nothing for it gains 2.0 points
  against the cautious rule. Not adopted: what is done with the object cannot be followed.
- *Functions that ran while a module loaded are keyed by body when reached.* Leaving them out gains 0.1
  to 0.2 points against the cautious rule, and it is what brings the load-time sites of the next table into view.
- *Side statements of every file the closure enters, not only of the first step's:* 0.2 points lower than
  the measured rows (79.6% against 79.8%). Adopted, and widened to the load closure by item 5, whose price
  is not measured.
- *A name bound only inside a top-level block* (`if`, `try`, `with`, a loop) keys its file's side
  statements, and that block's references and imports are followed. No other reading was priced.
- *The key's shape is taken on the tree being verified.* The measurement took it once, at the tree of the
  sample's coverage, and only checked it for change. The written rule can only move a key more often; the
  difference is not priced.

**The fall-backs that remain.** The closure absorbs four rows of the earlier table: a re-export, a base
class beyond one step, the second import step, and a name the target file does not bind (now a file keyed
whole). What remains, with counts of sites in the 1,239 files the sample covered
(`plans/verify-result-cache-prd.evidence/key-rule/soundness.json`, `soundness2.json`) unless said:

| Reason recorded | What the analysis sees | In the sample | Grain |
|---|---|---|---|
| `module_as_object` | a first-party module passed or stored | 86% of tests have at least one | that file, whole |
| `unbound_name` | a followed name, or the end of an attribute chain, that the target does not bind; a target that does not parse | 38.5% of tests have at least one | the target, whole |
| `metaclass_or_class_keywords` | a keyed class with a metaclass or class keywords | 6 classes in 4 files | the class's file, whole |
| `global_assigned_in_function` | a reached module-level name that a function of its file assigns through `global` | 34 names in 23 files | that file, whole |
| `memoised_function` | a reached function wrapped by `functools.cache`, `lru_cache` or `cached_property` that did not run in this test | not counted | that function's body is keyed although it did not run |
| `cross_module_mutation` | a file of the load closure with a top-level statement that assigns to an attribute or an item of an object imported from another module | 4 statements in 3 files | that file, whole |
| `patched_by_string` | a name patched or looked up through a literal string that a library resolves (`mock.patch('pkg.mod.attr')`) | not counted | followed like an import of that name |
| `computed_attribute` | `getattr`, `hasattr`, `setattr` or `delattr` with a name that is not a literal, called bare or through a helper; `__dict__`; `vars()` | 141, 7, 20 and 1 bare sites; 8; 11 | the widest key |
| `dynamic_namespace` | `globals()`, `locals()`, `eval`, `exec` | 2, 2, 1 | the widest key |
| `computed_import` | `importlib.import_module` or `__import__` with a computed name; a file the key enters that defines a module `__getattr__` | 9 calls in 7 files; 3 files in the code base | the widest key |
| `unplaced_import` | an import that names neither a first-party file nor an installed package | not counted | the widest key |

- **The widest key** is: the import surface of every first-party Python file of the test's load closure.
  The functions the test executed, and those that ran while its modules loaded, are already keyed by body.
- **Why it is sound.** Whatever a computed lookup reaches and runs is executed code, which the key holds by
  body. Whatever it reaches and does not run can change the result only through its existence, its
  signature, decorators or docstring, a class body or a module-level value, and the import surface of its
  file holds all of those (`verify_cache/keys.py::_ImportSurface` cuts function bodies and nothing else).
  Residual: the body of a function that is reached and not run still matters when the test reads its source
  or code object, or when an earlier test of the worker ran it and its result was kept; the comparison of
  A7.4 is the net for the second.
- A site puts a test on the widest key when it is in a function the test executed (its own or a wider
  fixture's), or in a function that ran while a module loaded and that the key holds by body, its test
  file's and conftests' included.
  **Every fall-back is recorded** (Leo, 2026-12-07): the verify event counts tests by reason, and the daily
  report lists tests and test time by site (`path::symbol`).
- **Not priced:** the rows above the widest-key rows other than `module_as_object` and `unbound_name`,
  which are inside the measured figures; a computed name passed to a helper
  (`monkeypatch.setattr(obj, name, ...)`) and a patch by a computed string, which no scan counted. Not
  followed by any measured rule, and a stated residual: an annotation written as a string and read at run
  time (`typing.get_type_hints`).

**How many tests are on the widest key, and what that does to the rate.** This is the figure to plan on.
Same sample, pairs and pooling as the table above (`plans/verify-result-cache-prd.evidence/fallback-burndown/`).
A range's low end takes every file the sample's one shared worker had loaded as the widest key's file set;
its high end takes the static import closure of the test's own files, which is the nearer of the two to
the load closure and is not exact. The sites of `orchestrator/tests/_spawn_seam_guard.py`, which runs around
every `orchestrator` test, are left out of every row: the first leaf below removes them.

| Sites fixed, largest first | Tests on the widest key, pooled | Keys that do not move, pooled | `orchestrator`: on the widest key; keys that do not move |
|---|---|---|---|
| none: the code as it stands | 72.3% | 46.8% to 67.6% | 100%; 22.5% to 49.6% |
| the largest 5 | 47.7% | 58.3% to 72.4% | 31.9%; 54.4% to 62.9% |
| **the largest 10** | **16.6%** | **76.0% to 79.6%** | 22.0%; 58.6% to 64.4% |
| the largest 20 | 12.7% | 77.6% to 80.4% | 14.5%; 61.6% to 65.4% |
| all 151 | none | 83.4% | none; 67.7% |

- **The earlier planning figure was wrong.** Draft 5 gave 74.8% to 80.0%. It did not count a computed
  lookup in a function that runs while a module loads: a validator, a `__post_init__`. Counted, the
  one-step key has 52.0% of tests on the widest key and keeps 59.1% to 74.5% of keys, and the adopted key
  has 72.3% and 46.8% to 67.6%, every `orchestrator` and `fused-memory` test among them. The closure
  reaches those functions in more tests than one step did, which is why its figure is the lower.
- **The burn-down is short and stepped.** Sites in a cluster reach the same tests, so nothing moves until
  a whole cluster is fixed: the first three sites change nothing, the first five free two thirds of
  `orchestrator`, the first seven free `fused-memory`.

**Fall-backs are burned down by a ratchet** (Leo's suggestion of 2026-12-08; written in unless he objects,
A7.11). It changes his ruling of 2026-12-07 that fall-back patches are decided at the milestones: the
widest key stops being the norm by construction, and the first milestone reviews the pace.

- *Prevention.* A guard test holds the list of the sites of the four widest-key rows, found by the source
  model the key uses. The list is a directory with one small file per site
  (`path`, qualified function name, reason), in the one-file-per-entry form of the merge-lane ratchet's
  authorised raises (`orchestrator/tests/merge_lane_ratchet_raises/`), so that two changes never edit one
  shared file. The test fails for a site with no entry, and for an entry whose site is gone. An entry
  written after the guard lands must name the task that authorised it and a reason. So the list can only
  shrink unseen, and a change that removes a site removes its entry.
  - *Where it runs:* in `orchestrator/tests`, as one more analysis of the suite's shared parse of the
    repository (`orchestrator/tests/_tree_scan.py::TreeAnalysis`), at every merge verify. Whether a task
    verify selects it is not verified; if not, an author first meets it at the merge.
  - *What it costs an author* who adds a computed lookup: write the lookup so that the name is visible
    (an explicit attribute, a table of functions), or add one entry file naming the task and the reason,
    which a reviewer sees in the diff.
- *Removal, first by this plan.* The ten largest sites, and before them the two of the spawn-seam guard,
  are fixed by named leaves before the `log` window starts (A7.16, β0 to β7), in the order of work the
  measurement gives. The guard test lands first, so that none regrows.

| Leaf | Site | The lookup | Sampled tests it reaches (pooled share) |
|---|---|---|---|
| β0 | `orchestrator/tests/_spawn_seam_guard.py`, two functions | each seam's target, by computed name | every `orchestrator` test |
| β1 | `fused-memory/tests/_fm_httpx_leaks.py::track_async_httpx_clients` | a marker attribute named by a module constant | 421 (32.0%) |
| β2 | `orchestrator/src/orchestrator/config.py::MergeDeepConfig._validate_depth_table` | `getattr(row, column)` over a literal pair | 328 (36.6%) |
| β2 | `config.py::OrchestratorConfig._validate_models_in_allowlist` | `getattr(self.models, role)` over a model's fields | 328 (36.6%) |
| β2 | `config.py::OrchestratorConfig._honor_deprecated_simple_task_scalars` | `self.__dict__[...]` with literal keys | 328 (36.6%) |
| β3 | `orchestrator/src/orchestrator/artifacts.py::PlanLifecycle.__post_init__` and `.markers_present` | `getattr(self, name)` over a constant tuple | 304 (36.1%) |
| β4 | `orchestrator/src/orchestrator/merge_lane/__init__.py`, the module `__getattr__` | a lazy re-export table | 106 (5.1%) |
| β5 | `fused-memory/src/fused_memory/services/mem0_write_retry.py::Mem0RetryPolicy.__post_init__` | `getattr(self, name)` | 76 (5.8%) |
| β6 | `orchestrator/src/orchestrator/agents/token_pricing.py::TokenUsage.__post_init__` | `getattr(self, name)` | 31 (3.7%) |
| β7 | `orchestrator/tests/_orch_helpers.py::pydantic_spec` | `getattr(model, name)` over the model's members | 21 (2.5%) |

- *Removal, then by the report.* The daily report's table "on the widest key" has one row per remaining
  site with the tests and the test time it widens. The filing service files the rows as owned defects,
  largest first, under the same cap as every other row (A7.2). A fix is either the code made legible or a
  narrower rule taught to the source model; both are allowed. A rule changes the rule version.
- *Alarm.* One site that puts 10% or more of a module's recorded test time on the widest key raises one
  level-1 escalation naming it (Leo, 2026-12-08: 10% at the most). It is raised once per site, and not for
  a site that an open task of this plan or of the filing service already owns.
- *A tool rule offered to Leo, not written in* (A7.11): a lookup whose name comes from a module-level
  string constant, from a loop over a literal tuple, or from `__dict__['literal']` is treated as a literal
  and followed. Priced alone, on the code as it stands: 43.6% of tests on the widest key and 63.5% to 74.6%
  of keys not moving; `orchestrator` unchanged at 100%. A rule that looks up attributes of `self` in the
  enclosing class and its bases was priced too and clears 1.1% of the tests on the widest key, because the
  blocking sites look up attributes of an attribute of `self`. A rule for per-role lookups on the typed
  config models would need an object's static type and is not priced.

**Residual, stated.** What a module does while loading that reaches a test by neither a name the test's
closure holds, a side statement, nor the data of its load record is not in the test's key: a bare
top-level call in another file that registers something is in the key as text, and what it runs is keyed
only where the closure reaches it (69 such calls in 37 covered files).

### A7.6 Where a stored pass comes from

- **A pass comes from a verify in which the test ran and passed.** Observing a test stores no pass.
- **A pass is never stored under a stale list.** A test's pass is stored only under a key built from a
  list that was observed in the run that earned the pass, or that is unchanged, input for input, since the
  run that observed it (its key has not moved since its recording). A test that needed a recording and
  could not be given one in that run (a refusal, a child record that is not final, an observer error, a
  failure) stores no pass from it.
- **What that removes.** Under a separate pass a landing could make a test read something its recording
  did not list, and a pass was then stored under a key built from the old list. Three limits stood against
  that in the earlier draft: a daily pass with eviction when a list changed, a recording's age limit, and
  the bound. A fourth, "a recording is usable only while every input it lists is unchanged", was priced
  and left open for the deep form (the share of tests that replay fell from 87.9% to 32% with one recording
  a day). All four go. The fourth is now simply true, at no price: a key that has moved makes the test run,
  and the run makes the recording. What is left of staleness is the one-verify window of a load record
  (A7.4).
- **Admission is per test.** Today a test's pass is stored exactly when its module's whole test run is
  admitted (`verify_cache/per_test.py::_settled_by_verdict` hands every test unit the module's leg, and
  `verify_cache/recorder.py::_admission` judges that leg, with "a flake was suppressed" true for the whole
  verify). So one red test, or one flake rescue anywhere in the verify, stores no pass for any test of the
  module. Under A7 a test's pass is stored when: the test itself passed in a session that ran to completion
  (the report's test count equals the collected count, no timeout, no worker death, pytest's exit status
  "all passed" or "tests failed": the predicate the known-red subtraction uses, schedule plan 6.7, one
  definition); it was not rescued by a flake re-run (`FlakeSuppression.test_ids`), which includes a test
  that failed only under observation; it is not in the set of armed tests the dispatch hands the cache,
  which is empty until the schedule's leaf wires it; the rule above holds; and the module is not
  never-cache, the run was not trivial and the setting is not `off`. The plan's § Admission gains this
  paragraph; module, lint, type and tree units keep today's rule.
- **When a test's list changes** (a new recording, or a merge under the mark of A7.4), the passes stored
  under the old list are evicted. A changed test file or conftest moves the key at once (A4).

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
- **Every merge verify is treated alike** (ruled 2026-12-08). A train's verify, the solo re-verify and the
  gate re-verify all go through `merge_lane/post_merge_verify.py::run_post_merge_verify`, where the schedule
  computes its one selection per dispatch (schedule plan 6.4), so the per-file rule applies to them as to
  the lane's own verify. When the plan is unavailable there are no run reasons, so nothing replays: a
  consequence, not a restriction.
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
  run never becomes a module-level hit: `verify_cache/per_test.py::_wholly_replayed` is to be guarded (κ12).
- **A hole, and why it is latent.** The schedule's S9 was to be applied through
  `verify_cache/policy.py::decide`'s never-cache argument, which returns a miss that still carries a key,
  and `verify_cache/replay.py::_tests_decided_one_by_one` admits such a miss. Leaf κ8 closes it: under the
  per-test setting `off` no test is observed or keyed at a merge verify. Until then nothing can replay
  through it: `merge_mode` is `log` and no leaf sets it `on`.
- **A verify keys only the recorded tests of the files it runs,** at both roles. Today
  `verify_cache/replay.py::_test_decisions` keys every recorded test of a module (task 12825 measured 38 to
  47 s for 20,000 synthetic recordings). For the task role this keeps the cost small: a task verify runs
  changed test files, whose keys have moved, and guard files.
- **The setting.** `verify_cache.per_test_merge_mode: off | log | on`, default `off`, hot-reloadable. It
  governs the merge role's test units; `verify_cache.merge_mode` keeps governing tree, module, lint and type
  units; neither widens the other (ruled 2026-12-08). Under `log` tests are observed and recorded and
  passes are stored, and nothing replays. The table is the normative copy; section 14 rule 5 repeats it
  word for word. Where two rows fit a merge verify, the one lower in the table wins.

| The schedule's effective mode | Per-test setting `off` | Per-test setting `log` | Per-test setting `on` |
|---|---|---|---|
| `off`, or a project with no schedule | Nothing is observed or keyed. | Every test that runs is observed, a test that needs a recording is recorded, and admitted passes are stored. Nothing replays. No key match is counted by run reason: no file has one. | Refused when the config loads. |
| `log`, set in the config (record-only) | Nothing is observed or keyed. | As the row above, and key matches are counted by run reason; one in a file that would allow replay is a would-replay. | Refused when the config loads. |
| `on` | Nothing is observed or keyed. | As the row above, for the files the schedule runs. | A test whose key matches a stored pass replays if its file allows replay. Every other test of a file that runs is executed and observed, is recorded if it needs a recording, and its admitted pass is stored. |
| `log`, because the stop rule tripped the schedule | Nothing is observed or keyed. | As the record-only row. | As the record-only row: the dispatch may not replay. |
| `on`, while the per-test level is tripped | Nothing is observed or keyed. | As the `on` row's `log` cell. | As the `on` row's `log` cell: the dispatch may not replay, and the schedule keeps leaving files out. |
| `log` or `on`, and the plan is unavailable for this dispatch | Nothing is observed or keyed. | As the first row's `log` cell. | The same as `log`: nothing replays. |
| `log` or `on`, a merge verify on a remote host | Nothing is observed or keyed. | The remote host observes and keys no test, and no recording and no per-test pass comes from it, until the next amendment. | The same as `log`. |
| Any mode, a task verify | Not governed by this setting. `verify_cache.task_mode` governs it and stays `log`: nothing is observed, the recorded tests of the files the verify runs are keyed, every test runs, nothing replays. | The same. | The same. |

- **Refused when the config loads:** `per_test_merge_mode: on` unless `merge_test_schedule.mode` is `on`; and
  `per_test_merge_mode` other than `off` with `merge_mode: off` (the merge role's cache is then off before
  any read). The refusal names the fix.
- **The other switches.** The plan's decision 8 (three days of `log`) is the role's. The per-test level has
  its own window: fourteen days from the day the setting and the leak probe are both live, then pass marks
  (A7.9). The kill switch of the plan's § Audit still forces a miss at every level.
- **Remote hosts: nothing in this amendment.** The plan's rule A5.3, that the per-test level acts on the
  dispatcher only, stays (A7.4). The next amendment has these requirements, in order. First, observation: a
  remote host runs the observer and the tracer and returns what it saw, which needs `strace` and permission
  to trace on each verify host; today that is verified on the dispatcher only. Second, what stands in the
  way of storing a pass from a remote verify: a remote result carries no per-test outcomes (task 12335,
  pending, brings them back) and no per-leg "the session ran to completion", and once the schedule is `on`
  the remote's own module admission is refused, so nothing says which passes may be stored; and a pass
  stored from a remote verify would later replay in a local one, which is new for test units. Third, replay
  itself on a remote host: a list of tests to replay that travels as a file (a list of node ids can exceed
  the 131,072-byte limit of one command argument); a bound on the verdict's size; the clean-working-copy
  check (`verify_cache/replay.py::_working_copy_changes`) on the remote; and a counted fall-back when a
  mismatch runs everything (INV-4, a fall-back needs an alarm).
- **The known-red book.** A must-run file never allows replay. A book entry is cleared only at a move whose
  verify credited the file. Arming a check evicts its stored passes (section 14 rule 8).
- **Where the cache is not consulted.** A verify consults the cache, and so observes, only when its caller
  hands it a `CacheAccess` (`verify.py::_joined_cache_access`). The control run, the search, the batch scan,
  the flake gate's re-run and the subset replay hand it none; one test enumerates the callers that do.
- **After a redeploy** every per-test key changes (the orchestrator's code is in the key). Files that allow
  replay run on every verify unless replayed, so they re-earn their passes at the first verify afterwards.
  Recordings stay usable (A7.4).

### A7.8 When a replay was wrong: demotion, cause, fix, return

Leo ruled that a wrong replay demotes the one test, and on 2026-12-08 that replay leaks are counted apart
from the schedule's leaks, at an accepted rate of 0.5 per 100 landings. He asked how demoted tests are
tracked, how a leak is root-caused, how causes are tracked and fixed, and how a test returns.

- **Two counts.** The schedule's stop rule counts only its own leaks; its ruled text is unchanged (section
  14 rule 10). An episode in which a test replayed is a *replay leak*. The schedule's search classifies it
  and reports it to the cache, which demotes every replayed test of the episode and counts the episode
  once in the per-test level's own stop rule. Test units add nothing to the plan's decision 7 (two leaks in
  seven days), which keeps governing tree, module, lint and type units. This answers the plan's open
  question 8. The total accepted is the sum: 1.5 leaks per 100 landings, 1.0 the schedule's and 0.5 this
  level's.
- **The per-test level's stop rule** (`verify_cache/replay_stop.py`, pure; its state beside the demotions).
  The setting is the accepted rate of wrong replays per 100 landings, 0.5 as ruled. The trip count is the
  smallest number whose chance at that rate, in a trailing window of 300 landings, is at most the
  schedule's own false-trip chance (0.012): 6. Two trips: replay leaks in the window reach the sixth; or a
  replay leak has stayed unfixed for the schedule's `max_red_hours`. A trip returns only per-test replay to
  `log` and files one level-1 escalation; the schedule keeps leaving files out. The level re-arms itself
  when a full trailing window holds fewer settled per-test would-leaks than the trip count and no expired
  replay episode is open. No person is needed.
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
  passes are evicted, its recording is dropped, and it is never replayed; it is observed again whenever it
  runs. If the store cannot be read, nothing replays. `orchestrator verify-cache status` prints the count;
  the daily report lists every demoted test with its age and cause.
- **Finding the cause, mechanically first.** A demotion, or a per-test would-leak, queues a *leak probe*
  for that one test. The probe is a lane command of its own, `verify-cache-leak-probe`, which ends at once
  when nothing is queued and takes the oldest first. It gets each tree and its environment the way the
  schedule's search does: a throwaway worktree at the commit, provisioned as the gate provisions its own
  (`git_ops.py::GitOps.ephemeral_worktree`, as the batching plan's tree run uses it, task 11050, landed).
  Provisioning a tree took 99 s in the audit's narrowed confirm; a probe needs two trees, so about four
  minutes and one observed process. Its steps:
  1. Run the test alone at the first red commit, observed in full and with the whole process tree traced.
     If it passes, its failure depends on company or on something that is not code: class `passes_alone`.
  2. If it fails: compare what it used with what its dropped recording listed, among the paths that differ
     between the two trees of the wrong replay. If no changed input turns up: `unexplained`.
  3. If one does, observe the test the same way at the tree its replayed pass was earned at. The input
     absent there means it came into use at a landing that did not move the key: `stale_load_record` when a
     module's load record holds it, `key_too_narrow` otherwise. Present there means the gate's observation
     missed it, and the place the probe found it gives the class.

  | Cause class | Meaning | Whose defect | Returns by |
  |---|---|---|---|
  | `stale_load_record` | a module's loading began to use the input; the replay was decided on the record of its earlier content | none: the window A7.4 names | the list rule |
  | `key_too_narrow` | a definition the key's rule did not follow | tool | the list rule |
  | `incomplete_trace` | a child read it and its record was wrongly taken as final | tool | the list rule |
  | `before_observer` | read before the observer started | tool | the list rule |
  | `warm_recording` | the test uses it when run alone; in the gate's run an earlier test of the worker had done that work | the test, or the charging rules | the list rule |
  | `listing_residual` | an untracked entry of a listed directory | the test, or the checkout's hygiene | the test rule |
  | `passes_alone` | the failure does not reproduce alone: company in the process, the clock, the machine | the test | the test rule |
  | `unexplained` | fails alone, and no changed input was found | open | a re-run probe naming a class |

- **Tracking and fixing causes.** The probe's result is filed by the rule of A7.2: one task per cause site,
  so a second leak with the same cause joins the first task. The breakage itself, main being red on that
  test, is the known-red path's and has its own fix task.
- **Returning, with no person and no task writing the store.** The filing service reads each cause task's
  status.
  - *The list rule*: the cause task is done (or the cause is `stale_load_record`), the test has been
    recorded at a commit containing the fix, and the key from that recording differs between the tree its
    replayed pass was earned at and the verdict it replayed at. Those are the two trees of the wrong replay
    itself, so a difference is the proof that the new list holds what was missed.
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

- **What a verify leaves behind.** Each observed session writes what it saw to a directory outside the
  tree; the dispatcher reads it when the leg ends, stores recordings and load records, and keeps the raw
  observations for the daily report (retention: A7.18). Each test's measured duration is stored with its
  recording.
- **Three producers, one figure each.**
  - *The verify event* (κ11) carries what only a real verify can count: key matches by run reason, for all
    nine reasons, with their seconds (each test's last measured duration) and how many ran red; the
    would-replays among them, which are the matches in files that would allow replay; how many tests were
    observed in full, how many of those needed a recording and how many were the sample; tests on the
    widest key, by reason; the keying seconds; the rule version. Matches under the rotation and bound
    reasons are the deep form's reach at real verifies.
  - *The daily report* (A7.2; κ13) computes everything else from the kept observations, the verify events
    and the schedule's record: the share of tests whose key did not move, by test time and by count, for
    the key and for whole executed files, overall and by run reason; the four tables of A7.2; the alarm of
    A7.5; the share of key moves that only a load closure's side statements or a load record caused, which
    prices item 5 of A7.5; the tests marked "same key, different inputs" and how many were re-marked; for
    tests that ran both ways in the window, the ratio of their seconds observed in full to their seconds
    otherwise, which is the measured cost of observing at the gate; the share of merge verifies by host and
    by caller; demoted tests by cause; and whether phase H was live. It settles the event's red
    would-replays into per-test would-leaks, using the flake verdict and the main-red verdict of the same
    verify. Where a producer has not written it prints "no producer has written here".
  - *The per-test stop rule* (κ18, phase 3) holds settled per-test would-leak rows for its re-arm, beside
    the demotions.
- **Per-test would-leaks are the measured source for the expected cache-leak rate.** Each queues the leak
  probe of A7.8, demoting nothing.
- **Two biases of the `log` window, stated.** In record-only a `VALUE` file is credited at every move, so it
  is never bound-due and would-replays are counted on eight dispatches in eight: about a seventh high. And a
  test's seconds are those of its last run at the gate, which was observed.
- **The switch-on has pass marks,** Leo's to change, and is pre-authorised on them in the form he ruled for
  the schedule on 2026-12-06 (ruled 2026-12-08). A predicate with a daily re-check runs the report's
  `--turn-on-check`: on a pass the switch proceeds; a mark that is only late answers "not yet"; a mark that
  fails escalates to him and the level stays in `log`. The marks, re-derived for the producers above:
  1. fourteen days in `log` under the current rule version, counted from the day the setting and the leak
     probe are both live;
  2. over the window, the per-test stop rule would not have tripped on settled per-test would-leaks: fewer
     than six among the window's landings whose verify keyed tests. "Not yet" while a red would-replay of
     the window is unsettled;
  3. no per-test would-leak of the window is `unexplained` ("not yet" while a probe is queued);
  4. at the median dispatch, the would-replays' seconds exceed the keying seconds;
  5. the newest daily report is at most two days old and shows that the comparison of A7.4 ran (a count
     above zero of unchanged-key tests observed in full); and every row of "fails only under observation"
     has an owner task. "Not yet" for a late report and for a row still waiting behind the filing cap.
- **Two marks of the earlier draft go.** "The recorder's last run ended complete" had a recorder run to
  judge; there is none. "The audit's lag behind landings stays within one and a half times its baseline"
  guarded the offline lane against a four-hour daily pass; the report and the probe are minutes, and the
  census of phases W and H is the only long job this plan adds to the lane, for as long as it lasts.
- **The cost of observing is not a mark.** Mark 4 compares replay with the cost of deciding it. Whether
  replay is worth the cost of observing is the decision of A7.11, and the first milestone brings him its
  measured figure.
- **After switch-on** the nets are the bound, the known-red path and the per-test stop rule, with the audit
  second.

### A7.10 Resolved design decisions (continues the plan's list), and the text they change

20. **A refusal is a defect with an owner** (Leo, 2026-12-07). Four tables; enforcement and task 11957 go.
21. **A replay is not a run, and replay acts only where the schedule's file allows it** (Leo: the safe
    form). The deep form is a second step with its own switch and his decision.
22. **A wrong replay demotes the test and counts in the per-test level's own stop rule** (Leo, 2026-12-07
    and 2026-12-08), one episode once, at 0.5 per 100 landings: not in the schedule's stop rule and not in
    the plan's decision 7.
23. **One key: executed functions and the full closure of the names they refer to, with recorded
    fall-backs** (Leo, 2026-12-07 and 2026-12-08).
24. **A test is observed in its ordinary run at the gate; there is no separate recording pass** (Leo's
    proposal, 2026-12-08; his decision on its price, A7.11).
25. **Children are traced; nothing is inferred** (Leo's proposal, 2026-12-07).
26. **Work done once per process is charged to what did it:** a module's loading to the module, a wider
    fixture's to the fixture, everything else to the test.
27. **A pass is admitted per test, and never under a stale list.**
28. **The per-test key ignores the schedule's selection and nothing else** (not objected to by Leo).
29. **The task role stays observe-only** (not objected to by Leo). The ground of the plan's amendment A3,
    that the gate runs every unit a task-role replay skipped, stops holding once the schedule leaves files
    out.
30. **Each test's working directory is its own temp directory, on every run** (Leo), as its own phase.
31. **The cache is never consulted in a control run, a search, a scan, a flake re-run or a subset replay.**
32. **Observation never turns a verdict red.**
33. **The widest key is burned down by a ratchet**, and the largest sites by leaves of this plan (Leo's
    suggestion, 2026-12-08; written in unless he objects).

**Ruled or decided text of the plan that this amendment changes.**

| Where | Today | Under A7 |
|---|---|---|
| R-cache-1 (ruled 2026-09-19) | "a per-unit green replay under an identical spec hash and identical keyed inputs is evidence" | For a test unit under the schedule, "identical spec hash" reads "identical module command": the module's test command as planned for a full run. The cache still never narrows a plan; the schedule does, by its own ruling. |
| Decision 2; invariant I4 | "Spec hash in every key"; "Spec hash inequality ⇒ different key" | For a test unit the spec is the module command. Task-role and merge-role entries still never serve each other: the role is a toolchain input. |
| Decision 3 | registry, policy, events, audit and kill switch are tier-agnostic | Admission is per test for test units. The kill switch does not count test units. |
| Decision 5; § Per-test tier (DF), first bullet | "Observed keyable inputs, declared unkeyable inputs ... a mandatory marker. Observation runs on the audit lane, so the gate and the task leg never pay the tracer"; "Recording runs on the audit lane only" | Observed inputs; a refusal is a defect with an owner; the marker is an owned opt-out; observation includes a tracer around each child. Observation runs at the merge gate, on verifies the dispatcher runs, at the price of A7.4. The task leg still pays nothing. |
| Decision 7; open question 8 | two attributable leaks in seven days disable the cache; each charged test unit counts | Test units do not count. Open question 8 is answered; its ticket closes at decompose. |
| Decision 8 | "Log mode three days, then rely on the audit" | For the merge role's test units: fourteen days in `log`, then pass marks; afterwards the bound and the known-red path, with the audit second. |
| Decision 12 | "Registry is derived state ... deleting it is a cold start" | Still true of the registry. Demotions live in their own store. A verdict whose record is gone classifies as unsettled. |
| Decision 15; amendment A3 | "the task role may go `on` before ε" (ε is the plan's audit leaf, task 5655); "Recording runs as its own lane command" | Both withdrawn. The task role stays `log` until decision task τ. The merge role's test units have their own setting. The lane command `verify-cache-record` is retired. |
| Decision 17; A5.3 | the per-test level is dispatcher-host-only | Unchanged. The next amendment changes both. |
| § Goal | "task-leg post-rebase re-verify demand ... falls by 3 to 5 h/day at the per-test tier"; "a further 0.5 to 2 h/day" | Both withdrawn; A7.1 replaces the merge figure. A task-role turn-on needs: the rule that a file with a task-replayed test counts as changed at that request's merge verify; a record of task replays against a landing; and Leo's ruling on gate 7254. |
| § Per-test tier (DF); § Units, row "test" | declared unkeyable inputs; "spec hash keeps their entries apart"; the row's key inputs | A7.2 to A7.5. The role in the toolchain identity keeps the entries apart. |
| Boundary row 17; open questions 2, 4 and 7 | enforcement; a recording's expiry after 30 days; the audit lane's wall with the tracer on; the per-test tier on remote runners | Row 17 withdrawn. 2 and 4 fall away with the separate pass: a recording has no age, only a key that has or has not moved. 7 is the next amendment. |

**Considered and priced.**

- *A separate daily recording pass* (draft 5): one process per test file on the offline lane, at least 7
  to 12 CPU-hours a day and none on the merge path. Not adopted, on Leo's question: it records tests that
  did not need it, leaves a list up to a day older than the pass stored under it, and needs its own budget,
  age rule and order check. It is the alternative in A7.11.
- *A recording usable only while every input it lists is unchanged.* Priced under the separate pass at a
  fall from 87.9% to 32% of tests replaying (`plans/verify-result-cache-prd.evidence/strict-rule/`).
  Recording in the ordinary run gives the same property without that price (A7.6).
- *Charging executed code to every test of the file.* The share falls from 87.9% to at most 87.6% (only
  sampled tests could be united; computed ad hoc from the sample's arrays, no script kept, so the evidence
  report marks it not reproducible). Not adopted: such dependence is a test defect and the comparison of
  A7.4 finds it. It is the simpler sound alternative if the first milestone finds the comparison too weak.
- *Stopping the key at one or two import steps:* 87.7% and 84.5% against the closure's 83.4%. Not adopted:
  neither is the closure for 94% of tests.
- *Keying by import surface as a first step*, and *hashing files of the machine or the user into the key*:
  not offered; the first reaches 60.7%, the second is never complete.

### A7.11 What Leo has ruled, what is written in, and what is still his

**Ruled on 2026-12-07.** Reopen the schedule's cache-off rule for the per-test level. Safe form now, deep
form second behind its own switch, decided by him once observe-only data has priced it. A wrong replay
demotes the one test. Keys narrowed to the definitions a test's executed code refers to, with a logged wide
fall-back and milestones to review leaks and fall-backs. A temp working directory per test on every run.
The recorder off until the rebuild lands (done). Task 11957 retired and task 7254 re-pointed in the same
step. Not objected to: the per-test key drops only the schedule's selection; task verifies stay
observe-only; the schedule's turn-on is not held for any of this, so its task 12446 gains no dependency on
a leaf of this plan. Proposed by him: trace every child process.

**Ruled on 2026-12-08.**

- Replay leaks and the schedule's leaks are counted separately, and the accepted rate of wrong replays is
  0.5 per 100 landings (A7.8). Per-test replay switches itself off at the sixth wrong-replay episode in a
  trailing 300 landings. With the 1.0 he accepted for the schedule's own leaks, the total accepted is 1.5.
  Nothing in the schedule plan's stop rule changes.
- No special case for a train's verify, the solo re-verify or the gate re-verify: they get the schedule's
  selection, and replay, like any merge verify (A7.7).
- The alarm for one site that widens a module's keys is at 10% at the most (A7.5).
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
- Not objected to: one leak is one episode; the report joins `docs/quality-findings-contract.md` as an
  instrument with two departures; the opt-out marker names an owner, and a test demoted three times is
  given it by a filed task; demotions are kept in their own store; this amendment is a file of its own with
  its evidence committed as a record.

**Written in unless he objects.**

0. *The key covers the full recursive closure of names, built once for the code base* (A7.5). His
   proposal of 2026-12-08, put as a question; adopted here after it was priced. Against draft 5's key,
   which followed two import steps, it costs about one point (83.4% against 84.5% of keys holding still,
   before fall-backs; counts of tests on the sample) and is sound to any depth: for 94% of sampled tests
   the closure runs three to six steps deep. *If he objects:* A7.5's rule returns to draft 5's two steps
   with the fall-back kinds the closure absorbed, and leaf κ6 builds no whole-code-base graph.
1. *Fall-backs are burned down by a ratchet, and the largest by this plan* (A7.5). A guard test holds the
   list of the places where the key cannot follow a lookup and falls back to its widest form; the list can
   only shrink, unless a change adds an entry that names its task. The ten largest places, and a test
   guard that wraps every `orchestrator` test, are fixed by eight leaves before the `log` window starts.
   The rest are listed by the daily report and filed as owned defects, largest first. Why: as the code
   stands 72% of sampled tests are on the widest key and 47% to 68% of keys hold still at a merge verify;
   with those places fixed, 17% and 76% to 80%; the ceiling is 83% (counts of tests on the sample, not test
   time). *What it changes:* his ruling of 2026-12-07 that such patches are decided at the milestones. The
   first milestone then reviews the pace of the burn-down instead of choosing patches. *If he objects:*
   leaves β0 to β7 and κ15 are not filed, the table "on the widest key" stays as a report, and the first
   milestone decides on the figures as the code stands.
2. *Only imports that can run for a test are followed out of its test file and conftests* (A7.5). The
   cautious reading follows every import those files make, including ones inside fixtures the test never
   used and ones that exist only for the type checker. Price of the cautious reading: 3.6 points (79.8%
   against 83.4% of keys holding still, before fall-backs). *If he objects:* one rule in the source model
   changes, and every figure of A7.5's last table falls by about that much (the range to plan on as the
   code stands was not priced for it).
3. *Every run checks the recording, and one unchanged test in fourteen is observed in full* (A7.4). It
   replaces the second, reversed recording of a sample of files. A test whose key held still but whose
   inputs differ from its recording is listed as a defect and keyed on everything seen for it. Price: one
   fourteenth of 13 points on the tests whose key held still. *If he objects to the sample:* the setting
   is raised or set to "none"; the comparison of executed functions costs nothing extra and stays.
4. *A test that fails while observed is judged by the flake gate's unobserved re-run, and a test session
   that breaks off while observed is run once more unobserved* (A7.4). So the observer cannot block a
   merge by itself. Price: the re-runs, on failures and broken sessions only. The first half uses the
   re-run the gate already makes. The second half is new behaviour at the gate: today a session that
   breaks off holds the merge red. *If he objects to the second half:* a broken observed session stays
   red as today, and the alarm (three in a day) is the only net.
5. *A module's load record made for an earlier content of its file stands in for one verify* (A7.4). The
   record says what loading a module did. When the file changes, its new record exists only after a
   session has loaded it, which is normally the same verify. Price of closing that window: either every
   test that imports a changed file runs (at best the 60.7% key), or a check inside the session before
   tests are deselected, which is not designed. *If he objects:* the in-session check becomes a leaf
   before the `log` switch.
6. *The observer starts when its plugin is imported, and a guard test keeps first-party imports below that
   line* (A7.4). What loads before it is listed in the report and keyed whole. *If he objects:* the
   alternative is a start-up module on every verify's path, which changes every key once.
7. *A name patched through a literal string is followed like an import* (A7.5, `patched_by_string`). Put to
   him in the earlier draft; his answer is awaited. He ruled that such patches wait for the milestones;
   this one is in early because the route is known and adding it later changes the rule version. *If he
   objects:* the row leaves the table and such a test's patched name is not in its key until μ1.

**Still his.**

| Decision | Recommendation | If set otherwise |
|---|---|---|
| **Recording in the test's ordinary run at the merge gate, or a separate daily pass.** His proposal of 2026-12-08; the price is new to him. | Record in the ordinary run. It records exactly the tests that had to run, a pass is never stored under a stale list, and seven mechanisms of the separate pass go (A7.4). Its price is on the merge path, in the table below. | The separate daily pass as draft 5 had it: one process per test file on the offline lane, a daily budget, an age limit on recordings, a reversed-order sample. A7.4, A7.6, phase 1 of A7.16 and section 14 rule 12 return to that form; the key, the ratchet and phases W, H and 3 are unaffected. |
| **A tool rule for names that are constants.** A lookup whose name comes from a module-level string constant, a loop over a literal tuple, or `__dict__['literal']` is read as a literal and followed (A7.5). | Not now. The named leaves fix the same places in the code, and the rule's effect together with them is not measured. Priced alone, on the code as it stands: 43.6% of tests on the widest key instead of 72.3%, and 63.5% to 74.6% of keys holding still; `orchestrator` unchanged. Decide at the first milestone, on the pace of the burn-down. | Adopted now: it lands with the key (leaf κ6), and leaf β1 and two of β2's three sites are no longer needed. Adopted after the `log` window has started, it changes the rule version and restarts the fourteen days. |

*The price of recording in the ordinary run.* Rules and derivation: A7.4, "What it costs".

| | CPU a day | On the merge path | Against it |
|---|---|---|---|
| Recording in the ordinary run | about 1 to 2 CPU-hours with the schedule on; about 4 to 5 while the schedule only records | about 3 to 4 points of a full run's test-seconds at each dispatcher-run merge verify, a fifth more CPU in its test legs | measured at three workers, not the gate's eight; the share of tests that need a recording (60% to 80%) is arithmetic |
| The separate daily pass it replaces | at least 7 to 12 CPU-hours, in the background | none | a list up to a day older than its pass; up to four hours of the offline lane a day |
| What the safe form saves | | 1 to 3 points at one request per verify; 10 to 12 in batches of eight | arithmetic from the schedule's evidence, assuming half of the eligible test-seconds replay |

At one request per verify the recording costs as much on the merge path as the safe form saves there, or
more. It pays in batches of eight, where the saving is 10 to 12 points, and under the deep form. The lever
on the price is the access observer: 13 of the 16 points, and today a set of Python-level wrappers.

### A7.12 Pre-conditions (adds to the plan's § Pre-conditions for activating)

- Section 14 of the schedule plan, committed with this amendment.
- Landed, relied on: tasks 13024 (the observer's re-entrancy guard), 13049 (per-test audit attribution),
  12802 (one interception layer), 12426 (the schedule's planner and store), 11050 (the batching plan's
  tree run), 5655 (the audit), 13119 (the old recorder switched off).
- Pending, with real dependency edges: the schedule's tasks 12427 and 12428 (the seam); 12439, 12440 and
  12446 (phase 3).
- **The November study's precondition.** The test-selection study
  (`plans/portfolio-review-2026-11-01/followups/test-selection.md` §0, ruled 2026-11-04) named the per-test
  level as the operating point at the merge gate, "in log mode first, and `on` only once the main-tip sweep
  has a real red path and the main-red hold exists". The sweep was ruled off on 2026-11-29 and the
  schedule's known-red path takes the hold's place. The precondition holds in that form by construction:
  `per_test_merge_mode: on` is refused unless the schedule is `on`, which is refused unless the known-red
  path and its search are on.
- No new third-party substrate. Verified present on the dispatcher's interpreter, CPython 3.13.9:
  `sys.monitoring` with tool ids free and the start, resume and throw events; `sys._current_frames`.
  Verified earlier: `git ls-tree` for names, entry types and a gitlink's commit; `strace` 6.8 with
  `ptrace_scope` 1 on the dispatcher; `flake_debt_drain.py` and `curator_submit.py`; predicate tasks with
  re-check and the generic gate runner; the reload step (task 13004) and the single-unit redeploy (task
  13015); the one-file-per-entry ratchet form (`orchestrator/tests/merge_lane_ratchet_raises/`).
- Not on main, built here: the two tree readers; `verify_cache.per_test_merge_mode`; the source model and
  the definition graph; a caller for `Registry.prune`, which has none.
- **Not verified, and probed first by the leaf that needs it:**
  - that `strace` works from inside the dispatcher's own merge verify. The pilot ran it from a shell on
    the same host. κ4's first step probes it in a real merge verify's environment;
  - that ptrace works inside a task agent's sandbox or on a remote verify host. So every test that needs
    the tracer is of cost class `host` (`docs/test-cost-classes.md`) and runs on the offline lane, never at
    a gate. A leaf that builds on the tracer cannot rely on its own verify: κ4's and κ19's first step
    probes ptrace in the agent's sandbox and stops with a blocker if it is refused, and a predicate after
    each waits for a green pass of the lane's `cost-class-off-gate` entries at a head containing the leaf;
  - that `multiprocessing`'s spawn and fork-server start methods reach `_posixsubprocess.fork_exec`
    through the binding κ4 wraps, on CPython 3.13 and 3.14;
  - `sys.monitoring` on the CPython 3.14 interpreters some worktrees use.

### A7.13 Cross-PRD relationship (adds rows to the plan's table)

| Other PRD / task | Direction | Seam mechanism | Owner | Status |
|---|---|---|---|---|
| `plans/rotating-merge-test-schedule-prd.md` | consumes | whether a file allows replay, per dispatch, and its record per file | the schedule (task 12427, or its follow-up leaf A2b) | pending |
| the same | produces | the allowance into `verify_cache/replay.py::plan_replay`; a match honoured only where allowed; the key without the exclusions | this plan (κ12) | phase 1 |
| the same | produces | which files had a replayed test at a verdict; "did this test replay at this verdict", with the marker | this plan (κ11, κ12); consumed by the schedule's leaf C4 | phase 1; C4 phase 3 |
| the same | consumes | the report of a replay episode from the search; whether the schedule is tripped; the armed tests | the schedule (leaf C4) | phase 3 |
| the same | produces | demotion and the eviction at arming (κ17); the per-test level's own stop rule and tripped state (κ18); `report_replay_episode` is called by C4 | this plan | phase 3 |
| the same, task 12446 | none | no edge either way (section 14, "Why task 12446 needs no edge") | not applicable | ruled: the turn-on is not held |
| Task 7254 (gate on widening the task-verify floor) | re-pointed | depends on decision task τ instead of task 11957 | this amendment, at decompose | Leo ruled 2026-12-07 |
| Task 11957 | retired | none | cancelled with 7254 re-pointed in the same step | Leo ruled 2026-12-07 |
| Tasks 12332, 12335 (per-test outcome store; remote outcomes) | consumed by the next amendment | per-test outcomes of a remote verify | those tasks | pending |
| `docs/quality-findings-contract.md` | amends | the daily report as an instrument, two departures | this plan (κ14) | not objected to by Leo |
| The next amendment (remote hosts observe and replay; the deep form) | produces for | the event's key matches by run reason; the daily report | drafted from this amendment's commit; brought at μ1 | ruled 2026-12-08 |
| Tasks 12825, 12707 (keying cost, stored input lists) | absorbed | lists interned and stored once; a verify keys only the files it runs | this plan (κ5, κ7, κ8) | close at decompose |
| Tasks 12729, 12706, 12737, 12738, 12735 | superseded or absorbed | load records; the list of what loads before the observer; enforcement retired; the classifier leaves the plugin | this plan (κ1, κ2, κ3, κ16) | close at decompose |
| Tasks 12710, 13026 (held follow-ups that edit the plugin) | ordered | same file as κ1 to κ4 and κ16 | at decompose both gain a dependency on κ16 and are re-read against the rewritten plugin | keep |
| Tasks 11848; 8396, 8397 | parallel | none | unchanged | keep |
| Ticket `tkt_0RXVH85F5FCJCH4FHGFMJG33VG` (open question 8) | answered | A7.8 | this amendment | close at decompose |

### A7.14 Contract additions (B+H)

```
# verify_cache/tree_objects.py
async def directory_entries(repo, tree, path) -> tuple[tuple[str, str], ...] | None   # (name, entry type)
async def gitlink_commit(repo, tree, path) -> str | None

# verify_cache/source_model.py (new; the one home of function and statement naming and hashing)
RULE_VERSION: int
def model(source: bytes) -> SourceModel                     # functions, defining and side statements, imports
def fallback_sites(model) -> tuple[Site, ...]               # (path, qualified name, reason); the guard reads it

# verify_cache/definition_graph.py (new)
async def graph(tree_reader, load_run: frozenset[FunctionRef]) -> DefinitionGraph   # per-file parts cached
class DefinitionGraph:                                                              # by object id
    def closure(self, entry: ClosureEntry) -> Closure       # one hash; whole files; fall-backs (reason, site)
    def load_closure(self, files, executed, lazily_loaded) -> tuple[str, ...]

# verify_cache/keys.py
@dataclass(frozen=True)
class RecordedInputs:                                       # only what cannot be known without running;
    seconds: float                                          # stored in a new table with a format number
    test_file: tuple[str, str]
    conftest_chain: tuple[tuple[str, str], ...]
    functions: tuple[FunctionRef, ...]                      # (path, qualified name), fixtures' included
    data: Data                                              # reads, listings, pins, children's files
    lazily_loaded: tuple[str, ...]                          # modules seen to start loading during the test
    made_under: KeyParts                                    # tree part, rule version, toolchain less its
    marked: bool                                            # orchestrator code; "same key, different inputs"
@dataclass(frozen=True)
class LoadRecord:                                           # one per (path, object id) or (package, toolchain)
    functions: tuple[FunctionRef, ...]; data: Data; refusals: tuple[str, ...]
def per_test_spec(run: PlannedRun) -> str                   # changes only a run of kind SCHEDULED
def test_unit_key(nodeid, recorded, graph, load_records, tree_reader, run, toolchain) -> UnitKey | None
def needs_recording(recorded: RecordedInputs | None, now: KeyParts) -> bool

# df_verify_cache_plugin.py: what the dispatcher hands an observed session, as one file
ObservationEntry: decision (hit | would_hit | miss), key, evidence_event_id,
                  observe (functions | full), expected_functions (a digest, or none)

# verify_cache/replay.py: what a merge dispatch hands the cache
class NoSchedule: ...                                       # observed and keyed; no counts by run reason
@dataclass(frozen=True)
class KeyOnly:                                              # observed, keyed and stored; no replay
    reason: str                                             # plan unavailable
@dataclass(frozen=True)
class Allowance:
    allows_replay: Mapping[str, bool]                       # per file that runs
    armed: frozenset[str]                                   # tests whose pass is never stored; empty until C4
    may_replay: bool                                        # the schedule's fact, set by the dispatch: false while
    why_not: str | None                                     # the schedule is tripped. The cache adds its own
                                                            # per-test tripped state, false until κ18 wires it
async def plan_replay(..., allowance: NoSchedule | KeyOnly | Allowance | None)   # None: a task verify
def replayed_files(record: CacheRecord) -> frozenset[str]

# verify_evidence.py
class PerTestTally: ... by_reason: Mapping[str, ReasonTally]   # key matches, the would-replays among them,
                        observed_in_full: int; needed_recording: int; sampled: int   # seconds, ran red; nine
                        widest_key: Mapping[str, int]; keying_seconds: float; rule_version: int   # reasons

# verify_cache/registry.py
async def replayed_at(verdict_sha: str, nodeid: str) -> bool | None    # None: the verdict's marker row is gone

# verify_cache/demotion.py (new; the only writer of the demotions store)
class CauseClass(StrEnum): STALE_LOAD_RECORD, KEY_TOO_NARROW, INCOMPLETE_TRACE, BEFORE_OBSERVER,
                           WARM_RECORDING, LISTING_RESIDUAL, PASSES_ALONE, UNEXPLAINED
async def report_replay_episode(store, registry, episode: ReplayEpisode) -> None   # called by the schedule's
                                                            # search: demotes each replayed test, counts once
async def demote(store, registry, nodeid, leak: LeakRecord) -> Demotion | None   # None: already demoted
async def evict_armed(registry, nodeid) -> int
async def record_cause(store, nodeid, cause: CauseClass, site: str, cause_task_id: str | None) -> None
async def record_probe(store, verdict_sha, nodeid, result: ProbeResult) -> None   # demotions and would-leaks

# verify_cache/replay_stop.py (new; pure). Config: verify_cache.per_test_stop
@dataclass(frozen=True)
class ReplayStopRule:
    wrong_replays_per_100_landings: float = 0.5; window_landings: int = 300; false_trip: float = 0.012
def trip_count(rule) -> int       # 6 at the defaults
def decide(episodes, would_leaks, open_episodes, tripped, rule, max_red_hours, now) -> TripReason | Literal['rearm'] | None
async def returnable(store, nodeid, new_recording, tree_reader, cause_task_done: bool) -> bool
```

**Bounds** (estimates, each with its rule).

- *What a dispatcher hands a session*: one entry per recorded test of the files that run, about 150 bytes
  each, as a file; about 7 MB for a full `orchestrator` run. A session returns a function set only for a
  test observed in full or one whose digest differs.
- *The per-test lists on a verify event*: at most 50 entries each with an overflow count, about 15 KB per
  module unit; the counts that consumers need are fixed-size.
- *Consumed rows.* A row for a test unit stops copying the entry's input list (4.3 KB on average for the 385
  test entries in the registry on 2026-12-07) and is about 0.4 KB. Rows and markers are kept for the newest
  32 moves of main, and longer while a known-red entry whose range reaches further back is open (C4 hands
  the prune the oldest commit still needed). Assuming test-seconds spread evenly over the 131,578 tests of
  the nine sampled modules and half of the tests in files that allow replay replaying: about 0.7 MB a
  verdict at one request and 20 MB in all; about 6 MB a verdict in batches of eight, under 200 MB in all.
- *Stored passes*: at most two per test and role, about 0.3 KB each: about 80 MB for every test at the
  merge role. *Recordings*: function references are interned; about 1.5 KB a test, about 200 MB in all.
  Load records are stored once per module content. Closures are not stored.
- *Not estimated:* the graph's size on disk (211,056 nodes and about as many edges), and the kept
  observations (open question 9).
- `Registry.prune` has no caller on main today. The daily report calls it.

Invariants added to the plan's list:

- **I11.** A pass is stored only for a test that ran and passed in the verify that stores it, under a key
  built from a list observed in that run or unchanged, input for input, since the run that observed it.
  Observing stores no pass.
- **I12.** No test replays outside a file that allows replay, at a dispatch that may replay. `NoSchedule`,
  `KeyOnly`, a dispatch that may not replay, an unreadable demotions store and a test without a recording
  all mean no replay.
- **I13.** Under `per_test_merge_mode: off` no test is observed or keyed at a merge verify. A verify keys
  only the recorded tests of the files it runs.
- **I14.** A test's pass is admitted on that test's own outcome in a completed session; never for a test
  that replayed, was rescued by a re-run, or is armed.
- **I15.** The observer performs no audit-visible file open between a test's setup and its teardown.
- **I16.** A test is recorded only if every process start the observer saw went through a wrapped route and
  has a final trace.
- **I17.** The naming and hashing used to name an observed function, to key a definition and to find a
  fall-back site are one module; a stored pass is matched only under the rule version that made its key;
  and a test pins that version to the module's output.
- **I18.** The dispatcher writes a marker row for every merge verdict while the per-test setting is not
  `off`, before the verdict returns (as I6 does for consumed rows). A verdict whose marker is gone is
  "missing", never "nothing replayed".
- **I19.** `verify_cache/demotion.py` is the only writer of demotions; no task writes the store. A demoted
  test is never replayed, is not demoted again until it has returned, and at its third demotion is given
  the owned opt-out by a filed task.
- **I20.** The report command exits non-zero only when it could not read what verifies wrote. A test that
  fails under observation is a row.
- **I21.** A reader that meets a recording table of a format it does not know skips it and keys nothing
  from it.
- **I22.** While a test is marked "same key, different inputs", observations of it are merged into its
  recording, never substituted. The mark is lifted only by a full observation equal to the merged list, and
  at a third mark only by its task.
- **I23.** A replay leak is counted per episode, once, whatever the number of its tests or detectors, in the
  per-test level's own stop rule and never in the schedule's.
- **I24.** The tracer never changes what a test's own call returns or what it passed.
- **I25.** Observation never turns a verdict red: a test that failed while observed in full is judged by an
  unobserved re-run, and a session that broke off while observed by an unobserved run of its leg.
- **I26.** The per-test stop rule is pure; its rows and its tripped state are restored from the demotions
  store after a restart, and a trip switches off per-test replay only.
- **I27.** A fall-back site of the widest key exists only with an entry in the guard's list, and an entry
  added after the guard landed names a task.
- **I28.** Work done while a module loads is charged to that module or package, never to the test or the
  file that triggered the load.

### A7.15 Boundary-test sketch (adds rows; the integration gate's signal)

Rows that need the tracer (34 to 38, 69 and the probe's row 62) are tests of cost class `host` and run on
the offline lane.

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 26 | a listing is keyed by names | t lists `pkg/`; one change adds a file under `pkg/sub/`, another adds one in `pkg/` | first change: t's key is unchanged; second: it moves |
| 27 | the top directory can be listed | a library lists the repository root while a test file's import loads it | the tests are recorded; adding a top-level file moves their keys |
| 28 | a submodule is keyed by its pinned commit | t lists a submodule directory; t2 probes the submodule's own path | moving the gitlink moves both keys; nothing else does |
| 29 | tool caches and empty probes are not inputs | t globs a directory that holds `__pycache__`; t2 searches a `PATH` directory for a program that is not there | both are recorded |
| 30 | a file of the user is a test defect | t reads a file under the home directory; t2 reads `/etc/nsswitch.conf` | t is refused and its site is one row of "depends on what it should not"; t2 is recorded |
| 31 | a module's loading is the module's | in one worker: file A lists the user's home directory when imported, test file B imports A, test file C imports neither | A's and B's tests are refused with A as the site; C's are recorded |
| 32 | a library's work is the package's | in one worker: test files D and E both import a package whose import lists the repository root once | the listing is in the package's load record; adding a top-level file moves the keys of D's and of E's tests |
| 33 | what loads before the observer is listed | a conftest imports a first-party helper above the plugin's import | the helper is listed "loaded before the observer" and keyed whole for every test of the process; the guard test fails for it unless it is on the closed list |
| 34 | a child is traced | t starts a shell that runs a tracked script, which reads tracked file f | t is recorded; changing the script or f moves t's key |
| 35 | every start route is covered or refuses | tests that start a child through `subprocess`, `os.posix_spawn`, `os.system` and `multiprocessing` (spawn); tests that call `os.fork` and `os.execv` | the first four are traced and recorded; the last two are refused and listed under "the tool cannot see" with the route |
| 36 | a record that is not final refuses | t starts a child that outlives its teardown by more than the one-second wait; a fixture serving two tests starts a server that it stops at the end of the session | t is refused with the reason; the server is charged to the fixture's tests, which are recorded |
| 37 | the test's view of its child is unchanged | t asserts on `Popen.args`, the exit status, a signal and a timeout of its child | t passes under the tracer |
| 38 | a program that cannot be traced | t, observed in full, starts a program that uses ptrace | t fails under the tracer and passes in the unobserved re-run; the verdict takes the re-run; t is a row of "fails only under observation", is not recorded and stores no pass |
| 39 | a wider fixture's work is the fixture's | a session fixture reads f in its setup, which runs in t1, and g in its teardown, which runs in t9; t5 of another file can see the fixture | f, g and the functions of both halves are in the key of every test that can see the fixture |
| 40 | only tests that need it are observed in full | a verify runs t1 (no recording), t2 (key moved), t3 (key unchanged, not in the sample), t4 (key unchanged, in the sample) | t1, t2 and t4 are observed in full; t1 and t2 are recorded; t3 has its function set compared; the event counts 3, 2 and 1 |
| 41 | functions an earlier test started | a generator started in t1 is closed in t2; a thread started in t1 is still inside a function when t2 starts | both functions are in t2's set |
| 42 | same key, different inputs | t's key did not move; its function set differs from its recording, because a memoised helper was cold this time | t is marked and listed with the entries that differ; its recording becomes the merged list and its old passes are evicted; a later full observation equal to the merged list lifts the mark; at a third mark it stays until the task is done |
| 43 | the closure | t executes `a.f`; `a.f` refers to `a.K` and, without calling it, to `b.g`; `b.g`'s signature names `c.T`; `c.T`'s base is `d.Base` | editing the body of `a.h2` or of `b.g`: unchanged; editing `K`, a side statement of `a`, `b.g`'s signature, `c.T`'s body or `d.Base`'s fields: the key moves |
| 44 | a new reference is followed | a landing changes `a.K` to refer to `e.L`, in a file t never touched; a later landing changes `e.L` | the key moves at both landings |
| 45 | only imports that can run | a conftest imports X under a type-checking guard and inside a fixture that t does not use and t2 does | a change to X leaves t's key and moves t2's |
| 46 | a fall-back is sound and visible | `a.f` does a computed `getattr`; `c.m` is `lru_cache`d and referred to but not run | t is on the widest key: its key moves when the import surface of any file of its load closure changes, and not for an edit to the body of an unexecuted function there; an edit to `c.m`'s body moves t2's; the event and the report carry reason and site |
| 47 | the ratchet | (a) a change adds a computed lookup to a first-party function; (b) the same with an entry file naming its task and a reason; (c) a change removes a site and leaves its entry | (a) the guard fails naming the site; (b) it passes; (c) it fails naming the stale entry |
| 48 | an older reader skips a newer format | recordings written in the new table; a reader built before it | the reader keys nothing and raises nothing |
| 49 | a rule version separates stored passes | a pass stored under version n; the keyer at version n+1 | no match; t runs and is observed in full once; the event carries n+1 |
| 50 | a pass is admitted per test | a module's run has one failing test, one test rescued by a flake re-run, one test in the armed set and one test whose child record was not final | every other passing recorded test stores a pass; those four store none |
| 51 | a pass is never under a stale list | a landing makes t read g; its verify runs t, whose key moved | t is observed in full in that verify; the pass is stored under a key that holds g; a later change to g moves the key |
| 52 | off means nothing is observed or keyed | recordings present; `per_test_merge_mode: off` | no per-test unit on a merge verify's event; no session is observed |
| 53 | refused combinations | `per_test_merge_mode: on` with the schedule in `log`; `log` with `merge_mode: off` | the config does not load; the message names the fix |
| 54 | replay only where the file allows it | schedule `on`, per-test `on`; F runs for `VALUE`, is not bound-due and not on its rotation turn; G is `VALUE` on its rotation turn; every key matches | F's tests replay and F is not credited; G's tests run, store passes, and G is credited |
| 55 | no plan, no schedule, a tripped schedule | per-test `log` or `on`: (a) the plan is unavailable; (b) the schedule is off, per-test `log`; (c) the stop rule has tripped the schedule, per-test `on` | (a) and (b): tests are observed, keyed and passes stored, nothing replays, no match is counted by run reason; (c): the dispatch may not replay, and would-replays are counted |
| 56 | the key ignores the selection only | a pass for t earned in a scheduled verify that left out files X; a later one leaves out Y; a narrow gate's verify | t replays in the second; the narrow verify computes another key |
| 57 | the event counts by reason | a `log` verify with key matches in a `VALUE` file that would allow replay and in a file on its rotation turn, one of which ran red | `by_reason` holds both reasons with matches, seconds and the red one; only the first file's matches are would-replays; the capped lists overflow without losing a count |
| 58 | a verdict where nothing could replay is not "missing" | the cause landing was verified on a remote host, or under the per-test setting `off` | `replayed_at` answers "did not replay", from the marker or from the setting on the event; the search classifies "ran and passed" |
| 59 | a wrong replay is one replay leak | thirty tests replay at a landing that broke them; their file then runs on its bound turn | one episode, counted once in the per-test stop rule; all thirty demoted, their passes evicted and recordings dropped; the schedule's count and the plan's decision 7 streak are unchanged |
| 60 | a demotion is not repeated | the audit, at a later head, charges a test the search has already demoted | no second demotion; the count stays 1 |
| 61 | a missing record is unsettled | the registry is deleted between the landing and the search | `replayed_at` answers "missing"; the search classifies unsettled; the demotions store is intact |
| 62 | the probe names the cause | t replayed through a change to f. (a) a module of t's load closure began to read f at that landing; (b) t read f through a child at the tree its pass was earned at; (c) t reads f when run alone at that tree, and the gate's recording lacks it; (d) t passes when re-run alone at the first red commit; (e) t fails alone and no changed input is found | (a) `stale_load_record`; (b) `incomplete_trace`; (c) `warm_recording`; (d) `passes_alone`; (e) `unexplained`; one cause task per site; a second test with the same cause joins it |
| 63 | the list rule | t demoted with `key_too_narrow`; the cause task is done; t recorded at a commit with the fix | t returns when its new key differs between the tree its replayed pass was earned at and the verdict it replayed at, and not before |
| 64 | the test rule | t demoted with `passes_alone`; the cause task is done | t returns when its own function or a fixture it uses has changed; an edit elsewhere in its file does not return it |
| 65 | no test is left stuck | t is demoted a third time; u's cause task has been done for seven days and u has not returned | for each, one task is filed that marks the test with the owned opt-out, and one level-1 escalation names it; neither is recorded while marked |
| 66 | arming evicts | t has a stored pass; the audit arms t | t's stored passes are gone |
| 67 | the report's outcomes | an observation file that cannot be read; a day whose only news is tests failing under observation; a day with no dispatcher-run verify | exit non-zero; exit 0 with rows; exit 0, the last tables and "nothing new" |
| 68 | rows become tasks without a flood | a report's tables hold 40 sites, three of which already have tasks and two of which a leaf of this plan owns | ten new tasks, the largest by test time, each with the finding key of its site; the five are not filed again; 25 "not yet filed" |
| 69 | a child's read of a user file is one site | 200 tests whose `git` children read the user's git configuration | one row and one task, naming the program and the path |
| 70 | an owned opt-out | a test marked `repo_state` naming a closed task | the test is not recorded; the report flags the mark |
| 71 | a patch by string is followed | t calls `mock.patch('pkg.mod.attr')`; t2 builds that string at run time | t's key holds `attr`'s defining statement in `pkg/mod.py`; t2 is on the widest key |
| 72 | the tracer is tested where it can run | κ4 lands; the gate deselects its `host` tests | the next leaf starts only after a green pass of the lane's `cost-class-off-gate` entries at a head containing κ4 |
| 73 | the census counts a both-on failure against both | a test fails only with both variables on; a module has no audit baseline at that head; a test fails in one census and passes in the next | neither predicate passes for the first; the module answers "not yet"; the third is not filed |
| 74 | the per-test level trips alone | the sixth replay leak inside a window of 300 landings; the schedule has two leaks of its own | per-test replay returns to `log` with one level-1 escalation; the schedule keeps leaving files out and its own count is two |
| 75 | a replay leak left unfixed | a replay episode still failing after `max_red_hours` | the per-test level trips; the schedule does not |
| 76 | the per-test level re-arms itself | the level tripped; a full window follows with fewer than six settled per-test would-leaks and no expired replay episode open; then a restart | replay resumes with a re-arm row; the state is the same after the restart; no person acted |
| 77 | a wrong replay in a train's verify | a train's verify replays t under the per-file rule at a landing that broke it | the search classifies a replay leak; t is demoted and the episode counted, as for the lane's own verify |
| 78 | one site must not widen a module unseen | a site with no open task comes to put 10% of a module's recorded test time on the widest key; the next day it still does | the first daily report raises one level-1 escalation naming the site; the second raises none |
| 79 | a remote host records nothing | per-test `log`; a merge verify runs on a remote host | no test is observed, no recording and no per-test pass is stored; the marker says none could replay |
| 80 | a session that breaks off while observed | a worker dies in an observed session; the leg, run again unobserved, completes | the second run's verdict stands; the event names the first `observed_session_truncated`; the third such verify in a day raises one level-1 escalation |
| 81 | a load record one verify stale | a landing changes a defining statement of module M so that loading M reads g; t has M in its load closure, refers to none of it, and replays at that verify | the verify's session writes M's new record; the passes whose key used the older record are evicted; at the next verify t's key holds g |

### A7.16 Decomposition (adds leaves; labels are local to this file)

Every phase is decomposed now, each leaf behind its real prerequisites and switched off (ruled 2026-12-08).
Delivery follows the form Leo ruled for the schedule on 2026-12-06 (its section 13): a setting switch is its
own leaf through the merge lane, followed by a deterministic reload step that confirms the key took effect;
code the orchestrator imports gets one deliberate redeploy of the Dark Factory unit per bundle, with a
confirmation; clocks count from the day a thing is live; a wait on evidence is a predicate task.
`OPERATIONS.md` is edited by one doc leaf per phase, after that phase's last code leaf: no code leaf edits
it, and no doc leaf describes what has not landed.

Labels: κ a code leaf; β a leaf that fixes fall-back sites; θ a doc leaf; σ a setting switch; ρ its reload
step; ν a redeploy with its confirmation; π a predicate; μ a milestone that comes to Leo; τ a decision
task; ω a leaf of the two test-environment phases. An intermediate leaf names what it unlocks. Each leaf
is one mechanism.

**Phase 1: observe, key and report, in `log`.** Nothing replays. Until σ1 nothing is observed either: the
setting's default is `off`. Two leaves change what a deployed verify does before that, both under the
cache's `log`: κ8 stops merge verifies keying recorded tests while the setting is `off` and limits a task
verify to the files it runs; κ1 changes how a recorded listing is keyed, which applies to the 385 old
`sampler` recordings until κ16 removes them. New recordings go to a new table that no deployed keyer reads
before κ7 (row 48).

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| κ1 | The classification table of A7.3 in its own root module; the two tree readers; the platform list with a ratification row per entry | `df_verify_cache_plugin.py`, a new root module, `verify_cache/tree_objects.py`, `keys.py`, `recording.py`, `docs/legibility/exception-ratifications.yaml`, tests | intermediate → κ2; rows 26 to 30 | none |
| κ2 | The function tracer: the monitoring tool with its three events, a set per test, the sets of wider fixtures for setup and teardown, the live threads at a test's start; the observer started at the plugin's import, the list of what loaded before it and the guard on conftest import order; the list a session is handed. The line tracer's start-up is removed | `df_verify_cache_plugin.py`, a guard test under `tests/repo_guards/`, tests | intermediate → κ3; rows 33, 39 to 41 | κ1 |
| κ3 | Load records and per-test accesses: the owner of load-time work on the whole stack, package owners for library work, accesses only for tests observed in full, the observation file a session writes | `df_verify_cache_plugin.py`, `df_pytest_interception.py`, tests | intermediate → κ4; rows 27, 31, 32 | κ2 |
| κ4 | Child tracing: the wrapped routes, the refusing routes, the final-record rule, children of fixtures and of loading; `classify_subprocess` and `_runs_python` removed. Its first step probes `strace` in a merge verify's environment and ptrace in the agent's own sandbox, and stops with a blocker if either is refused | a new root module, `df_verify_cache_plugin.py`, tests of class `host` | intermediate → π4; rows 34 to 37, 69 | κ3 |
| π4 | The tracer's tests have run: a green pass of the lane's `cost-class-off-gate` entries at a head containing κ4 | deterministic predicate, re-checking daily | intermediate → κ5; row 72 | κ4 |
| κ5 | Ingest: recordings and load records in a new table with its format number, each test's duration, the comparison of A7.4 with its mark and merge, eviction when a list changes | `verify_cache/recording.py`, `registry.py`, tests | intermediate → κ7; rows 42, 48, 81 | π4, κ1 |
| κ6 | The source model and the definition graph: naming and hashing, the closure with its adopted readings, the load closure, fall-back sites with reason, the rule version and the test that pins it, per-file parts cached by object id | `verify_cache/source_model.py` and `definition_graph.py` (new), tests | intermediate → κ7, κ15; rows 43 to 46, 71 | none |
| κ8 | The per-test setting: `per_test_merge_mode` with its two load-time refusals, the sample setting, keying only the files a verify runs, the `status` line | `config.py`, `verify_cache/replay.py`, `per_test.py`, `status.py`, tests | intermediate → κ7; rows 52, 53 | none |
| κ7 | The key: `test_unit_key` over recordings, load records and the graph; which tests need a recording; which unchanged tests the sample takes; the list handed to each session | `verify_cache/keys.py`, `per_test.py`, `replay.py`, tests | intermediate → κ9; rows 40, 49, 51 | κ5, κ6, κ8 |
| κ9 | Per-test admission, with the armed set as a parameter that is empty for now | `verify_cache/per_test.py`, `recorder.py`, tests | intermediate → κ10, κ11; row 50 | κ7 |
| κ10 | Observation never turns a verdict red: the observed failure judged by the flake gate's re-run and listed; the unobserved re-run of a leg whose observed session broke off, with its event field and alarm | `verify.py`, tests | intermediate → κ12; rows 38, 80 | κ9 |
| κ11 | Bounds and counts: the capped lists, `by_reason`, the observation counts, keying seconds and the rule version on the event; consumed rows without input lists; the marker row for every merge verdict and `replayed_at`; two entries per test | `verify_evidence.py`, `verify_cache/registry.py`, `recorder.py`, tests | intermediate → κ12, κ13; rows 57, 58, 79 | κ9, κ5 |
| κ12 | The cache's side of the seam: the three things a dispatch can hand `plan_replay`, a match honoured only where the file allows it and the dispatch may replay, `per_test_spec`, the subset guard, `replayed_files`, the census of `CacheAccess` callers | `verify_cache/replay.py`, `keys.py`, `per_test.py`, `verify.py`, `verify_runner.py`, tests | intermediate → ν1; rows 54 to 56 | κ10, κ11, 12427, 12428 |
| κ13 | The daily report: its four tables, the figures of A7.9, the alarm of A7.5, `--turn-on-check`, the kept observations and their pruning, the prune of the registry, the audit lane's directory moved out of the tree, the owned opt-out listing; the lane command | a new module under `verify_cache/`, a script under `scripts/`, `cli.py`, `audit_run.py`, tests | intermediate → κ14; rows 67, 70, 78 | κ11, κ6 |
| κ14 | Defect filing: the background service of A7.2, and the amendment to `docs/quality-findings-contract.md` | a new module, `harness.py`, the contract, tests | intermediate → ν1; row 68 | κ13 |
| κ15 | The ratchet's guard: the list of widest-key sites as one file per entry, written for the tree it lands on; the test, as an analysis of the shared parse; the command that adds an entry with its task and reason | a test and a directory under `orchestrator/tests/`, a script under `scripts/`, tests | intermediate → β0 to β7; row 47 | κ6 |
| β0 | Make the spawn-seam guard's lookups static. Each seam carries a read and a write that name its attribute on the module (`import orchestrator.verify as v` then `v._run_cmd`), so the module is still looked up at each call; a `from ... import` would freeze the value and defeat the guard. `SpawnSeam`'s shape changes, and the guard's own tests build seams for a throwaway module | `orchestrator/tests/_spawn_seam_guard.py`, `test_spawn_seam_guard.py`, its entries | intermediate → σ1 | κ15 |
| β1 | The `fused-memory` test helper marks the function it wraps without a computed attribute name | `fused-memory/tests/_fm_httpx_leaks.py`, its entry | intermediate → σ1 | κ15 |
| β2 | The three `config.py` validators name the attributes they read: the depth table's two columns, the per-role model and backend of every role field, the two deprecated scalars | `orchestrator/src/orchestrator/config.py`, their entries, tests | intermediate → σ1 | κ15, κ8 |
| β3 | `PlanLifecycle.__post_init__` and `.markers_present` name their fields | `orchestrator/src/orchestrator/artifacts.py`, their entries | intermediate → σ1 | κ15 |
| β4 | `merge_lane/__init__.py`'s lazy re-exports made visible to the source model, without the module `__getattr__`. Its first step checks that explicit imports create no import cycle; if they do, it stops with a blocker and the site stays an owned row | `orchestrator/src/orchestrator/merge_lane/__init__.py`, its users, its entry | intermediate → σ1 | κ15 |
| β5 | `Mem0RetryPolicy.__post_init__` names its fields | `fused-memory/src/fused_memory/services/mem0_write_retry.py`, its entry | intermediate → σ1 | κ15 |
| β6 | `TokenUsage.__post_init__` names its fields | `orchestrator/src/orchestrator/agents/token_pricing.py`, its entry | intermediate → σ1 | κ15 |
| β7 | `pydantic_spec` builds its mock spec without a computed attribute read | `orchestrator/tests/_orch_helpers.py`, its entry | intermediate → σ1 | κ15 |
| κ16 | Retire the old recorder: the `record-run` command and its module, the shard ingest of one session per module, `RECORDING_MAX_AGE`, the enforcement mode, the old recordings table with its 385 rows | `verify_cache/record_run.py` (removed), `recording.py`, `registry.py`, `cli.py`, `df_verify_cache_plugin.py`, tests | intermediate → ν1 | κ7, κ13, κ4 |
| θ1 | `OPERATIONS.md` § "Per-test recordings" and § 11a rewritten: observing at the gate, the setting and the mode table, the report, the ratchet | docs | intermediate → σ1 | κ12, κ14, κ15, κ16 |
| ν1 | Redeploy the Dark Factory orchestrator onto a main containing κ12, κ14 and κ16 (and so κ1 to κ11 and κ13), and confirm it | deterministic tasks, in the form of tasks 13006 and 12431 | leaf: `orchestrator verify-cache status` on the running unit prints `per_test_merge_mode: off` | κ12, κ14, κ16 |
| σ1 | Switch `per_test_merge_mode: log`; add the lane command `verify-cache-report`; remove the entry `verify-cache-record` | root yaml | intermediate → ρ1 | ν1, θ1, β0 to β7 |
| ρ1 | Reload and confirm both keys | deterministic, in the form of task 12433 | leaf: a `merge_verify` event of a dispatcher-run verify carries the observation counts, keying seconds and the rule version; recordings exist for every module but `fused-memory`; the first daily report prints its four tables, and "on the widest key" lists none of the sites of β0 to β7 that landed; between one and ten tasks carrying `x_finding_key` and `source: verify-cache-report` exist from it | σ1 |
| π0 | The running orchestrator writes each file's run reason and replay allowance: a real `merge_verify` row carries the per-file code | deterministic predicate with a daily re-check | intermediate → μ1 | 12433; 12427 or its follow-up A2b |
| μ1 | **Milestone, to Leo: the first priced report**, fourteen days after ρ1 and π0. He reads the key's measured rate by test time, the measured cost of observing, the pace of the burn-down with the sites still on the widest key, the share of merge verifies by host, would-replay and would-leak counts and the deep form's reach. He rules on the constant-names rule and on any other patch, and on the next amendment, which is brought with the report | task store only | leaf: an escalation to Leo carrying the report and the draft | ρ1, π0 |

At decompose, in the task store: task 11957 is cancelled with task 7254 re-pointed at τ in the same step;
the superseded tasks and the open-question-8 ticket are closed; tasks 12710 and 13026 gain a dependency on
κ16; the schedule's pending tasks' text is amended as section 14 says.

**The signal of β0 to β7.** Each β leaf deletes its sites' entries from the guard's list in the same
change, which the guard enforces at that landing. The report's table can only confirm it once `log` is
live, so that half of the signal is read at ρ1. If β4 stops with its blocker, σ1 does not wait for it: its
edge is dropped when the blocker is resolved, and the 106 sampled tests that site reaches (5.1% pooled)
stay on the widest key.

**Phases W and H: the working directory, and the home directory with git's configuration.** Their switches
change every test run: task verifies, merge verifies, the lane's heavy tests and agents' own runs. One
census serves both, and the working directory goes first. The census stays a lane command.

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| ω1 | The working-directory fixture and the session-wide home and git masking of A7.4, each dormant behind its own variable, with `_df_git_env_hermetic` changed to keep the masked values. A census command: once a day, every module's full suite with both variables on, compared with the audit's run of the same head; a test that fails only then is re-run with each variable alone, and one that fails only with both on counts against both; a module with no audit baseline at that head answers "not yet"; a test is filed only when it fails in two censuses running. The census also runs the lane's `cost-class-off-gate` entries, and one full verify on each remote verify host, with the variables on. Rows are filed by κ14's service, one task per site, under the classes A7.4 names | a new root module registered where `df_pytest_isolation.py` is armed, `df_pytest_isolation.py`, a script, tests | intermediate → ω2; row 73 | κ14 |
| ω2 | Switch the census on (one lane command), and reload | root yaml; deterministic reload | leaf: the first census run lists, per module and per variable, the tests that fail only with it on, by site | ω1, ρ1 |
| ω3 | Predicate, working directory: the newest census, at most two days old, lists no failing test for it, on the dispatcher, the lane's heavy entries and each remote host | deterministic predicate, re-checking daily | leaf: passes, or after thirty "not yet" answers escalates with the remaining sites | ω2 |
| ω4 | The switch, working directory: the fixture is on for every run, with a guard test that fails when a test's working directory is not under its temp directory | the root module, `tests/repo_guards/`, tests | leaf: the guard test is green at every verify from this landing on | ω3 |
| ω5 | Predicate, home and git: as ω3, read from a census taken after ω4 landed | deterministic predicate, re-checking daily | leaf: as ω3 | ω4 |
| ω6 | The switch, home and git, with a guard test that fails when the session's home is not the empty one or git reports configuration from outside it | the root module, `tests/repo_guards/`, tests | leaf: the guard test is green at every verify from this landing on; the next daily report records `fused-memory` tests, or names the site that still blocks them | ω5 |
| θW | A page under `docs/` for test authors: what a test's working directory, home and git configuration are | docs | leaf: a docs-only commit | ω6 |
| ω7 | Take the census command out of the yaml, and reload. Until then the census skips itself, visibly, once both switches are in | root yaml; deterministic reload | leaf: the lane's next pass runs no census | ω6, σ3 |

**Phase 3: switching on.** Built behind phase 1 and the schedule's own turn-on code, switched off.

| # | Task | Modules | Signal | Prereqs |
|---|---|---|---|---|
| κ17 | When a replay was wrong: the demotions store and its one writer, `report_replay_episode`, the eviction at arming, the audit hook scoped by level | `verify_cache/demotion.py` (new), `audit.py`, `audit_hook.py`, `registry.py`, tests | intermediate → κ18, κ19, C4; rows 59 to 61, 66 | κ12, κ16 |
| κ18 | The per-test stop rule: the pure rule with its setting, its rows and tripped state in the demotions store, the cache's half of "may replay" | `verify_cache/replay_stop.py` (new), `config.py`, `replay.py`, tests | intermediate → η; rows 74 to 76 | κ17, β2 |
| κ19 | The leak probe: its lane command, the two trees, the cause classes, cause filing, the return rules, the opt-out task. Its first step probes ptrace as κ4's does | a new module under `verify_cache/`, `demotion.py`, `cli.py`, κ14's module, tests of class `host` | intermediate → π19; rows 62 to 65 | κ17, κ14, π4 |
| π19 | The probe's tests have run: a green pass of the lane's `cost-class-off-gate` entries at a head containing κ19 | deterministic predicate, re-checking daily | intermediate → η | κ19 |
| C4 | The schedule's side (section 14, its work table): the credit rule with replays, clearing by credit, the armed set, the per-test lookup, and the report of a replay episode to the cache | the schedule plan's modules | intermediate → η; row 77 | κ12, κ17, 12439, 12440, 12446 |
| η | Integration gate: rows 26 to 81 here and the schedule plan's rows 49 to 60, end to end on the fixture workspace with the schedule `on`; the tracing rows on the offline lane | `orchestrator/tests/` | leaf: every row green on main | C4, κ18, π19 |
| θ2 | `OPERATIONS.md`: demotion, the probe, the trips, what to do on each escalation | docs | intermediate → σ3 | η, θ1 |
| ν2 | Redeploy onto a main containing κ17 to κ19 and C4, and confirm it | deterministic tasks | intermediate → σ2 | η |
| σ2 | Add the lane command `verify-cache-leak-probe` | root yaml | intermediate → ρ2 | ν2, ω2 |
| ρ2 | Reload and confirm | deterministic | leaf: the lane's next pass runs the probe command, which prints how many probes are queued | σ2 |
| π1 | Fourteen days with the `log` setting and the leak probe both live, under the current rule version | deterministic predicate, delayed milestone, in the form of task 13010 | intermediate → λ | ρ1, ρ2 |
| λ | The turn-on check against the pass marks of A7.9. A predicate with a dated milestone, which is what lets it re-check daily | deterministic predicate, in the form of task 12450 | leaf: passes, or escalates to Leo with the report | π1, 13011 (the schedule is on) |
| σ3 | Switch `per_test_merge_mode: on` | root yaml | intermediate → ρ3 | λ, θ2, σ2 |
| ρ3 | Reload and confirm | deterministic | leaf: a dispatcher-run `merge_verify` event lists `cache_hit` test units only in files whose run reason is `VALUE`; `orchestrator merge-test-schedule plan --tip` shows such a file's uncovered moves still counting | σ3 |
| μ2 | **Milestone, to Leo: the leak review**, thirty days after ρ3: leaks and demoted tests by cause; which soundness patches to build | task store only | leaf: an escalation to Leo carrying the report | ρ3 |
| τ | **Decision task, to Leo: the task role's turn-on**, with the three requirements of A7.10's § Goal row. Its text says: resolving it re-points task 7254 at the reload step of the task role's switch, or cancels 7254 with a disposition | task store only | leaf: an escalation to Leo | μ2 |

**Declining the switch-on** after a failed check means cancelling the whole chain in order: σ3, ρ3, μ2 and
τ, and with τ giving task 7254 its disposition. A cancelled task counts as a satisfied dependency: cancelling
σ3 alone would release ρ3, whose check fails; cancelling μ2 alone would fire τ, and τ's resolution would
then release 7254 before its premise holds.

**Same-file order.** Inside this plan, by real edges: the root plugin κ1 → κ2 → κ3 → κ4 → κ16 (then tasks
12710 and 13026); `recording.py` κ1 → κ5 → κ16; `registry.py` κ5 → κ11 → κ16 → κ17; `keys.py` κ1 → κ7 →
κ12; `per_test.py` κ8 → κ7 → κ9 → κ12; `replay.py` κ8 → κ7 → κ12 → κ18; `recorder.py` κ9 → κ11; `verify.py`
κ10 → κ12; `cli.py` κ13 → κ16 → κ19; `config.py` κ8 → β2 → κ18; `demotion.py` κ17 → κ19; κ14's module κ14
→ κ19; the root yaml σ1 → ω2 → σ2 → σ3 → ω7; the test-environment root module ω1 → ω4 → ω6;
`tests/repo_guards/` κ2, ω4 and ω6 add separate files; `OPERATIONS.md` θ1 → θ2. The β leaves share no
file: the guard's list is one file per entry. Across plans the rule is one: a leaf of this plan and a task
of another plan that touch the same file are ordered by the scheduler's file locks, not by an edge, because
an edge either way would hold one plan behind the other's chain. The known pairs: `config.py` (κ8, β2 and
κ18 with tasks 12435 and 12446); `verify_runner.py` (κ12 with 12335, 12439 and 12446); `verify.py` (κ10 and
κ12 with 12439); `harness.py` (κ14 with 12427, 12435 and 12446); `cli.py` (κ13, κ16 and κ19 with 12428 and
12435); `OPERATIONS.md` and this plan's file (the θ leaves with 12446).

### A7.17 Out of scope (adds)

- Restructuring whole-repository checks so that each case depends on one file, and with it a way for a
  shared helper to declare what each test reads, checked against a traced run.
- Running verifies with a fixed `PATH`.
- Observation and replay on remote hosts, and the deep form: the next amendment. Task-role replay: decision
  task τ.
- Keying a child that only reads git's index by the tree's path list.
- A cheaper access observer than the Python-level wrappers (A7.4, "The lever"), and a tool rule that needs
  an object's static type (A7.5).

### A7.18 Open questions (tactical; adds)

9. **Retention of kept observations.** Suggested: fourteen days. Decide in κ13.
10. **Severity cut-offs for filed rows**, and which tables' rows declare `metadata.defects`. Decide in κ14.
11. **How many leak probes a lane pass takes.** Each needs two provisioned trees, about four minutes.
    Suggested: five, oldest first. Decide in κ19.
12. **The sample of the comparison.** Suggested: one unchanged test in fourteen. Decide in κ7; Leo may set
    it (A7.11).
13. **How a wider fixture's teardown is entered and left**, since pytest offers a hook around a fixture's
    setup and none around its finaliser. Decide in κ2.
14. **Whether the guard's list is also checked at commit and at each advance of main**, as the merge-lane
    ratchet's ledger is (`scripts/check_staged_ratchet_raise.py`, `scripts/check_ratchet_advance.py`), so
    that an entry cannot be rewritten after the fact. Decide in κ15.
15. **Where the graph's per-file parts are kept**, and how they are pruned. Decide in κ6.

### A7.19 Gates walked (author mode, 2026-12-08)

- **G1 (consumer named).** A session's observations → the ingest (κ5) → the keyer (κ7) and the daily report
  (κ13). Load records → the keyer. The source model and the graph → the keyer, the report and the guard
  (κ15). The report's tables → the filing service (κ14) → tasks. The report → μ1, λ and μ2. The allowance →
  `plan_replay` (κ12). The event's counts → the report and the next amendment. `replayed_files`,
  `replayed_at` and the demotions store → the schedule's leaf C4 and κ17. Every producer has a filed
  consumer.
- **G2 (user-observable leaf).** Each phase ends in leaves observed on production: ν1, ρ1, μ1; ω2 to ω7;
  ρ2; η, λ, ρ3, μ2, τ. Code leaves are intermediates with fixture rows. Not met in two respects: κ1 to κ16
  have no production signal of their own until ρ1, because nothing is observed while the setting is `off`;
  and the β leaves' production signal, the report's table, is read only at ρ1.
- **G3 (substrate).** A7.12 lists what was verified, what is built and what each leaf probes first. Not
  verified: `strace` from inside a real merge verify; ptrace outside the dispatcher; `sys.monitoring` and
  `multiprocessing`'s route on CPython 3.14; how the census dispatches a full verify to a remote host (ω1
  decides it); whether a task verify selects the guard test.
- **G4 (seam ownership).** A7.13 and section 14's table name one owner per seam. Cross-plan same-file pairs
  are listed in A7.16 with the one rule that orders them.
- **G5.** B+H: contract in A7.14, rows in A7.15, the integration gate η before anything can replay.
- **G6 (premise validity).** Not met, or resting on an assumption that was not measured:
  - the share of tests that need a recording (60% to 80%) and so the cost per verify and per day are
    arithmetic; the ratios under it were measured at three workers on four modules, without the throw
    event, the per-fixture sets, the live-thread fix and the whole-stack owner search;
  - every key rate is a count of sampled tests, not test time, on a model that assumes a pass stored at
    the previous verify; the range comes from two stand-ins for the load closure, neither of which is it;
  - the key width of item 5 (side statements over the load closure) is not measured;
  - "76% to 80% once the ten sites are fixed" assumes all of β0 to β7 land; that each of them can be made
    legible without changing behaviour is not verified, least of all β4 and β7;
  - ρ1's "recordings exist for every module but `fused-memory`" rests on the 65% to 100% sample and the
    5.2% figure; that phase H frees `fused-memory` is expected, not measured;
  - mark 2's trip count is derived, mark 4 compares two measured quantities and its bias is stated; no
    replay-rate figure is a leaf signal.
- **G7 (advisory walk, by invariant).** Contracts machine-checked (INV-1): the setting and refusals are
  schema; the three allowance values are types; a final record is a lock, not an inference; the rule version
  is pinned by a test; the fall-back list is checked by a test against the model the key uses. A fall-back
  needs an alarm (INV-4): the cap on filed tasks with a counted remainder; the opt-out task at a third
  demotion or a stuck test; the third mark of "same key, different inputs"; the escalation at three broken
  observed sessions in a day; the alarm for one site at 10%; the per-test stop rule as outer bound. One
  fact, one home (INV-9, INV-5): one source model; one filing rule; each leak count in its own plan's store;
  the mode table is repeated in section 14 by instruction, with this copy normative. Guards exercise
  behaviour (INV-10): the ratchet's guard runs the source model over the tree; it does not match text. No
  silent fail-soft (INV-11): "not yet filed", "missing", "no producer has written here", "loaded before the
  observer", `observed_session_truncated`, an unreadable demotions store. Exceptions owned (INV-12): the
  platform list, the opt-out marker, every entry of the fall-back list added after the guard. Readers prove
  their producer (INV-13): π0 before μ1; the turn-on check answers "not yet" for a mark with no producer;
  mark 5 requires that the comparison ran. Scheduling state survives a restart (INV-15): demotions from
  their store; markers from the registry; the per-test level's stop-rule rows and tripped state from the
  demotions store; the schedule's tripped state from its own store. One hit, recorded as a risk and not
  waived: the entries written when the guard lands name no task (INV-12). Their number in the whole code
  base was not counted; the sample's tests reach 151. They are the baseline that the report's table and
  the filing service then burn down.
- **META.** Decomposed and queued without further oversight, every phase is complete and coherent, and
  nothing can replay before the pass marks. It departs from one ruling, openly: fall-back patches are no
  longer left to the milestones (A7.11, written-in item 1). Two decisions are still Leo's, recording in the
  ordinary run and the constant-names rule, and seven written-in items await his answer. Not designed, and
  named as such: observation and replay on remote hosts, the deep form's implementation, the task role's
  turn-on, a cheaper access observer. Not known: the key's real rate by test time, the real cost of
  observing at the gate, and the date of the first saving.

