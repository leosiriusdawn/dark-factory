<!-- Recovered 2026-12-08 after the session folder was deleted. From "## 2." to the end this is the final text, verified against reads made after the file last changed. The part above "## 2." (title, section 0 and section 1) is from a read made just before the last change; the final file was two lines longer there. -->
# Per-test verify cache: how it works, where it breaks, what it could be worth, and the options

Revision 3, 2026-12-06. It replaces two earlier drafts, each after a critic's review. Everything here is read-only work on scratch copies; nothing in production was changed by this session.

## 0. In short

You asked for a redesign of the per-test level of the verify cache, aiming at perfect per-test input detection or an account of why that is infeasible. This is what I found, in the order you asked for it, and what I recommend. Section 8 has the decisions; it refers back to the sections that support each one.

Terms used below. The verify cache replays an earlier passing result when a run's inputs have not changed; its *module level* does that for one module's whole test run, its *per-test level* for one test. A *key* is the hash of everything a result is taken to depend on. A *task verify* is the run a branch gets while it is being worked on; a *merge verify* is the run before main moves. The *recorder* is the background job that learns what each test reads. The *audit* is the background run of every test on main with the cache off.

**Why only one small module, `sampler`, records.** About 90 test files across the repository, 42 of them in fused-memory through one shared helper, do something when pytest loads them that the recorder refuses (look up a program on PATH, run `git`, walk the repository, load the real config), and the recorder charges it to every test in the module. One third-party library does the same by listing the repository's top folder. Most tests are individually fine. This part is fixable.

**How good the detection is.** Inside a test the recorder already sees nearly everything a test reads from the repository. Checked against the kernel's own trace, it missed one access among 3,827 recordable tests, nearly all of them in two modules. Its real hole is the window before it is switched on.

**What is wrong with the design as built.** Two soundness gaps. A cached pass is stored under the input list of an older recording, so a newly added dependency is not in the key until the recorder runs again. And the audit cannot charge an individual test's replay, and cannot see replays in task verifies at all. There is also an economic gap: every test's key includes whatever its whole process touched, so in orchestrator the key as built would replay nothing.

**What it could be worth.** On a model that is optimistic (for the one figure that can be checked against a real measurement it reads about two and a half times too high), the key as built would avoid 19% of test time per merge verify, against 15% for the module level alone. The narrowest key would avoid 40% to 50%, by betting on what a test takes from code it does not run, and the evidence that the bet is safe is thin. About 40% of test time is in tests that start subprocesses or open network connections, which none of the options I recommend can cache.

**Can detection be perfect.** No. For a large share of test time the correct answer is "the whole repository". What a test takes from a module it imports but does not run cannot be observed. State shared inside a process cannot be pinned on one test. Section 7 gives the reasons and what can be had instead.

**Where it would act.** Rulings made since the plan was written have removed most of the ground. Task verifies now run only changed test files and guard files (tests that check a repository-wide convention). The rotating merge-test schedule switches the cache off for merge-verify test runs once it is on.

**What I recommend.** Do not build per-test replay now, and do not rebuild the recorder now either. Take the smallest step that answers, with production data, whether the per-test level earns a place beside the rotating schedule, then put one decision to yourself with those numbers. Section 8 has three decisions for you, and five more that arise only if you choose to rebuild the recorder now.

**One thing already done.** Task 11957 became runnable today. As written it would have marked every test the recorder flags as "reads repository state", which is about 82,000 tests, and 15,000 to 25,000 even with the module-wide causes set aside. The escalation watcher deferred it at my request, at 19:18 UTC, until you rule.

## 1. How the current design works

### 1.1 The idea

dark-factory has a verify-result cache. When a test, lint or type-check run has exactly the same inputs as an earlier run that passed, the cache can replay that pass instead of running again. It works at three levels: the whole tree, one leg of one module (its tests, its lint, or its type-check), and one individual test. Today it only observes: it records what it would have replayed, and every run still executes.

A **key** is a hash of everything a result depends on. If the key of a test on today's tree equals the key under which that test passed before, the earlier pass is replayed. The design problem is to make the key complete, so that nothing the test depends on is missing, without making it so wide that it changes on every landing.

Only passes are cached. A failure always runs.

Two kinds of verify matter below. A **task verify** is the run an agent's branch gets while it is being worked on. A **merge verify** is the run the merge lane does on a tree before it moves main to it.

### 1.2 Recording: learning what each test reads

A background lane (the offline lane, which runs slow checks on main at idle priority) runs a command called `verify-cache-record`. For each of ten modules it runs that module's ordinary test command with a recorder switched on. The recorder has two parts.

**Which Python code each test runs.** The standard coverage tool runs from interpreter start-up and notes, for every test, which source files had a line executed during that test. Lines executed outside any test, while pytest imports test files and helper modules, are noted as belonging to the whole run of that pytest process, not to a test.

**Which files each test touches.** A pytest plugin (`df_verify_cache_plugin.py`) temporarily replaces 27 Python functions: the ones that open files, list folders, check whether a path exists, start a subprocess, and open a network connection. The replacements log the call and then do the real work. They are installed while pytest loads the test files and again around each test.

Each logged access is put into one of five classes:

| Class | What it covers | Effect on the test's key |
|---|---|---|
| Scratch | pytest's temp folder, the system temp folder | ignored |
| Environment | the Python install, the virtual environment, `/usr` | ignored (the key separately carries the Python version and the lock file) |
| Kernel | `/proc`, `/sys`, `/dev` | ignored |
| Repository | a path git tracks | **keyed**: a file by its content, a folder listing by everything under that folder, a missing path as "absent" |
| Unkeyable | everything else | **the test is refused** |

"Everything else" is wide. It includes any path outside the repository that is not in the first three rows (`/etc`, the home folder, another checkout), any file inside the repository that git does not track, a listing of the repository's top folder, any subprocess that runs inside the repository or runs Python or names a repository path, and any network connection except to a port the test process itself opened.

Each access is charged to one of three buckets:

- **the whole process**, if it happened while pytest was loading test files and their helpers;
- **a shared fixture**, if it happened while setting up a fixture that outlives a single test; it then counts for every test that could use that fixture;
- **the test itself**, otherwise.

At the end, every access in the whole-process bucket is added to **every test** that ran in that pytest process. So is the list of every repository module the process imported.

A test is recorded only if it passed, is not marked as reading repository state, and has no unkeyable access, its own or its process's. A module is recorded only if its whole recorded run ended green; its recordings then replace the module's previous ones.

### 1.3 Keying: at verify time

When a verify runs on the main host, the cache first computes a key for the whole tree and one for each module leg. Module keys are derived from the layout, not from recordings: the module's own folder, the folders of the workspace packages it depends on, every top-level file, the exact command, and the toolchain.

Only if a module's test leg is **not** a hit does the cache look at individual tests. For each recorded test it checks that the test's own file and its conftest files are unchanged since the recording (if not, the test simply runs). Then it hashes:

- the current content of every file in that test's recording;
- a reduced fingerprint of every module the recording process imported. The fingerprint keeps each function's name, signature, decorators and docstring and drops its body, so a body-only edit to a file changes the key only of tests that ran a line of that file;
- the exact command the verify is running, including which kind of verify it is (task or merge);
- the toolchain, and the commit of the running orchestrator.

The last two matter later. A pass earned in a task verify never serves a merge verify, or the reverse. And every cached pass is discarded when the orchestrator restarts on new code.

### 1.4 Replay

The cache hands pytest a list of tests whose key matches a stored pass. The plugin deselects those tests; the rest run normally. Afterwards each test that ran and passed is stored as a pass under its current key, provided the module's run was clean.

Only verifies on the main host can do this. The laptop runner has no access to recordings, by an earlier decision.

### 1.5 The audit

The same background lane re-runs every module's tests with the cache off, at the current main commit. If a test fails there, and the landing of that commit had replayed a cached pass covering it, the cache entry is evicted and a leak is counted. Two leaks in seven days switch the whole cache off for fourteen days and raise a blocking escalation.

## 2. Why nothing but `sampler` records

Figures in sections 2 to 4 come from: the production recorder's log of its 13:06 UTC run today (commit 77417b), which lists every refused test with its reasons; scratch copies of the repository on which each module's recording was re-run with an added trace of which code made each blocking access; and four measurement seats, named where used. Section 10 lists the sources.

The production log holds 87,310 refusals. That is about 82,000 distinct tests, because the `scripts` module also runs the tests of `tests/scripts`.

### 2.1 One blocking access while pytest loads the test files blocks every test in the module

Before running anything, pytest imports every test file. Any code at the top level of a test file, or of a helper it imports, runs at that point. The recorder charges whatever that code touches to every test in the process, because it cannot tell which tests depend on it. If the access is one the classifier refuses, every test is refused.

Traced on the scratch copy, the code responsible is a small number of places:

| Module | Tests refused in production | What blocks all of them | Where it comes from |
|---|---|---|---|
| cockpit | 542 of 542 | a listing of two `__pycache__` folders | one test file, `test_collection_preloads_capped_test_imports.py`, searches the tests folder when it is imported |
| escalation | 3,694 of 3,694 | a listing of the repository's top folder | a third-party library (`importlib_metadata`, called by OpenTelemetry when `fastmcp` is imported) scans every folder on Python's import path for installed packages; the repository's top folder is on that path |
| shared | 13,202 of 13,202 | the same top-folder listing, plus a lookup of the `claude` program in each PATH folder | the same library scan; and one test file, `test_wildcard_deny_live_inventory.py`, looks for `claude` when it is imported |
| tests/scripts | 5,280 of 5,280 | PATH lookups, `/etc/mime.types`, the top-folder listing, a `git` subprocess | about 12 test files that look up `systemctl`, `python3` or `true`, or run `git ls-files`, when imported, mostly to decide which tests to skip or to build their list of cases; one shared source file that initialises Python's file-type table on import |
| scripts | 17,397 of 17,397 | the same as tests/scripts (it runs those test folders plus `scripts/tests`), plus `~/.mem0/config.json` and a search of parent folders for `.env` | about 20 test files in all; the additions come from one test file that imports the memory backend |
| orchestrator | 47,195 of 47,195 | fourteen classes at once | about 15 of its 1,370 test files. One of them, `test_cost_class_lane_placement.py`, accounts for six classes by itself: when imported it loads the module configuration, which walks the whole repository from the top and so lists the top folder, both submodule folders, two tool caches and the recorder's own working folder. Six files look up `bash` or another program on PATH. Four run a subprocess. Three load the orchestrator config, which reads the production checkout's account file. One imports the memory backend, whose third-party libraries read `~/.mem0/config.json` and `/etc/os-release`. |

The three modules that currently fail under recording (client-feed, dashboard, fused-memory) produced no refusal lines in production, so they were traced on the scratch copy too. They would be blocked the same way once they run green: client-feed by one test file that lists `__pycache__` folders when imported and one source file that lists the top folder; dashboard by the library scan and the file-type table alone; fused-memory by 42 test files that import a helper which tries to connect to the live graph and vector databases, to decide which tests to skip, plus about ten of the kinds already listed.

A second, smaller spread works the same way. An access made while setting up a fixture that outlives one test is charged to every test that **could** use the fixture, not to the tests that do. In orchestrator one such fixture checks for the checkout's `.git` entry, and 71% of orchestrator's tests are refused for it.

Three things follow.

- **Fixing one class at a time records nothing** until the last one is fixed.
- **It is fragile in the other direction too.** A single new line at the top of any test file can block a whole module again. Nothing would report that as a failure: the module would silently stop being cached.
- **Most tests are individually fine.** In a random sample of each module on the scratch copy (28 to 348 tests per module), the share of tests with no blocking access of their own was: cockpit 28 of 28, client-feed 342 of 348, dashboard 161 of 170, escalation 168 of 185 (91%), shared 193 of 221 (87%), fused-memory 339 of 421 (81%), orchestrator 172 of 235 (73%), scripts 155 of 216 (72%), tests/scripts 137 of 211 (65%). What the rest do themselves is mostly one of three things: read the production checkout's account file (17% of the orchestrator sample, 16% of fused-memory, 8% of escalation), start a subprocess (33% of tests/scripts, 27% of scripts, 8% of orchestrator, 5% of shared, 4% of fused-memory and dashboard, 2% of escalation), or read `~/.claude/settings.json` (7% of shared, 3% of orchestrator).

### 2.2 The classifier has no rule for most of the world, and its default is to refuse

Almost every blocking access above is "blocked" only because nothing says what it is. The counts are tests blocked module-wide by that kind of access; they overlap, since one test is usually blocked by several at once.

| What is touched | Examples | Tests it blocks | What it really is |
|---|---|---|---|
| The repository's top folder, listed | the library scan above | 86,768 | A question about the **names** in one folder ("is there an installed-package marker here?"). The recorder keys a folder listing by everything beneath the folder, and for the top folder that is the whole tree, so the plugin refuses it by construction. |
| Programs looked up on PATH | `~/.cargo/bin/claude`, `~/.local/bin/systemctl` | 83,074 | A question about the machine: is this program installed, and where. |
| Machine configuration | `/etc/os-release`, `/etc/mime.types` | 69,872 | Machine state that Python's standard library reads once per process. |
| User configuration | `~/.mem0/config.json`, `~/.claude/settings.json` | 64,592 | User state on this machine. Tests arguably should not read it at all. |
| The production checkout, read from a test running elsewhere | `~/src/dark-factory/config/usage-accounts.yaml`, `~/src/dark-factory/.env` | 64,592 | A test-isolation defect: tests reach the live checkout's private files. |
| Folders that git pins as submodules | `mem0/`, `graphiti/` | 47,195 | Fully determined by the commit: git records exactly which revision of each submodule belongs to the tree. The classifier does not know about submodules and calls them untracked. |
| Caches that tools write into the checkout | `__pycache__`, `.pytest_cache`, `.hypothesis` | 47,195 | Noise. |
| The recorder's and the audit's own working folders | `.df-verify-cache-record/`, `.df-verify-cache-audit/` | 47,195 | Self-inflicted: the two lanes create these inside the checkout they are measuring. |
| Paths that do not exist | `/nonexistent/df-verify-hosts.yaml`, `/pyvenv.cfg`, `/.git` | 47,195 in orchestrator; a further 22,677 in the two scripts modules through a different probe | Code checking each parent folder for a marker file, or a test deliberately pointing at a missing file. |

### 2.3 Any subprocess in the repository refuses the test

A test that starts a subprocess inside the repository, or one that runs Python, or one whose arguments name a repository path, is refused, because the recorder cannot see what the child reads. Where a subprocess runs while test files are being imported (`git ls-files` to build a list of cases), it blocks the whole module: 69,872 tests across orchestrator, scripts and tests/scripts. The share of tests that start one themselves is in section 2.1: about a third in the two scripts modules, 8% or less elsewhere.

## 3. What is wrong beyond that

### 3.1 The cached pass and the list of inputs come from two different runs

This is a soundness gap in the design as built. The plan asserts the opposite: "Keyable inputs are observed, so keys self-heal on every miss." They do not, because nothing observes at verify time.

The list of what a test reads comes from the recorder's run, on whatever commit the background lane last reached. The cached pass comes from a later verify, which ran the test without watching what it read. The pass is stored under a key computed from the **older** list.

That is only safe if the test still reads the same things. Take a test recorded as reading `a.py`. A landing changes `a.py` so that it now also loads `defaults.yaml`. The key changes, the test runs, it passes, and the pass is stored under a key that covers `a.py` but not `defaults.yaml`. Hours later a second landing breaks `defaults.yaml`. The key is unchanged, so the stale pass is replayed.

The window closes when the recorder next records that module. That is 7 to 10 hours at the lane's current pace when the module's recorded run is green. It is longer when it is not: recordings stay in use for up to 30 days, and without the recorder the audit already sees at least one failing test in orchestrator in 33 of its last 105 runs.

The plan handles one case of this (its amendment of 2026-09-29: a recording is void when the test's own file or its conftest files change). The same reasoning applies to a change in any file the test uses.

Today's very wide keys hide much of this gap, because almost any change moves almost every key. Narrowing the keys, which every option for raising the replay rate does, exposes it.

Related weaknesses of the recording step:

- A module is recorded only if its whole recorded run is green, and its recordings are replaced as a block. One failing or flaky test in 47,000 means no fresh recordings for the module on that pass.
- Recording re-runs everything on every pass.
- Three modules (client-feed, fused-memory, sometimes dashboard) fail only when the recorder is on. A sibling session has found two causes (section 9).

### 3.2 The audit cannot police per-test replays, and cannot see task-verify replays at all

The audit charges every failing test to its **module's** cache entry. Per-test replays are stored under per-test entries, which the audit never looks up. A stale per-test replay would not be evicted and would not count toward the switch that turns the cache off. The plan says the audit works the same at every level; the code does not. Task 9027, a documentation task, already records this hole and names this redesign as the owner of the fix; no task builds one.

There are two further holes.

- The audit can only charge a replay that was recorded against a landing. Replays in a task verify are not recorded against any landing, so a stale replay in a task verify can never be charged. A commit that reached main directly, without a merge verify, has no replays recorded either.
- Evicting a stale pass is not enough. The recording that produced the incomplete key is still there, so the next pass of that test is stored under the same incomplete key.

### 3.3 What the recorder cannot see

The recorder watches a fixed list of Python functions. It does not see: files opened by compiled code; what a child process reads when it works out the path itself; anything read before the plugin is switched on; existence checks made by library code through the low-level `os.stat`. These are documented but had never been measured.

**Measured.** A seat ran 4,438 tests with the recorder on and the kernel's own system-call trace of the same run alongside, and compared the two test by test. The tests were all of sampler (385), all of escalation (3,696) and 357 orchestrator tests picked because their files use SQLite, subprocesses, git or memory maps. Of the 4,438, the recorder would record 3,827; almost all of those are sampler and escalation tests, so this says little about the other modules.

- **Inside a test, the recorder is nearly complete.** Among the 3,827, the kernel saw one access to an existing repository path that the recorder had not keyed: one escalation test triggers a late import, and Python's import system lists the `scripts/` folder through an internal route the plugin does not replace. Ten probes of paths that do not exist also went unrecorded. Compiled code touched no repository file in any recordable test.
- **The real hole is before the plugin switches on.** Two tracked files are read as data while test support code is being imported, before the recorder is armed: `shared/src/shared/async_sqlite_base.py` (read by escalation's shared test setup) and `orchestrator/src/orchestrator/agents/code_quality.md` (read when its Python module is imported). Neither is in any test's key as a data file.
- **Child processes are invisible, as documented,** but every child that read a repository file belonged to a test the recorder had already refused.
- **Outside the repository the recorder misses more.** Git children started in temp folders read `~/.gitconfig` and `/etc/gitconfig`, and compiled name-lookup code reads `/etc/hosts` and its neighbours. None of that is flagged.
- **Work that outlives its test.** In escalation, six background threads started by four tests' server fixtures kept running into later tests. The recorder charges what such a thread does to whichever test is running at the time.

### 3.4 Inside one process, one test can depend on what another test or module did

Tests share a process. If one test, or the import of one module, leaves something behind (a cached configuration value, an entry in a registry), a later test can depend on it without touching any file. No observer of file access can attribute that to the later test.

The current design handles the import half of this safely but expensively, by charging every imported module to every test (section 4). It has one documented hole: a module first imported in the middle of a test is charged in full to that test alone, and only by its reduced fingerprint to the others. Two recordings of escalation made hours apart agreed on 3,669 of 3,691 tests' own input lists (99.4%); that is one module over a few hours, and lists drift further over days (section 4.2).

### 3.5 Inputs that are not files

The clock, environment variables, random numbers, the machine's load, and other programs' state can all change a test's result. None is observed. A test that starts failing on a certain date would be replayed green until the audit ran it.

### 3.6 The module level

Per-test keys are consulted only when the module-level key misses. Module-level keys are built from the folder layout and never use recordings, so a test that reads a file outside its module's folders is not covered by its module's key. Task 9027, a documentation task, records this gap in the plan. In 404 module replays that would have happened over twelve days, none was stale.

## 4. What it could be worth

A seat replayed a week of real history against today's production recordings of all ten modules. It ignored the refusals, so these are the rates the per-test level would reach if recording worked perfectly.

How it counted:
- The unit is a merge verify: 238 landings over the last seven days, each compared with the tree of the landing before it. About 22 task branches that landed without a merge commit were not recognised and were folded into the following landing, which makes the figures slightly pessimistic.
- It assumes a cached pass is always available from the previous landing. Real replay is lower than that. For the module level alone, this model gives 15% of merge test time; the rotating schedule plan measured the module level's real would-replay at 6.1% of merge test-seconds, about two and a half times lower. Part of that gap is that the measured figure also counts a module that is never cached. The per-test rows probably carry similar optimism, so read the table for the differences between its rows more than for their height.
- It counts a module-level hit as the whole module avoided, and counts tests that start a subprocess or open a network connection as never replayed, since no option on the table records them.

It tried the key as built and four narrower ones:

- **as built**;
- **as built, with folder listings keyed by names** instead of by everything beneath the folder;
- **import closure:** a test inherits load-time inputs only from Python modules its own file imports, directly or indirectly, and listings are keyed by names;
- **one hop:** only from modules imported directly by code the test executed, listings keyed by names;
- **own files:** only the files the test itself executed or read, listings keyed by names.

The last three also drop anything that is not a Python file and was read while test files were loading, such as a configuration file.

### 4.1 Share of all test time avoided per merge verify

| Key | If a fresh pass is always available | With an 8-hour wait for re-recording after a test's own file or a conftest changes |
|---|---|---|
| Module level alone (no per-test level) | 15% | 15% |
| As built | 19% | 18% |
| As built, listings keyed by names | 24% | 22% |
| Import closure | 35% | 30% |
| One hop | 42% | 35% |
| Own files | 50% | 40% |

Three things explain the table.

**The key as built adds four points to the module level.** In orchestrator, which is 35% of all tests and 44% of test time, it would replay no test at all on any merge verify in the week. One guard in `orchestrator/tests/conftest.py` lists the module's folder before and after every test, looking for stray entries, and a folder listing is keyed by everything beneath the folder. Every orchestrator test's key therefore moves whenever anything in `orchestrator/` changes.

**About 40% of test time cannot be cached by any option here.** Tests that start a subprocess or open a network connection are 8% of tests but 42% of test time as production runs them (38% if the tests that two modules both run are counted once). In the two scripts modules they are 84% of test time, in shared and dashboard about half, in orchestrator and fused-memory about a quarter.

**Narrower keys buy most of the rest, by making a bet.** By count of tests rather than time, the same five keys avoid 28%, 36%, 59%, 71% and 84% of test executions. The difference between "as built" and "own files" is what a test might take from code it never runs a line of.

For comparison, the rotating schedule plan expects a merge verify to run about a fifth of today's test-seconds at today's batch sizes, and 35% to 45% in batches of 8 to 12. The comparison is not like for like: that plan accepts one leak per hundred landings, while the cache switches itself off after two leaks in seven days.

### 4.2 How often a narrower key would have been wrong

A second seat took every failed verify of the last 10 days in the recorded modules as ground truth: 109 failed verifies, in which 568 test failures were found. In 309 of those the branch had edited the failing test's own file, so the test runs under every design. Of the rest, 217 could be judged: for each, would the key have moved? It used the keys with folder listings **as built**, not keyed by names.

- **With listings as built, no key had a confirmed miss.** The key as built moved in all 217. The narrower keys failed to move in 18 to 24 cases, and all 24 distinct cases were checked by hand: 12 timing or ordering flakes, 4 timeouts, and 8 where main was already red for another reason.
- **That is weak evidence.** The failures cluster: the 150 that passed the flake filters come from 44 verifies, and zero misses in 44 verifies does not rule out a miss rate of several percent. All designs score the same, so the sample cannot separate them.
- **The keys in the payoff table are not the keys that were tested.** Four of the table's rows key listings by names. The measurement's nearest stand-in is to take the listings out altogether, which is harsher than keying them by names. On that stand-in, the key as built fails to move in 12 of the 217, the import closure in 30, one hop in 32 and own files in 54. Of those, 7, 12, 12 and 30 were not checked by hand. At least two of the unchecked are real: `test_code_default_hatch_guard.py` gets the source it checks through a shared fixture whose work runs in child processes, which the recorder cannot see. Today the over-wide folder listing catches such changes by accident. Keying listings by names removes at least part of that accident.
- **The measurement applied one day's recordings to ten days of failures.** In one case that produced an apparent miss that was only the tests having changed since: four tests broken on 2026-12-02 by an edit to `dark-factory-orchestrator.yaml` read that file differently by the time today's recording was made.

So the honest statement is that the safety of every row that keys listings by names is not established. The sample found no miss in the form that was tested and at least two in the nearest stand-in for the form the payoff table assumes.

### 4.3 What the recorder costs

- The recorder's six production runs so far took 1.5 to 4.7 hours each (3.7, 4.2, 4.7, 2.7, 1.5 and 3.0).
- Since the recorder joined the background lane on 2026-12-05, a lane pass starts every 7 to 10 hours instead of every 2 to 5. That is how long any failure on main that only a full run would find now takes to be noticed.
- Measured on one process, recording roughly doubles CPU time: 5.9 to 13 seconds for sampler, 182 to 372 for escalation. The plan's figure of "about a third" was wall-clock time for the coverage tool alone.

## 5. Where it would act: what has been ruled since the plan was written

The cache plan dates from 2026-09-19. It projected that the per-test level would take 0.5 to 2 hours a day off merge verifies and 3 to 5 hours a day off task verifies. Three later rulings of yours changed the ground under both.

**The task verify was narrowed (2026-10-20).** A task verify now runs the test files the branch changed plus the module's guard files (tests that check a repository-wide convention), not the module's suite, falling back to the whole module when a conftest or a test helper changes. A changed test file can never be replayed (its recording is void by rule), and guard files read the whole repository. So in a task verify today the per-test level has almost nothing to replay. Task 7254, a human gate, holds the question of widening that floor again once the cache is live in task verifies. The November study measured what narrow task verifies let through to the merge gate at about 25 failures per 100 landings; replay in task verifies was the plan's way of affording a wider task verify.

**Test selection was studied and ruled on (2026-11-02 and 11-04).** The study (`plans/portfolio-review-2026-11-01/followups/test-selection.md`) asked whether to build something that chooses, per verify, which tests to leave out.

- It found that tests whose input is the whole repository, a committed config or the machine itself were 38.5% of test files, 63% to 66% of test runtime and two thirds of real merge-gate failures. No dependency list narrows them.
- It concluded that a separate selector was not worth building, because at the merge gate it would skip exactly what this cache's per-test level would replay. It named the per-test level, in observe-only mode first, as the right form, and priced it at a mean 22% to 24% of runtime per landing, rising toward 69% only if every repository-wide test's inputs were declared narrowly.
- It rejected choosing tests from a coverage map, as going stale at 96 commits a day.
- It found failure history the strongest signal: test files that failed in the last 28 days were 11.7% of runtime and caught 87% of real failures.

From it you approved one further step, in observe-only mode first: a task-verify selector that runs recently failed files, files that import a changed file, and changed files (task 8396, pending behind one other task, with a human gate, task 8397, fourteen days after it lands).

**The rotating merge-test schedule (2026-12-01, amended today).** A merge verify will run only the test files worth running on that tree, with a guarantee that no file is left out for more than seven moves of main. Three points in that plan matter here.

- While the schedule is on, merge-verify test runs are neither replayed from nor recorded in the verify cache (its decision D13). It priced that at 6.1% of merge test-seconds, which was the module level's measured contribution.
- Its turn-on is no longer a decision put to you. Since today's amendment it happens by itself when five fixed measures pass over fourteen days of observe-only running.
- It names a later use for the per-test level and leaves it out of scope: "inputs unchanged" as a reason to stop counting a test file as overdue.

Taken together: once the schedule is on, the per-test level as planned has no merge verify to act on and almost no task verify to act on. The two places it could still earn its keep are the two that these plans themselves point at: letting the schedule skip a test file whose recorded inputs have not changed, and making a wider task verify affordable. Neither has an owner, a design or a number today.

One caution from the schedule plan. It ruled that guard files do not always run, because running all 557 costs 18 points of test time. And it priced three "what changed" rules and adopted none: one caught too little for what it cost, and two grow badly when several requests are verified as one batch. Anything built on recorded inputs has to be priced the same way.

## 6. Options

The gaps come down to seven design questions. Each lists the options and what each costs and buys. Questions A, B and D are the ones a rebuild of the recorder would have to answer. Questions W, C and E are needed for any use of the per-test lists. Section 8 says which of them I am asking you to decide now.

### Question A. What should happen to an access that is not a tracked repository file?

Today the answer is "refuse the test". Different kinds of access suit different answers.

**Things determined by the commit.** I see no reason to refuse these.
- *A folder listing, keyed by the names directly inside the folder* instead of by everything beneath it. This makes the top folder keyable and makes every listing key far narrower. One residual: "names" can only mean names git tracks. An untracked entry (an ignored `*.egg-info` folder exists in the main checkout and not in the lane's) changes what a real listing returns without changing the key. The current design already accepts that for every other folder; this extends it to the top folder, which holds more untracked things than most. A second cost: today's over-wide listing key also catches, by accident, changes that some tests depend on through routes the recorder cannot see (section 4.2). Keying by names removes that accident.
- *A submodule folder, keyed by the revision git pins for it.*

**Noise.** A short named list, ignored: tool caches inside the checkout (`__pycache__`, `.pytest_cache`, `.hypothesis`), and the existence of the checkout's own `.git` entry, which every checkout has. The lanes' own working folders move out of the checkout.

**Files on this machine outside the repository** (`/etc/os-release`, programs on PATH, `~/.claude/settings.json`, the production checkout's account file, paths that do not exist). Three choices:

- *Ignore them as machine state.* Simplest. A cached pass then means "this test passed on this tree, on this machine as it was". If the machine changes, tests that depend on it are replayed until something runs them. A machine change cannot by itself make a bad code change look good, with one narrow exception: if it makes a test read a repository file it did not read before.
- *Put a hash of each into the key,* taken on the machine when the verify decides. Closes that exception for what the test process itself reads. Costs: a new kind of key input that is not a git object id; the paths depend on where the checkout sits, so a checkout elsewhere reads different files than the recorded ones; files that change often (`~/.claude/settings.json`) keep invalidating the tests that read them; a hash of `.env`, a secrets file, would sit in the registry; and it is still incomplete, because child processes read machine files unseen (section 3.3).
- *Remove the dependency:* run every verify with a fixed PATH and an empty home folder, and fix the tests that read the production checkout. The cleanest end state, and useful beyond the cache now that verifies also run on the laptop and a rented host. But it changes what the merge gate itself runs, so it needs its own migration.

**Network connections and reads of git's history stay refused** under every option. They are under 2% of tests in every module.

### Question B. How far should one access spread?

**B1: as today, to every test in the process.** With Question A answered, far fewer things block whole modules, but any refusal that remains while test files load (a `git` subprocess; the live-database probe in fused-memory) still blocks its module, and one new line in one test file can still silently do so. Keys stay as wide as section 4 describes.

**B2: an access made by a test file's own top-level code is charged to that file's tests only.** Accesses made by helper and source modules' top-level code still go to everyone. This is a small change to the plugin. It confines most of the blockers found in section 2.1, which are in test files' own top-level code, but not those in shared helpers (fused-memory's live-database probe would need the helper itself fixed).

**B3: charge every import-time access only to the tests whose file imports the module that made it,** worked out from import statements. Confines everything B2 does plus the helpers. Adds an assumption today's design does not make: a test is not affected by the import of a module that its own file never imports. Needs an import graph and has to handle imports made by name at run time.

**B4: record each test file in its own process.** The same assumption as B3, enforced by the process boundary instead of computed.
- Measured on 24 randomly chosen test files recorded alone (14 orchestrator, 6 fused-memory, 4 shared): all passed; 21 had no blocking access at all at file-load time, under today's classifier; and each orchestrator file's process imported about 436 repository modules against 1,141 in a shared worker (117 in fused-memory, 35 in shared). In a wider pilot of 55 files run alone without the recorder (1,151 tests), every test passed.
- Cost, measured in CPU time on the same 24 files: recording one file alone costs 2.4 times running it alone in orchestrator, 1.8 times in fused-memory and 1.5 times in shared. Starting a process per file adds 1.4 to 5.6 CPU-seconds each, about 3 CPU-hours over all 2,800 test files. Put together, a from-scratch recording of everything would cost roughly one and a half times what today's shared-process recording costs. That is an estimate from small files; a real pilot would have to confirm it.
- A pass earned alone is not a pass earned together. The merge gate runs tests in shared worker processes. A test that fails only when it shares a process with others would be certified by its solo pass, and only the audit would catch it.
- 80 test files carry marks saying which tests must not run at the same time as each other. Running files as separate processes in parallel loses that unless the recorder honours the marks. The pilot ran files one at a time and did not test this.
- Fixtures that are built once per worker today would be rebuilt per file.

**B5: each test in its own process.** About 90,000 process starts per full recording. Not proposed.

### Question W. How much of what a test's file imports goes into the test's key?

This is the question that decides the replay rate, and it is a trade between safety and payoff. A test's process imports hundreds of modules. The test executes code in a handful of them. For the rest, the test may or may not depend on what the module defines when imported (a constant, a class, a registry entry), and no observer can tell which.

**W1: everything the process imported** (today's rule). Safe on this point, and the reason the replay rate is low.

**W2: only modules imported directly by code the test executed.** The idea: a test can depend on a module it never runs a line of only through a name that the code it does run has imported.

**W3: only files the test executed or read.** This is what pytest-testmon, the widely used tool of this kind, does.

W2 and W3 each rest on an assumption that can be wrong, and a wrong assumption means a stale pass is replayed until something catches it. Section 4 gives the measured replay rate of each and what could be established about how often each would have been wrong. As simulated there, the two narrow keys also leave out any non-Python file read while test files load; a real design would have to keep those.

### Question C. Where does a cached pass come from?

**C1: as today.** Any green verify stores a pass under the last recording's input list. Keeps the staleness window of section 3.1. Making the recorder faster shortens the window without closing it.

**C2: only the recorder's own run counts as a pass.** The run that watches the test is the run that proves it. This closes the gap exactly, and I recommended it in the first draft. The critic's review and the later measurements count against it:
- The per-test key contains the kind of verify, the exact command and the orchestrator's commit (section 1.3). A pass written by the recorder matches no verify's key unless those leave the key or the recorder records once per kind of verify.
- Every orchestrator restart would void every pass until a full recorder run had finished.
- It gives up replay rate, because a test whose inputs changed keeps running until the recorder has re-recorded it. On an earlier cut of the simulation (it counted direct commits and step commits as landings, kept listings as built, and counts test executions rather than time, so it is not comparable with section 4.1's table), with a recorder run every 8, 4 and 2 hours the "own files" key fell from 80% to 71%, 74% and 75%; the "one hop" key from 77% to 58%, 64% and 67%; the "import closure" key from 69% to 46%, 51% and 55%; and the key as built from 45% to 32%, 34% and 35%, against 31% for the module level alone.
- The recorder re-runs, at more than twice the cost, every test the merge verify has just run.
- The background lane that would carry this is already short of capacity: at idle priority on this host the audit of `shared` times out (task 11848).

**C3: watch tests on the merge gate too.** Any test that has to run on a verify runs under the recorder, so the pass and its input list arrive together. Best replay rate and no lag. It puts the recorder on the merge path: roughly double the CPU on the tests that run, per-test time limits that are not scaled for it, and any test that fails only under recording would block a merge unless a fallback re-runs it plain. The sibling session's two findings are both of that kind.

**C4: let something else bound the window.** If the recorded lists are used to choose which tests a verify runs, rather than to replay passes (section 5), the passes are the verifies' own runs, as now, and a stale list means a test not chosen when it should have been. The rotating schedule's seven-move rule then bounds how long that can last.

### Question D. What watches the tests?

**D1: today's list of replaced Python functions.** Measured as nearly complete inside a test. Leaves the window before the plugin is armed, and child processes.

**D2: add the interpreter's own access-reporting hook, started with the interpreter.** Python can report every file open, folder listing, subprocess, network connection, SQLite connection and memory map from inside the interpreter, whichever library made it. (Python calls this an audit hook; it has nothing to do with the cache's audit.) It reports no existence checks, so today's replacements for those stay. Measured: it catches the one in-test access today's list missed, and started with the interpreter it would cover the window where the two unkeyed files were found. On its own it added about a fifth to CPU time on one module.

**D3: trace the recorder's run at the kernel.** The only option that would make subprocess tests keyable rather than refused. Measured: about five times the CPU of a plain run; two orchestrator tests fail only under the tracer, and a group of deep merge-queue tests hung under it and crashed pytest; the lighter kernel mechanism needs root on this host.

**D4: forbid instead of watch.** Run tests in a sandbox where undeclared reads fail, as Bazel and Pants do. It requires declaring every test's inputs by hand. Not proposed.

### Question E. What does the safety net do when the cache is wrong?

**E1: the audit charges per-test replays.** Needed before the per-test level is ever switched on for merge verifies.

**E2: replays in task verifies become chargeable.** Today they are invisible to the audit (section 3.2). The plan's reason for letting task verifies go first was that the merge gate re-runs everything; with the rotating schedule on, it will not. Needed before the per-test level is switched on for task verifies.

**E3: a caught test stops being cached, automatically.** On a per-test leak the audit also deletes the test's recording, stops caching that test, and files a task naming the files that changed between the last commit where the test passed and the first where it failed and that were not in its key. Closing that task re-admits the test. No human queue.

**E4: tell a missed input from a machine change or a flaky test.** With most tests replayed at most landings, almost any red the audit confirms would otherwise be charged to the cache. The audit already keeps, per test, the last commit it saw pass and the first it saw fail. A leak is then a failure where the test was replayed, not run, at every landing in between.

**E5: scope of the off-switch.** Today two leaks in seven days turn the whole cache off for fourteen days. The alternative is that per-test leaks turn off only the per-test level.

### Question F. The module level and the costs

**Module level.** Keep it as it is and record the gap in the plan (task 9027 does this); or add to each module's key the files its tests were recorded reading outside its folders; or let a module's test leg replay whole only when every one of its tests would. The last depends on recordings being complete.

**Keying cost.** Keying 20,000 tests with 400 shared inputs each takes 38 to 47 seconds (task 12825's measurement). Storing each shared list once and hashing it once fixes that; tasks 12825 and 12707 already propose it.

**Restart cost.** Every key contains the running orchestrator's commit, so every cached pass is discarded at each restart. Under today's rule the next verify re-earns them. The schedule plan's amendment adds four deliberate restarts.

## 7. Can detection be perfect?

No. The reasons, one by one, and what can be had instead.

**The repository files a test's process reads can be seen almost completely.** For a test whose behaviour depends only on what it reads, watching one run is enough: if nothing it read has changed, it will read the same things again and reach the same result. Measured on the two modules that could be checked in full, today's observer already sees nearly everything inside a test, and its real hole, the window before it is armed, is closable. Strictly complete observation needs kernel-level tracing, which cost five times the CPU and broke tests.

**For a large share of test time, the correct answer is "the whole repository".** Tests that walk the tree, run `git ls-files` or check a repository-wide convention depend on everything. Detecting that perfectly does not make them cacheable. The November study put such tests at 63% to 66% of test runtime. This session's nearest measure: tests that start a subprocess or open a network connection, which is how many of them do their scanning, are about 40% of test time.

**What a test takes from modules it imports but does not run cannot be observed.** This is Question W. The only fully safe answer is "everything", and that answer costs most of the payoff. Any narrower answer is a bet whose size can be measured but not reduced to zero.

**State shared inside a process cannot be pinned on one test.** If a test passes only because another test, or the import of some module, left something behind, no observer of file access will connect them. Only isolation removes this.

**Some inputs are not inputs at all:** the clock, random numbers, machine load, other programs. A test that depends on these has no key that predicts it.

**Precision cannot be perfect either.** That a test read a file does not mean its result depends on that file. So a safe key is always somewhat too wide, which costs runs that were not needed and never a wrong pass.

Every system I could find concedes the same. The research tool closest to this design (Ekstazi) states that it observes a single run and that a dependency appearing only in another run is missed. Meta's test-selection paper says a perfect strategy "is not feasible" and runs everything every few hours. Bazel documents that its hermeticity "is not enforced". Datadog's product lists data files, external services and shared global state as things it cannot see. In each case the answer is the one this design already has: an observer as complete as is practical, and a background run of everything.

So the honest target is:
- every repository file a test reads is in its key;
- anything that cannot be keyed is refused, and the refusal costs only the tests that actually do it;
- anything the observer misses is caught by a later full run and then never cached again.

## 8. What I recommend, and what I need you to decide

### The recommendation in one paragraph

Do not build per-test replay now, and do not rebuild the recorder now either. The per-test level as built would add about four points of test time to what the module level already gives (the module level replays a whole module's test run when nothing the module is keyed on has changed). A rebuilt one might add about twenty on an optimistic model, and up to thirty-five with the narrowest key, by a bet whose safety this session could not establish. And under the rulings as they stand it would have almost nowhere to act. The two places it could act are the ones your own plans point at: letting the rotating schedule skip a test file whose recorded inputs have not changed, and making a wider task verify affordable. Whether either is worth the build can be measured from data the recorder already collects, without changing a verify. Measure that first, then decide once.

### The small step I recommend now

Four small pieces of work. None changes what a verify does, and none changes what the recorder refuses.

1. **The recorder keeps each run's raw observations instead of deleting them, and runs at most once a day.** The raw observations already hold what every test read and executed, including the tests it refuses. That is what this session's measurements were made from, copied out of one live run before it was deleted. Keeping them means writing them outside the lane's checkout; a run's worth is about 260 MB, so they need a retention limit. The background lane has no "once a day" setting, so the recorder itself would skip a run, reporting success, when the last one is under a day old.
2. **A weekly report, computed off-line** from those observations and from real verify outcomes. When the rotating schedule's observe-only mode exists, the report also reads its record of what it would have left out; that mode's tasks are filed and none has started. It judges each day's verifies with that day's recordings, and answers two questions for two or three key widths. How much test time sits in tests whose recorded inputs did not change, out of everything and out of what the schedule would still have run? And which real failures were in tests whose recorded inputs did not change? The scripts written for this session are the prototype (section 10).
3. **The fix you approved through the sibling session** (a second session that investigated why three modules fail only under the recorder): the recorder reads a started program's file only after the test phase has closed, never while the test runs. It stops the recorder turning client-feed red. It has to land after task 13024, that session's guard against the recorder observing its own bookkeeping. Like any edit to the plugin file, it empties the module-level cache once.
4. **The cache plan records what this session found,** as conditions for ever switching the per-test level on. Task 9027, a documentation task that is already open, already records that the audit cannot charge per-test replays. It would add section 3.1's gap, the two further holes of section 3.2, and the measurements.

Then **one decision task put to you**, on a timer of fourteen days after the report's first run: build the per-test level for one or both of those two uses, wait for the schedule's data, or stop and switch the recorder off. If the answer is to build, section 6 is the menu, and the build is sized then.

I would file the four pieces as ordinary tasks and the decision as a human gate behind the report. Allowing for the work to land and deploy, the decision would reach you in about four weeks. The schedule's own observe-only mode will take at least as long to produce data, and by its amendment it then switches itself on when its measures pass, so the first report may have to price the schedule use from recordings alone. That does not close the question: the schedule's rule about the cache can be changed while the schedule is on.

What this costs: four small tasks, and a recorder run a day (1.5 to 4.7 hours of the background lane each, against one on every pass now).

What it risks: if the answer turns out to be yes, the build starts about a month later than if you ordered it today.

What stopping instead would forfeit: the value of those two uses, which nobody has measured. The twenty to thirty-five points above are replay in merge verifies, which the schedule's rule removes anyway. The report is what puts a number on the two uses.

### What I need you to decide

**Decision 1. The direction.** Four choices:

- **Measure first,** as above, and decide at one gate.
- **Rebuild the recorder now** so that it produces a list for about nine tests in ten, and decide what to use the lists for afterwards. That is section 6's Questions A, B and D: stop refusing what the commit determines or what is noise; record each test file in its own process; watch from interpreter start. It is a larger build, it raises the recorder's cost to between one and a half and two times today's, and it needs one change on the verify path first, because as built every verify on the main host would start computing keys for a hundred thousand recorded tests (task 12825 measured 38 to 47 seconds per 20,000).
- **Build per-test replay now.** The rebuild above, plus deciding today how wide a key is, where a cached pass comes from and what the audit does (Questions W, C and E), plus reopening the rotating schedule's rule that the cache is off for merge-verify test runs.
- **Stop now.** Switch the recorder off, keep the module level, keep the recordings captured today.

Recommendation: measure first.

**Decision 2. The recorder in the meantime.** Until piece 1 lands, leave it running on every pass of the background lane, or switch it off now?

Recommendation: switch it off now, and let piece 1 bring it back at once a day. Today it records one small module and throws the rest away, and it has slowed the audit from a pass every 2 to 5 hours to one every 7 to 10. That pace is how long a failure on main that only a full run would find takes to be noticed, whether or not anything is being replayed. What waits if it is off: the production check of task 13024, and the first use of task 12728, which will name the tests that fail only under recording. Both need recorder runs, and both would get them when piece 1 lands. If you would rather have those checks sooner, leave it running; the cost is the slower audit for a week or two. Switching it off is one configuration line and takes effect without a restart.

**Decision 3. Task 11957,** which would mark every flagged test as "reads repository state" and switch on a mode that fails unmarked tests. It is deferred until you rule. Retire it?

Recommendation: yes, and at the same moment re-point task 7254 (the human gate on widening the task-verify test floor) at the decision task above. Task 7254 depends on 11957, and cancelling 11957 alone would let 7254 fire fourteen days later on a premise that no longer holds.

### Only if you choose to rebuild the recorder now

These are the choices inside that build, with my recommendation for each. Section 6 has the options in full.

**Files on this machine outside the repository** (`/etc/os-release`, programs on PATH, `~/.claude/settings.json`). Ignore them as machine state, or put a hash of each into the key?

Recommendation: ignore them, and have the recorder's report list which tests read which. Hashing them has real costs (section 6, Question A) and would still be incomplete, because child processes read machine files unseen.

**How the recorder runs tests.** One process per test file, or shared worker processes with a narrower charging rule?

Recommendation: one process per test file. It makes whatever one test file does when it loads cost only that file's tests, permanently. Measured on small samples run one at a time, it costs about half as much again as today's recording in CPU, before the interpreter-start watching adds perhaps a fifth more; at one run a day that is several hours of the background lane. It has to honour the "do not run together" marks that 80 test files carry. And it certifies a test running alone while the merge gate runs tests together.

**Folder listings keyed by names.** Worth a great deal of replay rate (in orchestrator the narrowest key replays about a third of tests without it and about four in five with it), but it removes an accidental protection (section 4.2).

Recommendation: yes, together with treating a guard that only looks for stray entries as not being an input of the test.

**Kernel-level tracing,** so that tests which start subprocesses get lists too.

Recommendation: not in a first build. Those tests are about 40% of test time, so this is where "not now" costs most. But tracing measured at five times the CPU and broke tests.

**One failing test blocking a whole module's recordings** (the question the sibling session handed over).

Recommendation: record every test that passed. Refusing only the tests that ran after a failure in the same process, which I first proposed, adds little: a passing test can leave state behind as easily as a failing one (section 3.4).

### What I am not asking you to decide

- **Key width, where a pass comes from, and what the safety net does** (Questions W, C and E). They are needed for any use of the lists, replay or choosing tests. The decision task is where they get settled, with the report's numbers.
- **Running verifies with a fixed PATH and an empty home folder.** Worth its own plan.
- **The tests that read the production checkout's account file,** 8% to 17% of sampled tests in three modules. A test defect; I would file it as ordinary clean-up after you rule.
- **Commits made directly to main get no verify.** While checking failures, the leak seat found one that broke four tests on main for two and three quarter hours. Outside this redesign, but worth knowing.

## 9. Existing tasks, and the sibling session

### What happens to the existing tasks

Nothing below has been changed by this session, with one exception noted first.

**Task 11957 was about to run and is now held.** That task marks every test the recorder flags as "reads repository state" and then switches on a mode that fails any unmarked test that does so. It went back to pending at 17:36 UTC today, once the two recorder runs its hold was waiting for existed. As written it would mark of the order of 15,000 to 25,000 tests. I told the dark-factory escalation watcher, and it deferred the task at 19:18 UTC until you rule. Task 7254, the human gate on widening the task-verify test floor, depends on it and stays held.

| Task | What it is | Under the redesign |
|---|---|---|
| 11957 (deferred, see above) | Mark every flagged test, then enforce | **Retire as written** (Decision 3). Most of what it would mark is what a rebuilt recorder would stop refusing. The marker stays as a manual way to opt a test out of caching. |
| 7254 (human gate) | Widen the task-verify test floor again once the cache is live there | **Keep, re-pointed** at the decision task of section 8, in the same step that retires 11957. A cancelled task counts as a satisfied dependency, so cancelling 11957 alone would release this gate. Its own notes say no task owns switching the cache on for task verifies. |
| 8396 (pending) and 8397 (its human gate) | Task-verify selector: recently failed files, files importing a changed file, changed files; observe-only first | **Unaffected.** It works out "imports a changed file" from import statements and does not use the recorder. The weekly report can compare the two. |
| 8400 (pending) | A path rule for task verifies in the single-module projects | **Unaffected.** |
| 12729 | Stop refusing tests over `/etc` reads | **Superseded** by Question A. |
| 12738 | Orchestrator's guard around subprocess starts makes every spawn look like the test's own | **Fold in.** It decides which subprocess starts are charged to orchestrator tests. It is not the cause of the module-wide refusal, which the trace puts on four test files that start a subprocess when imported. |
| 12706 | Document the routes the recorder cannot see, and decide each | **Superseded** by Question D and section 3.3's measurement. |
| 12710 | The recorder refuses a path it cannot place | **Keep**, small and independent. |
| 12825, 12707 | Per-test keying is slow; shared input lists are stored once per test | **Absorbed** into Question F. |
| 12737 | Cost of the enforcement patches on every test | **Moot** if enforcement is retired with 11957. |
| 12735 | The plugin file is too large and holds several separable layers | **Fold in.** |
| 12802 | Merge the cost-class plugin's and the cache plugin's two sets of replaced functions | **Coordinate** with Question D. |
| 13026 (filed today) | Coverage's own path checks are charged to a test that wraps `os.stat` itself | **Keep**, small; found by the sibling session's fix. |
| 11848 | The audit of `shared` times out at the lane's idle priority | **Keep.** It is evidence for how little spare capacity the background lane has. |
| 9027 (documentation) | Record the key-input gaps as preconditions for switching the cache on | **Keep.** It already records that the audit cannot charge per-test replays. Add section 3.1's gap, the two further holes of section 3.2, and the measurements. |
| 12728 (pending) | Make the recorder name the failing tests when a module is red only under recording | **Keep.** |
| 9094 (in progress) | Extend the audit to lint and type-check legs | **Keep.** It edits the same audit code that per-test charging will; that should land after it. |

### The sibling session

A second session investigated why client-feed, fused-memory and sometimes dashboard fail only when recording is on. It found two causes, both in the recorder's own bookkeeping rather than in what it keys, and handed two questions to this redesign with your approval.

**Handed over, already decided by you:** today, on every subprocess start, the recorder opens the program being started to see whether it is a Python script, and two client-feed tests that watch file opens themselves see that. You approved the fix shape: read the program's file after the test phase has closed, never while the test runs. I will carry that, with the conditions the sibling's critic set, into the task set that follows your rulings (section 8, piece 3).

**Handed over, open:** whether one failing test should keep blocking a whole module's recordings. Without the recorder, the audit saw at least one failing test in orchestrator in 33 of its last 105 runs, in scripts in 13 and in shared in 7. My answer is in section 8.

**Filed by the sibling, not to be duplicated:** task 13024 (a guard so the recorder never observes its own bookkeeping, which fixes fused-memory's two failures) and task 13033 (rework a dashboard test that uses a time budget as a correctness check).

## 10. How this was measured

| Evidence | Where |
|---|---|
| Production recorder log, every refusal with reasons, commit 77417b | `<main-checkout>/data/orchestrator/offline-lane/verify-cache-record/20261206T130604-77417b/detect.log`; digests in `<tmp-scratch>/` |
| Which code makes each blocking access | scratch clone at commit 77417b with a trace added to a copy of the plugin; `<scratch>/trace/<module>/` |
| Production recordings used for the replay simulation | copied from the live recorder run at commit 306f60 before it deleted them; `<scratch>/lane-shards/` |
| Replay simulation | `<scratch>/sim/` |
| Recorder against the kernel's trace | `<scratch>/k/` |
| Leak measurement | `<scratch>/leak/` |
| Per-file start-up, isolation pilot, per-file recording cost | `<scratch>/startup_cost.tsv`, `isolation_pilot.tsv`, `perfile_record_cost.tsv` |

Limits worth knowing:
- The trace runs collected every test file of a module but ran only a random sample of tests (about 1 in 5 to 1 in 200, depending on the module) plus hand-picked examples. The "where it comes from" column of section 2.1 is from those runs.
- The kernel comparison covers sampler and escalation in full and 357 hand-picked orchestrator tests. It does not cover fused-memory, dashboard, shared or the scripts modules.
- The replay simulation applies input lists recorded at one commit to a week of earlier trees, and assumes a pass was always available from the previous landing unless stated. For the module level, where a real figure exists, that model gives two and a half times the measured rate.
- The leak measurement likewise applies one day's recordings to ten days of failures, and tested the keys with folder listings as built, not keyed by names.
- The per-file figures (start-up cost, the isolation pilot, recording cost) come from 24 to 55 small, randomly chosen files and were run one at a time.
- To trace fused-memory I ran its ordinary test command on the scratch copy. That command makes the same import-time connection attempts to the live databases that every merge verify makes.
- Everything was read-only on production. The one production change connected with this session is the watcher's deferral of task 11957.

## 11. Addendum, 2026-12-07: Leo's response, two more measurements, the revised recommendation

### 11.1 What Leo said

- He did not know that the rotating merge-test schedule switches the cache off for merge-verify test runs, and does not want it. He expected the two to be complementary. He confirmed that the schedule plan's rule is to be reopened for the per-test level and that amendments to both plans are to be drafted.
- Tests are supposed to be deterministic on the state of the code under test. Where one is not, consider hard whether it should be tested at all, and to what depth.
- The exact source dependency of each test is knowable in principle. Coverage tracks it; static analysis bounds it; the information is in the interpreter. The key should be narrowed toward it; the questions are access, development effort and runtime overhead.
- A test that really depends on something it should not is a test defect, to fix in the test. A test that only appears to the tools to depend on something is a tooling defect, to fix in the tool or by making the test more legible.

This reverses the recommendation of section 8, which rested on the schedule's rule standing.

### 11.2 Can the cache and the schedule work together?

At the module level, no. A module-level key covers one whole module run and the exact command, and under the schedule every merge verify runs a different subset.

At the per-test level, yes, with three changes:

1. The per-test key stops including which other files were selected. Today the exact command is in the key, so the schedule's exclusion list would change every key on every verify.
2. A test file whose recorded inputs are unchanged since its last real pass stops counting as overdue. The schedule then spends its budget on files a tree could have affected, plus a slow rotation of everything. The schedule plan names this use itself and leaves it out of scope.
3. Two leak books. A failure in a file the schedule left out by its value rule is a schedule leak, at the rate that plan accepts. A failure in a test replayed because its inputs were unchanged is a cache leak, expected near zero, and it demotes that test.

Each covers the other's weakness. The cache tells the schedule what a tree cannot have affected. The schedule and the background full runs give the cache a real run of every test within a bound, which is what makes a narrow key an acceptable bet.

Two seam problems already visible:

- **Remote hosts.** More than half of merge verifies run on the laptop, which holds no recordings. The schedule already ships a remote host its list of files to leave out; per-test replay would have to ship the same way.
- **If unchanged inputs exempt a file from the seven-move rule, something else has to really run it.** The recorder's own periodic run and the audit are the candidates.

A design seat is working through the seam between the two plans.

### 11.3 Narrower keys: measured

A seat took about 2,100 sampled tests across nine modules, for which line-by-line coverage per test exists, and replayed the same 238 merge verifies. The figure is the share of tests whose key would not have moved, weighted by each module's real test count.

| Key | Tests replaying |
|---|---|
| Everything the test's file imports, directly or indirectly (whole modules) | 61% |
| Modules imported directly by code the test ran (whole modules) | 75% |
| Only the files the test ran or read (whole files) | 89.1% |
| Only the functions the test ran, plus each file's import-time surface | 89.8% |
| Only the definitions that the code it ran refers to, by name, within those files | 92.8% |
| The same, also following those names into modules the test never ran a line of | 90.6% |
| The same, with every soundness patch the seat could identify | 87.9% |

- **Function level adds under a point.** When a file a test uses changes, its signatures or top-level code nearly always change too.
- **Name level is the rung worth building, for safety rather than rate.** The "files it ran or read" key ignores anything a test takes from a module it imports but never runs a line of. Following names closes much of that hole and still replays 88% to 91%. The whole-module ways of covering the same hole replay 61% to 75%.
- **Where name-following still under-keys in this code base:** attribute lookups by computed name (141 places in 86 files); imports made inside functions (664 in 85 files); names re-exported through a package's `__init__` (followed no further, 1,070 times); top-level code that changes an object another module defined. The tool should fall back to the wide key where it sees these.

Limits: counts of tests, not test time; a pass assumed available from the previous merge verify; input lists recorded at one commit applied to a week of trees; the scripts module's sample was lost and tests/scripts stands in for it.

### 11.4 The tests that start subprocesses: what they are

Counting each test once, these are 38% of test time, in 732 test files; the 40 heaviest files hold half of it.

For the scripts module, which holds 47% of that time (4,283 tests, 3,925 test-seconds), a scratch run logged what every such test starts. Each test is counted once, under the hardest kind of child it starts:

| What the test starts | Share of that time | Tests |
|---|---|---|
| A shell running a script that is a repository file | 37.5% | 875 |
| A Python child running a repository script | 28.9% | 1,275 |
| `git` acting on the repository itself (listing files, hashing, checking ignores) | 8.7% | 304 |
| Another program handed a repository file | 1.3% | 119 |
| A shell running a script from a temp folder (a fake `claude`, a generated wrapper) | 9.1% | 401 |
| A Python child running inline or temp code | 4.1% | 192 |
| Only children that name nothing in the repository (mostly `git` in a temp repository) | 10.3% | 1,117 |

So in scripts, two thirds of this time is tests that really run a repository script. That is a real dependency the recorder cannot see into, not a false alarm. Pure false alarms are a tenth of the time but a quarter of the tests. This corrects what I told Leo before the measurement, that most of this class looked like the recorder assuming the worst.

By Leo's two columns:

- **Tooling defect, the tool is wrong:** children that name nothing in the repository are refused only because they inherit pytest's working folder.
- **Tooling gap, the tool cannot see:** children that run a repository script. A Python child can carry the recorder. A shell script needs tracing, or its inputs declared.
- **Real whole-repository dependency:** `git` listing or hashing the repository's own files.

Limits: the run read only the first eight arguments of each command; a script in a temp folder may wrap a repository script; three tests failed on the scratch copy. The same run for the other modules was cut off by the two-hour limit on background jobs and its orchestrator data was not saved. For orchestrator the only evidence is the earlier kernel trace of 357 hand-picked tests, in which about four in five programs run were `git` and children read tracked repository files in six cases.

### 11.5 Revised recommendation: build, in this order

1. **Rebuild the recorder so that every refusal is a named defect.** Section 6's Questions A, B and D as recommended there: stop refusing what the commit determines or what is noise; record each test file in its own process; watch from interpreter start. Add: follow Python children; stop treating an inherited working folder as a read of the repository; and replace the 1.2 GB refusal log with a report in two columns, tests that depend on what they should not, and things the tool cannot yet see.
2. **Compose with the rotating schedule.** Amend both plans as in 11.2.
3. **Name-level keys,** with a fall-back to the wide key where the code does lookups the analysis cannot follow.
4. **Restructure the heaviest whole-repository checks** so that each case depends on one file, and replays per unchanged file.

The weekly off-line report of section 8 stays, as the instrument that shows which step is paying and catches a wrong key before anything is switched on.

### 11.6 Open design questions for the amendments

**Where a cached pass comes from.** Today a pass is stored under an older recording's input list (section 3.1). The sound alternatives are the recorder's own run only, or observing a test at the verify whenever it has to run. With narrow keys about one test in ten has to run at a merge verify, so observing those there costs little and runs each test once, where a background recorder would run it a second time. It puts the recorder on the merge path, so it needs a plain re-run for any test that fails only under observation. My lean is observing at the verify; it has to be priced.

**Tests that run a repository shell script.** About 7% of all test time in scripts alone. Trace only those tests at the kernel while recording, declare each script's inputs, or leave them uncached and let the schedule rotate them. My lean is to leave them uncached at first and name them in the report.

**Still open from section 8:** whether to switch the recorder off until the rebuild lands, and whether to retire task 11957 and re-point task 7254.

