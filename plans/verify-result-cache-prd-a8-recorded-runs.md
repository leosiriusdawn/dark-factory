# Verify-result cache, amendment A8: recorded runs, for tests that each run in a process of their own

**Status:** author-complete, 2026-12-25 (Leo and claude-interactive); revised the same day at decompose, after
four independent reviews (A8.13). Amendment to `plans/verify-result-cache-prd.md` ("the plan"). Replaces its
§ "Reify seam contract" (the step skip-set, never built). First user: reify, whose side is reify
`docs/prds/v0_6/skip-unchanged-tests.md`. **Approach:** B+H.
**Code anchors** are by symbol, read at dark-factory main `dd2accd1d7` and reify main `a9d1b355c0a`
(2026-12-25). Re-locate them when implementing.
**Evidence:** `plans/verify-result-cache-prd.evidence/recorded-runs/REPORT.md` and the reports beside it.

## A8.0 Terms

- A *unit* is one test that runs in a process of its own: one Rust test under nextest, one reify infra
  script, one GUI test command. A *class* is a family of units: `rust`, `infra`, `gui`. The plan already uses
  "unit" for a tree, a module or a pytest test, so code, event fields and commands say `test_unit` for these.
- A *program* is a compiled test program. One program holds many Rust units.
- A *recording* says that a unit passed, which program and command it ran, and everything it observed.
- A recording *holds* on a tree when its command is the same and every observation, asked again, gives the
  same answer. A unit *replays* when a recording holds: it does not run, and its earlier pass stands.
- An *observation* is one thing a run asked the system and the answer it got.
- A *divergence* is evidence that a recording was not the whole truth (A8.6).
- A *session* is one verify's use of all this: a directory the dispatcher prepares and the calls share.

## A8.1 What Leo has ruled (2026-12-25, reify esc-7700-3)

1. A PRD, covering "All tests".
2. Owner: "DF. We should also be able to skip the build of a test that doesn't need to be [r]un".
3. Rollout: "run it for a day in log mode, escalating, debugging and filing without human attention whenever
   there's a divergence, repeat until there's a clean day, then debug leaks assiduously and fix root causes."
4. Only a missed input restarts the clean day. Unstable tests are pinned and filed.
5. A permanent 2% spot check of test programs is the audit for these units. Milestone 13342 still decides the
   audit for dark-factory's own Python tests.
6. "Share passes": a pass in a task verify may stand at the merge verify. This departs from the plan's I4, for
   these units only.
7. After two missed inputs in seven days a class returns to log mode, and may turn itself on again without a
   person. This departs from the plan's I5 and decision 7, for these units only.

They also asked whether coverage or another measure could cache at a finer grain than a whole program. Measured
the same day: not usefully. When a program had changed, 4 of 42 compiler tests, 0 of 7 modal tests and 0 of 37
`eval_core` tests entered none of the changed functions, on a comparison that flatters the idea. A8.12 item 5
says when to look again.

## A8.2 Goal

An operator sees, on a reify verify event, how many units replayed, how many ran and why, which programs were
not built, and the time this saved. With a class on, a verify whose change reaches none of a program's inputs
neither builds nor runs that program.

**Projections, not signals** (reify, verify-trial, seven days to 2026-12-24). Running Rust tests takes about
3.3 h/day in merge verifies and 5.5 h/day in task verifies. A replay model with known gaps in its input lists
put 358 to 379 s of a passing merge's 773 s of test execution as skippable. The task share and the build share
are not measured.

## A8.3 The idea

A deterministic program given the same bytes, arguments and environment asks its first question of the system.
If the answer is the one it got last time, it asks the same second question, and so on to the same result. So
a recording needs no declared input list.

It fails only where something the process depends on was not observed. Known cases, which nothing here
prevents and only the loop or the spot check can find: time and date, randomness (random devices included),
scheduling, and the modification times and sizes a `stat` returns. A8.4 closes the others that were found in
review.

**Why this is not stage 2's design.** A pytest test shares a process with others, so its inputs must be
inferred from the functions it executed. These units do not. Stage 2 (task 13342) stays as it is.

**Builds.** A compile is also a run with inputs. A *build recording* says which program content, holding which
tests, came out of which inputs. Its input list is the one read *after* the build that made it. A list read
before a build describes an older tree: it does not name a file the new sources have just begun to include.
When the inputs are unchanged, the content and the test list are known without building, the units can be
decided, and a program all of whose units replay is left out. When the inputs changed, the program is built; if
its content comes out the same, its units may still replay.

## A8.4 Contract

### The session

The dispatcher prepares a *session directory* for each verify and hands the verify command three variables:

- `DF_VERIFY_UNITS`: the absolute path of an executable in the dispatcher's deployed code. On a runner it is the
  gate checkout's, worked out there; the dispatcher's own path would be wrong.
- `DF_VERIFY_UNITS_SESSION`: the session directory, private to this verify.
- `DF_VERIFY_UNITS_ON`: the classes whose state is `on`, for a project that must stand another mechanism down.

All three unset means no cache: the project builds and runs everything. They are not handed over when no class
is allowed, when `DF_VERIFY_CACHE=off`, or while the plan's kill switch is live. `run` removes all three from
what it starts, so a test that itself runs tests is observed once, from outside.

`session.json` in that directory (`df.verify-session/1`) says what only the dispatcher knows: the role, whether
this is a retry, whether this `target/` may become the warm base (R9), each class's state, the pinned units and
the units in open flake debt, the spot check's share and seed, the time by which the verify command will be
stopped, and the file of recordings. The executable keeps the rest of its state there too: a journal, written
before each replay takes effect, and the traces. The directory dies with the verify.

`$DF_VERIFY_UNITS session --store <dir>` prepares a session on a private store. That is how a person, a fixture
or a leaf's own check uses the calls without a dispatcher.

### The calls

| Call | When | Meaning |
|---|---|---|
| `begin --programs <file> --policy <file>` | before a pass builds its test programs | the programs this pass would build. Answers the names to build |
| `open --programs <file> --policy <file>` | after that build and its listing, before the pass runs | the built programs. Makes build recordings and decides the pass's units |
| `run --class <c> --unit <id> --attempt <n> [--output <path>] --policy <file> -- <argv>` | as the prefix of every test process | replays, or runs `argv` observed. Its exit status is the test's |
| `close --rerun <command>` | once, at the end, on every exit path the project controls, the project's own verdict being fixed | the later runs (A8.6), the canary, and the session report |

`begin` and `open` belong to compiled programs and are called once per pass. A unit of another class is decided
at its own `run`. A verify without a Rust pass calls only `run` and `close`.

```
# begin and open: one JSON document, schema df.verify-programs/1
{ "class": "rust",
  "launch": {"files": [".config/nextest.toml", ".cargo/config.toml", ...],     # what decides how a test is
             "facts": {"nextest": "0.9.136", ...}},                           # started, apart from the test
  "programs": [
    { "program": "reify-eval::harness_modal@debug",   # nextest's binary id, "@", the pass that builds it
      "selection": "<hash>",                          # below
      "facts":   {"rustc": "...", "flags": "...", "packages": "workspace", "features": "...", "native": "..."},
      "path":    "target/debug/deps/harness_modal-...",                    # open only
      "inputs":  ["crates/reify-eval/src/lib.rs", "Cargo.lock", ...],      # open only: read after the build
      "input_dirs": ["crates/reify-eval", ...],                            # open only
      "input_env": {"NAME": "value or null", ...},                         # open only
      "tests":   ["free_vibration::...", ...] } ] }                        # open only
# answer of begin: df.verify-build/1
{ "build": ["reify-eval::harness_modal@debug", ...],
  "left_out": [{"program": "...", "tests": ["free_vibration::...", ...]}] }
```

- **Names.** A Rust unit's id is `<program>$<test>`, as nextest writes it in `NEXTEST_ATTEMPT_ID`. An infra unit's
  id is the script's path. A GUI unit's id is a name the project gives its command. `debug`, `release` and
  `debug+gui` are passes, so one test built two ways is two units.
- **Inputs.** A build recording stores the content of every file in `inputs`, the names of all files under each
  directory in `input_dirs`, `input_env` and `facts`. The directories are the packages the program is built
  from and any directory a build script declares, so a file that newly appears, or that would now be a second
  candidate for a module, changes the inputs. `begin` asks a *recording's* lists again; the document it is
  given carries none. A program sent to `open` without `inputs` gets no build recording.
- **Features.** Which packages one cargo command selects changes the features its members are built with. So
  `packages` is `workspace`, or the exact list a `-p` command named.
- **Selection** is the hash of what decides which of a program's tests a verify would run: the project's
  standing filter expression, the ignored-test choice, and the runner configuration's filter keys. It leaves out
  the packages a verify covers and the ids of a retry. Those decide which programs are in the document, or, for a
  retry, that nothing is left out. A build recording keeps the program's tests per selection, and `begin` leaves
  a program out only under a selection it has recorded for exactly that build. A changed filter therefore
  builds; it can never silently drop a test.
- **How a test is started.** A program that is left out never reaches `run`, so nobody asks its units' commands
  again. `begin` therefore compares the *launch*: the environment `begin` itself was given, after the policy;
  the processor count, affinity and resource limits; and the content of the `launch` files and facts. Everything
  a test is started with follows from those. A recording stores the launch of the verify that made it and the
  command `run` saw. A program is left out only if the launch is equal. Where the launch was equal and the
  command was not, the report names the variable, and the program is built until the policy fixes it.
- **Outputs.** `--output` names a file outside the unit's temporary directory that it writes for its caller, such
  as a count of its tests. Its content is stored with the recording and written again at a replay. Its path is a
  placeholder in the stored command.
- **Policy.** The project's `--policy` file, tracked in its repository, has three kinds of row: a variable to fix
  or remove, a path to ignore, and a unit never to trace. A row of the last two kinds can hide an input or keep a
  unit out for good, so it carries an owner, a live task or a ratification, and the loader refuses it without
  one. The ignore list starts with the three kinds in the table below and nothing else.
- Every document above has one typed loader, which refuses what it does not know and names the field.

### Observations

`run` gives the unit a temporary directory of its own, points `TMPDIR` at it, sets `PYTHONDONTWRITEBYTECODE=1`,
and traces the unit and its descendants with the options `df_child_trace.py` uses; one place builds that
command line for both. The tracer is in production for the observed pass, inside pytest only and for reads only:
`_read_open` drops opens carrying `O_WRONLY` or `O_TRUNC`, takes `O_RDWR` and `O_CREAT` opens for reads, and the
parser drops the rename and removal calls strace prints. Leaf B adds a start outside pytest and the parsing of
writes. `df_access_classes.py::classify` stays the one table of what kind of path an access touched. The table
below says what is stored for each kind, and is where A8 differs from A7: A7 ignores host libraries, A8 hashes them.

| Observed | Stored as |
|---|---|
| a file of the checkout that git tracks, read | the object id of its bytes, and its mode |
| any other file read, executed or mapped (host libraries, tools, `target/`, `gui/dist`, `node_modules`) | its content hash and mode |
| a test program | its *content identity* (below) |
| a path asked about and not read: existence, type, access, link target | the question and its answer, an error included, with type, permission bits and link target |
| a path probed and absent | absence |
| a directory opened | the names and types of its entries |
| a Python bytecode file | its content, and that of the source file it was compiled from. Without that source, the unit is not recorded. Python compares only the source's time and size, so the source's content is asked too |
| a device, pipe or terminal | its type |
| anything the unit's own process tree made inside its temporary directory | nothing |
| a path on the ignore list (`/proc/self`, cgroup files, `/dev/null`) | nothing |
| a write anywhere else, except to an `--output` | the unit is not recorded: another unit may depend on it. A write is an open that is not read-only, and any call that creates, removes, renames, links or changes a file's metadata |
| a connection outside its own process tree, another process's `/proc`, git's refs or object store | *live*: the unit is not recorded |

**What the unit saw, and not what came later.** The collector reads these answers after the unit has ended, so it
must know that nothing changed in between. An observed file outside the unit's temporary directory counts only
if its change time is older than the unit's start. An absent path counts only if it is still absent and, in a
directory a verify can write, that directory has not changed since the unit's start either. Otherwise the unit
is not recorded. So a unit that reads what another unit writes is never recorded, whichever ran first.

**Before a build.** Observations are asked again at the decision: at `open`, at `run`, or at `begin` for a
program that may be left out. A program with a unit that read the *content* of a file a verify can write is always
built. Absence in such a directory (every program probes `target/` for its libraries) is asked at `begin`, and
again at `open` for the programs left out; if it no longer holds, the session is void (R1).

Units not recorded are counted by reason in the report. No task is filed for them in this version: by text
search 72 of 315 reify infra scripts touch git's store and 74 of 439 files of infra tests name a fixed `/tmp`
path, and that work must be priced before it is asked of anyone.

**Content identity** is the hash of a program's loaded sections without the build id. Debug sections are left
out because rustc writes a per-session suffix into them. Three of eight programs in an earlier sample differed
for reasons nobody found, so reify's leaf π compares every program of two builds of one tree before a class is
allowed. An unstable identity costs replays and false *wrong build* reports; it cannot cause a wrong replay.

**Environment.** `run` starts the unit with every variable the policy names set to a fixed value or removed;
all others are part of the command. So the unit cannot see a variable that the record does not. A varying
variable nobody listed costs replays and is named in the report. It cannot cause a wrong one. The processor
count, affinity and resource limits the unit starts with are part of the command too.

**Paths** inside the checkout are stored relative to it, and the unit's temporary directory as a placeholder.
A checkout can be seen at two roots (reify's scripts run at the real path, its cargo children at
`/opt/reify-canon/ws`); the policy names the second, and both map to one relative path. The path a program was
built at is a fact of the build, so a host that builds elsewhere does not match.

### Invariants

- **R1 Fail open, and never pass on a gap.** If the executable is missing, errors, or answers late, everything
  builds and runs. The project's prefix starts `argv` itself when the executable cannot be started; `run` does
  the same on any fault of its own *before* the test starts, and after that only gives up the recording. So no
  test runs twice, and a cache fault is never an exit status. If a verify passes and its session has a class
  `on` but no complete report, or its session is void, that pass is no verdict: the dispatcher runs the whole
  verify once more without the cache. A failure stands. The event always says which of *off*, *reported*,
  *unreported* or *void* a session was, with the reason. Three verifies in a row on one host that could not use
  the cache, a tracer that cannot start included, raise one level-1 escalation.
- **R2 A replay cites** the recording and the event that ran it, for units of programs left out too. The
  dispatcher backs every citation against its registry before the verdict is used, as I9 does today; a recording
  evicted meanwhile backs nothing.
- **R3 What may be recorded.** Only a unit that passed at its first attempt in a verify that is not a retry, ran
  to completion with a final trace that has no line the parser could not read, and was neither live nor writing
  outside its temporary directory. It is stored even when its verify is red, since each unit's pass stands alone.
- **R4 One registry**, the dispatcher's. A runner keeps nothing after its dispatch (I8, A5).
- **R5 Never replayed:** any attempt after the first, any unit of a retry, a pinned unit, a unit in open flake
  debt, and what is drawn for the spot check. If the flake debt cannot be read, nothing replays.
- **R6 A recording expires** 30 days after its run, as a per-test recording does
  (`recording.py::RECORDING_MAX_AGE`). A replay does not renew it. Expired and evicted rows are also deleted;
  nothing deletes registry rows in production today.
- **R7 No tree green rests on these replays.** A verify in which a test unit replayed or a program was left out
  records no tree-tier entry. `recorder.py::_tree_admission` admits one today, because the module leg itself ran.
- **R8 A program is left out of a build only if** its build recording holds under this selection, the launch is
  equal, and every one of its units replays. Binaries that tests start are always built.
- **R9 A verify whose `target/` may become the warm base builds everything**, because every task lane is
  seeded from it: every local verify in the persistent merge lane, and every local drift check.
- **R10 One decision per unit**, before its first attempt starts, unchanged for the rest of the verify.

### Remote verifies

Nothing travels to a runner today but one command line, limited to 131,071 bytes
(`verify_runner.py::_MAX_REMOTE_COMMAND_BYTES`), and the verify's ssh input is its heartbeat. So D2 builds a
second channel: before the verify, the recordings go as one compressed file into the session directory on the
runner, readable by its user only; after it, the report comes back the same way. Both are removed with the
session. A transfer that fails means a verify without the cache, and the event says so. Recordings that would
exceed a stated size are sent newest first, and the report says how many were not (I10). Recordings serve
across hosts (A6): a host whose libraries differ observes different content and misses.

Preparing, sending, parsing and backing all handle tens of thousands of rows, so they run off the event loop,
with one batched read (I7).

## A8.5 Cost

| Item | Basis |
|---|---|
| Tracing a Rust test | 25 to 46 ms of CPU (100 tests of 4 programs, one process each, a shorter syscall list than production uses). About 7% of a full debug run by arithmetic |
| Tracing an infra script | 1.7 to 4.9 times its CPU (5 scripts, no seccomp filter); 3.2 instead of 4.9 with it on the worst one |
| Observations of a Rust test | median 0 repository files, about 126 host files, about 60 absent paths; 5 distinct host sets in 55 tests |
| Starting Python once per test | about 110 ms of CPU with the tracer's module imported, three times the tracing itself |
| The first verify, a new toolchain, or a changed host library | every recording misses: a full traced run |
| Log mode | the tracing cost on every verify, with no saving, until the class turns on |
| The spot check | about 2% of what is saved |
| The later runs | up to ten minutes on a verify that has already failed |

- **Before any verify is traced:** leaf P builds a harness that runs a class traced with production options and
  untraced, compares outcomes, CPU and wall time, and compares program contents between two builds. Reify's
  leaf π runs it on reify's own programs and scripts, off the merge path, because an agent there has them built.
  A test whose outcome changes under tracing is explained, or gets a never-trace row. Some will: a script that
  itself uses `strace` cannot be traced.
- `run` starts no interpreter per unit. One collector per session reads finished traces and deletes them, except
  those a divergence needs.
- **Where recording happens.** In the ordinary run if observing adds at most 15% to the class's wall time. A
  class above that is listed in `units_offline_recording`: in its verifies a unit without a holding recording
  runs unobserved, and an offline-lane command runs the class on the landed head, in a session where holding
  units replay and the others run traced.
- **A class must pay for itself.** Cost is the tracer's own CPU, which `run` reports apart from the test's.
  Saving is the recorded CPU of the units that replayed, or in log mode would have. Over the last seven days,
  leaving out a day on which a toolchain or host change made more than half the class's recordings miss, and with
  at least four days left, cost must be below saving. If not, the class is *inhibited* (A8.6), and one level-1
  escalation proposes `off`. Rust is the main prize; infra may well fail this.

## A8.6 The loop

Each class has a state in the registry: `log` or `on`. Configuration, per class, only allows or forbids:
`verify_cache.units_rust`, `units_infra` and `units_gui`, each `auto` or `off`, `off` by default. The loop moves
the state.

| Divergence | Evidence | Task goes to |
|---|---|---|
| *missed input* | a unit whose recording held was run and failed, and two of the later runs failed too | dark-factory: something was not observed |
| *unstable result* | the same first failure, but two of the later runs passed | the project: its test |
| *unstable observations* | a unit whose recording held was run and passed, but read the content of a file its recording does not name | dark-factory |
| *wrong build* | a build recording held, the program was built anyway, and its content or test list differed | the project: its input list |
| *unclassified* | a unit whose recording held failed, and the later runs did not settle it | dark-factory |

These are working labels, not proofs: a random test can fail three times. A task sent to the wrong side is
refiled by the agent that finds out.

**The later runs** are up to three, and stop when two agree. `close` does them, inside the verify command, so
the checkout, the host and the lease are still the verify's, and a remote verify needs nothing more than a local
one. It starts the project's `--rerun` command with the unit's id, in a session of its own in which every unit
runs observed and nothing is replayed or recorded. A run that could not start the test counts for neither side.
They may take ten minutes per verify, and are not begun when the verify command's own limit is nearer than that,
so no lane budget changes (INV-16). They never change a verdict: the project's own rules, its retries included,
have already decided it.

**On every divergence, with no human involved:**
1. Every recording of the unit is evicted at once, in `log` and in `on`; for a wrong build, every build recording
   of the program. A verify in flight that cites one gets no verdict (R2).
2. The unit is pinned; for a wrong build, the program. What is pinned always builds and runs, and is recorded and
   compared as in log mode, but never replays. A pin stores its task's id and its date, never the task's status.
3. A task is filed for an agent to debug and fix at the root, carrying the kind, the recording's trace and the
   failing run's, or which of them does not exist. One open task per kind and program or script.

A pin lifts when its task is done and the unit's recordings made since then have held for a day without a
divergence. A cancelled task counts as done. If filing fails, the pin stays and filing is tried again with the
next report. `units status` prints each pin's age.

**log to on.** One function decides, after each report, from rows in the registry. All of these must hold:
- in the *clean period*, which is at least 24 hours long, no missed input and no wrong build in the class. A wrong
  build is the missed input of a compile. Either one starts the period again. Nothing else does;
- no *unclassified* divergence of the class is still pinned. It does not restart the period; it holds the switch;
- in the clean period at least ten merge verifies ran, and at least 1,000 held recordings were checked by a real
  run (100 for `infra`; for `gui`, every unit that can be recorded, at least one, ten times);
- in the last 24 hours every host that ran a verify passed the *canary*;
- the class is not inhibited, by A8.5's rule or by a storm (below).

`units status` prints, per class, each condition and whether it is met, and "nothing recorded yet" where no
verify has written.

**The canary** is a small program of dark-factory's own, run by the first `close` of each day on each host, in a
fresh session of its own. It has one input the tracer cannot see and one it can. Two things must happen: after
the hidden input changes, the recording still holds and three runs fail, which must be classified as a missed
input; after the visible input changes, the recording must not hold. The first shows that checking and
classifying work on that host, the second that observing does. It is never pinned, filed or counted, and proves
nothing about the project's tests. A host that fails it on two days in a row raises one level-1 escalation.

This is weaker evidence than it looks. A missed input shows only when a test that would have replayed fails,
and few fail: on verify-trial 16 Rust tests in seven days, all in task verifies. The spot check, which never
ends, is what carries the risk after the switch.

**The spot check.** In every verify, each program is drawn with probability 0.02, independently and before
anything is decided about it; for `infra` and `gui`, each unit. What is drawn is built and all its units run. A
divergence found this way is handled like any other. A drawn program that could not be built or run is counted
as *unavailable*, never as passed.

**on to log.** Two missed inputs or wrong builds within seven days, both since the class last turned on, return
it to `log`, and the clean period starts again. So does an inhibition. The third return in 30 days also raises
one level-1 escalation; the class may still turn itself on again.

**Storms.** At most ten tasks a day per class. The rest are listed in one summary task; their pins refer to it
and lift by the same rule. If more than 1% of a class and at least three units are pinned, or the cap is reached
twice in a week, one level-1 escalation is raised and the class is inhibited until fewer are pinned and a week
has passed without the cap.

**Telling Leo.** A change of a class's state files one record at level 2, the only level that reaches Leo, with the
counts it rests on. It asks for nothing and can be closed unread.

**Checks for a waiting task.** `units check` answers for a predicate task with 0 (yes), 75 (not yet) or 1 (it could not
tell), and prints what is missing. `units check live`: every allowed class has, on every host that ran a merge
verify in the last 24 hours, an event with a non-zero count of units that replayed or would have. `units check on
<class>`: the class is on and an event since then shows replayed units; for `rust`, also a program left out.

**After a restart** nothing here is lost: the period's start, the counts, the canary's results, pins, the filing
cap and the streaks are registry rows, written in the same step as the event. Later runs cut off by a restart
leave their divergence unclassified (INV-15).

## A8.7 Resolved design decisions

1. A recording is checked by asking its observations again, not by a key over a declared input list.
2. The unit is what has its own process. Its code is compared as the whole program. The recording's code field
   is a list, with one entry today, so that a finer measure can be added without a new format.
3. Skipping happens in the prefix, so nextest and `run_all.sh` still see every unit, and their counts, reports
   and retries work unchanged. Only programs left out of the build are absent, and the report names their tests.
4. Dark-factory owns the decision, the tracer, the records and the loop. The project owns what only it knows:
   its programs, their build inputs, its policy file, and where its test processes start.
5. These units turn on under this amendment's switches, not the plan's `merge_mode`. The guard test
   `test_no_cache_mode_is_on_while_the_audit_entry_is_disabled_or_absent` reads only fields typed `CacheMode`, so
   the units' rule is added to it by name: `auto` is allowed only while the spot check's share is above zero.
6. The step skip-set (`DF_VERIFY_SKIP_STEPS`), its step ids and its inputs table are withdrawn. The attestation
   clause of the same section stays.
7. The later runs and the canary happen inside the verify command. Doing them after the report would need a
   checkout nobody holds any more, and a second remote command.
8. The runner gets all it needs with each dispatch and keeps nothing. A cache there would break I8 to save a few
   megabytes per verify.

## A8.8 Boundary tests (executed by leaf I on a fixture)

Fixture: a small Rust workspace under nextest and three shell scripts, driven through the real verify entry.
"Holds" means an eligible recording. The spot check's seed draws nothing unless a row says so; its share stays
above zero.

| # | Scenario | Expected |
|---|---|---|
| 1 | second verify of one tree, class on | every unit replays; no test program is built |
| 2 | a source file changes the code of one program | the programs that include it are built; that program's units run |
| 3 | a comment changes and the contents come out equal | programs are built; units replay |
| 4 | an embedded (`include_str!`) file from another package changes | the program is rebuilt and its units run |
| 5 | a tracked file read at run time by one unit changes | its program is built; that unit runs; the others replay |
| 6 | a file appears in a directory a unit listed, or at a path it found absent | that unit runs |
| 7 | a host tool a script executes changes; or only the executable bit of a file it tests with `-x`; or the target of a link it follows | that script runs |
| 8 | a unit connects outside its own tree, or writes outside its temporary directory | never recorded; counted by reason |
| 9 | unit A writes a file in `target/` that unit B reads, A before B and B before A | neither is recorded |
| 10 | a unit fails, then passes on retry, by the project's own retry and by a retry verify | not recorded; the project's verdict stands |
| 11 | a holding unit depends on an unobserved input, which changes; it fails and fails again twice | missed input: evicted, pinned, filed; the period restarts |
| 12 | a holding unit fails once and then passes twice | unstable result: evicted, pinned, filed with the project; the period goes on |
| 13 | the executable is missing, crashes, or hangs at `begin`, at `open`, or at `run` before the test starts | everything not yet replayed builds and runs; no test runs twice; the reason is on the event |
| 14 | units replayed, the verify passes, and `close` crashes or its report is lost | no verdict; run once more without the cache |
| 15 | the runner cites a recording evicted meanwhile, by another verify's divergence | no verdict; run once more without the cache |
| 16 | the test filter changes and nothing else does; then the filter changes back after the program changed | programs are built; no test is dropped |
| 17 | a day meets every condition; the same day with the canary failed on one host; the same day with one unclassified pin | the class turns on, one record to Leo; it does not; it does not, and turns on when the pin lifts |
| 18 | two missed inputs in seven days, then a clean period inside those seven days | back to log, then on again and it stays on; two records |
| 19 | a recording made on another host | replays if every observation and the launch match, else runs |
| 20 | a program that would be left out is drawn for the spot check | built, compared, all its units run |
| 21 | a variable the policy fixes has a different value outside; a variable it does not name does | the unit sees the fixed value and may replay; the program is built, the unit runs, the report names the variable |
| 22 | the session says this `target/` may become the warm base | every program is built, whatever holds |
| 23 | a script imports a Python module that is then edited to the same size and time, with bytecode caches present, started plain and with `-I` | the script runs |
| 24 | a unit writes a temporary file, then renames it to a path in the checkout | never recorded |
| 25 | a holding unit fails and its later runs are cut off, by the time limit and by a restart | unclassified: evicted, pinned, filed; the period does not restart, and the class does not turn on |
| 26 | a source begins to include a file; that file alone changes in the next verify | the program is built |
| 27 | a second candidate for a module appears beside the first | the program is built, and the compile error is the verify's failure |
| 28 | a unit with an `--output` replays | the output file has the recorded content |
| 29 | a class recorded offline: a verify, the offline command on the landed head, a second verify | nothing traced in the verify; units would replay in the second |
| 30 | a verify with replays passes | no tree-tier entry is recorded |

## A8.9 Seams

| Other plan | Direction | Seam | Owner |
|---|---|---|---|
| reify `docs/prds/v0_6/skip-unchanged-tests.md` | consumed by | the session, the four calls, the documents, the policy file's format, the re-run command | this amendment owns the contract; reify its callers and its policy rows |
| `plans/verify-result-cache-prd-a7-per-test.md`, task 13342 | parallel | one registry file, separate tables; the shared tracer and `df_access_classes.py` | A7 keeps pytest; leaf A owns the schema change. The format A7's readers check (`df_observation_file.FORMAT`) is not touched |
| the plan, § Reify seam contract | replaces | — | leaf J edits the plan |

## A8.10 Decomposition (dark-factory)

Signals are shown on the fixture project of leaf C2, so no leaf here waits for reify. Reify's leaves θ and after
switch the feature on for real verifies and carry the production signals. New code goes in
`orchestrator/src/orchestrator/verify_cache/units/`; `verify.py`, `verify_runner.py`, `config.py` and `cli.py`
get only the calls into it. Files are the main ones.

| # | Task | Files | Signal | After |
|---|---|---|---|---|
| A | Registry tables: unit and build recordings with CPU and wall time, observation sets by content, pins, class state, the loop's counters; expiry, eviction, and the caller that deletes old rows. The typed documents of A8.4: session, programs, build answer, policy, report | `verify_cache/units/store.py`, `units/documents.py`, `verify_cache/registry.py`, `verify_cache/status.py`, `cli.py` | unlocks B; `orchestrator verify-cache units status` prints class states and counts, with `--json` too, and says "nothing recorded yet" for an empty store | — |
| B | `run`: observed execution of one process tree outside pytest; writes; the observation table and its change-time rule; policy; outputs; the per-session collector; the `session` call on a private store | `df_verify_units.py`, `df_child_trace.py`, `df_child_trace_writes.py`, `units/observations.py`, `units/collector.py`, `df_verify_units_run.c` or `.sh` (A8.12) | unlocks P, C2; a script run through it by hand prints its observations and its writes, and the reason it was not recorded | A |
| P | The harness of A8.5: one class traced and untraced, and two builds compared by content identity | `scripts/verify_units_trace_cost.py`, `units/content_identity.py` | leaf: run on a small cargo workspace, it prints outcomes, CPU and wall time both ways, and the programs whose contents differ. Reify's π runs it on reify | B |
| C2 | `open`, `run`'s decision, `close` and the session report; build recordings made after a build; the fixture project with its side of the calls | `units/decide.py`, `units/session.py`, `df_verify_units.py`, `orchestrator/tests/_verify_units_fixture/` | unlocks C1; a second run of the fixture reports the units that would replay | P |
| C1 | `begin`: holding build recordings, launch, selections, programs that could be left out, R9 and the retry rule | `units/begin.py`, `df_verify_units.py` | unlocks D1; on an unchanged fixture it names no program to build, after an edit the ones it reaches | C2 |
| D1 | Local dispatch: the session directory and variables, admission of recordings, backing citations, the second run of R1, R7, the flake ledger's names matched to units, unit and program counts on `merge_verify` and `workflow_verify` | `units/dispatch.py`, `verify.py`, `verify_evidence.py`, `verify_cache/recorder.py` | unlocks D2, E1; a local verify event with a non-zero count of units that would have replayed, and the reason for each that would not | C1 |
| D2 | Remote dispatch: the file channel both ways, the runner's own path of the executable, building client and shim at `ensure_gate` | `units/remote_channel.py`, `verify_runner.py`, `verify_spec_shared.py` | unlocks I; the same event from a remote runner, and nothing of the session left on it | D1 |
| E1 | Classifying divergences, the later runs in `close`, eviction, pins and their lifting | `units/divergence.py`, `units/later_runs.py`, `units/pins.py` | unlocks E2; a seeded missed input in a dispatched verify evicts and pins its unit, and `units status` shows it | D1 |
| E2 | Filing: the two stores, one task per site, the storm cap and summary, retry of a failed filing, reading a task's status for a pin | `units/filing.py`, `verify_cache/defect_filing.py` | unlocks E3; a seeded missed input files one task, and eleven sites in a day file ten and a summary | E1 |
| E3 | The one state function, the canary, the per-class switches, inhibitions, the record to Leo, R1's streak, and `units check` for predicates (exit 0, 75, 1) | `units/state.py`, `units/canary.py`, `config.py`, `escalation/src/escalation/categories.py`, `cli.py` | unlocks G, H1; a day that meets every condition turns the class on and files one record | E2 |
| G | Acting on `begin` in `on`: programs left out, the absences asked again at `open`; the wrong-build check | `units/leave_out.py`, `units/begin.py`, `units/decide.py` | unlocks F; an event names the programs left out and how many contents were checked | E3 |
| F | The spot check; the guard test's new rule | `units/spot_check.py`, `units/begin.py`, `config.py`, `orchestrator/tests/test_verify_cache_audit_run.py` | unlocks I; with the class on, an event lists what was drawn beside what replayed | G |
| H1 | The pays-for-itself rule | `units/economics.py`, `verify_cache/status.py` | unlocks H2; `units status` prints each class's cost and saving over the last seven days, and a class that does not pay is inhibited | E3 |
| H2 | Recording outside the verify: `units_offline_recording` and the offline-lane command | `units/offline_record.py`, `config.py`, `cli.py` | unlocks I; after the command ran on the fixture's head, its units would replay at the next verify | H1 |
| I | Integration gate: the 30 rows, local and remote | `orchestrator/tests/test_verify_units_gate.py` | leaf: all rows pass on main, in the merge gate or, for those that need a toolchain, the offline lane's off-gate entry | D2, F, H2 |
| J | The plan's § Reify seam contract points here; OPERATIONS.md: switches, states, conditions, pins, reading a divergence, the two off switches | `plans/verify-result-cache-prd.md`, `OPERATIONS.md` | leaf: an operator finds in OPERATIONS.md what each line of `units status` means | F, H2 |
| K | Close: status header of this file and of its manifest. Does not wait for a class to be on | this file | leaf: the header | I, J |

## A8.11 Out of scope

Clippy and typecheck steps. Tests that share a process. Skipping the compile of a program some of whose units
must run. Leaving out binaries that tests start. Dark-factory's own suite.

## A8.12 Open questions (tactical)

1. Whether `run` is a compiled client or a shell script around `strace`. Decide in B: no interpreter per unit, and
   the test's CPU and the tracer's reported apart.
2. How many recordings per unit to keep. Suggested: the four most recent. Decide in C2.
3. Whether git commands that only read the index can be stored as the tracked file list instead of being
   live. Decide from the counts of the first log-mode week.
4. The time limit after which a call counts as late (R1). Suggested: 120 s for `begin` and `open`, measured
   on a loaded host. Decide in C2.
5. Function-level records. Not built. Look again if, once Rust has been on for a month, more than half of the
   Rust test time still run belongs to programs whose content changed; measure then on consecutive merges.
   `entered_functions.c` in the evidence folder is a working recorder.
6. Whether the canary should run oftener than once a day per host. Decide from its cost in E3.

## A8.13 What the decompose review changed (2026-12-25)

Four reviewers read the pair before any task was filed: two critics (Fable 5.2, GPT-6.3 Astra), who did not see
each other's reports, and two fact-checkers against the code of both projects. None found a ruling that cannot
stand. The changes:

- the session directory and its descriptor, typed documents, unit names and `--attempt`: the calls had no way to
  know the role, a retry, or where the report goes;
- build inputs are read after the build and include directory listings; the launch is compared before a program
  is left out;
- observations carry modes, link targets and errors, and count only if unchanged since the unit started;
- a pass without a complete report is no verdict;
- the later runs and the canary moved into `close`, and the canary got its second half;
- a divergence evicts at once, in both states; a wrong build has its own subject, the program;
- the period restarts only for a missed input, of a test or of a compile. The earlier text also restarted it for an
  unclassified failure, against ruling 4;
- one function for the switch, with inhibitions that end; a spot check drawn per program, so that a small class
  is checked too;
- outputs, so that a GUI run whose test counts are attested can replay;
- the runner keeps nothing, so I8 and A5 stand;
- the order of the leaves, with H split in two and the measurement on real programs moved to reify.

**Gates, as walked at decompose.** G1: every mechanism's consumer is a later leaf here or a named reify leaf. G2:
the table above. G3: the capability manifest. G4: A8.9. G5: contract and boundary rows above; I is the integration
gate. G6: no signal asserts a number that was not measured; the thresholds of A8.6 are settings, not claims. G7:
walked for every leaf against `docs/legibility/design-invariants.md`; the hits (INV-1, 2, 4, 5, 7, 8, 11, 12, 13,
15, 16) were settled by the text above, with no waiver.
