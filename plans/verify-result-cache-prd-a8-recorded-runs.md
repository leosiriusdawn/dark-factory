# Verify-result cache, amendment A8: recorded runs, for tests that each run in a process of their own

**Status:** author-complete, 2026-12-25 (Leo and claude-interactive); not decomposed. Amendment to `plans/verify-result-cache-prd.md` ("the plan"). Replaces its
§ "Reify seam contract" (the step skip-set, never built). First user: reify, whose side is reify
`docs/prds/v0_6/skip-unchanged-tests.md`. **Approach:** B+H.
**Code anchors** are by symbol, read at dark-factory main `2d1c091103` and reify main `e347203c122`
(2026-12-25). Re-locate them when implementing.
**Evidence:** `plans/verify-result-cache-prd.evidence/recorded-runs/REPORT.md` and the reports beside it.

## A8.0 Terms

- A *unit* is one test that runs in a process of its own: one Rust test under nextest, one reify infra
  script, one GUI test command. A *class* is a family of units: `rust`, `infra`, `gui`.
- A *program* is a compiled test program. One program holds many Rust units.
- A *recording* says that a unit passed, which program and command it ran, and everything it observed.
- A recording *holds* on a tree when its command is the same and every observation, asked again, gives the
  same answer. A unit *replays* when a recording holds: it does not run, and its earlier pass stands.
- An *observation* is one thing a run asked the system and the answer it got.
- A *divergence* is evidence that a recording was not the whole truth (A8.6).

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

He also asked whether coverage or another measure could cache at a finer grain than a whole program. Measured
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
prevents and only the loop or the spot check can find: time and date, randomness, scheduling, and the
modification times and sizes a `stat` returns. A8.4 closes the others that were found in review.

**Why this is not stage 2's design.** A pytest test shares a process with others, so its inputs must be
inferred from the functions it executed. These units do not. Stage 2 (task 13342) stays as it is.

**Builds.** A compile is also a run with inputs. A *build recording* says which program content, holding which
tests, came out of which inputs. When the inputs are unchanged, the content and the test list are known
without building, the units can be decided, and a program all of whose units replay is left out. When the
inputs changed, the program is built; if its content comes out the same, its units may still replay.

## A8.4 Contract

### The seam

Dark-factory hands the verify command one variable, `DF_VERIFY_UNITS`: the absolute path of an executable in
the dispatcher's deployed code (on a runner, the gate checkout). Unset means no cache: the project behaves as
it does today. A second variable, `DF_VERIFY_UNITS_ON`, lists the classes whose state is `on`, for a project that must
stand another mechanism down. The project calls the executable at four points.

| Call | When | Meaning |
|---|---|---|
| `begin --programs <file> --policy <file>` | before any test program is built | the programs this verify would build. Answers the names to build |
| `open --programs <file>` | after a build and a listing, before any test runs | the built programs, their paths and tests. Decides every unit |
| `run --class <c> --unit <id> -- <argv>` | as the prefix of every test process | replays, or runs `argv` observed. Its exit status is the test's |
| `close` | at the end, on every exit path | writes the session report |

```
# begin and open: one JSON document, schema df.verify-programs/1
{ "class": "rust", "programs": [
    { "program": "reify-eval::harness_modal@debug",   # stable across trees; names the pass that builds it
      "selection": "<hash of the filter and the ignored-test choice>",
      "inputs":  ["crates/reify-eval/src/lib.rs", "Cargo.lock", ...],      # begin: repository files
      "facts":   {"rustc": "...", "features": "...", "rustflags": "...", "native": "..."},
      "path":    "target/debug/deps/harness_modal-...",                    # open only
      "tests":   ["free_vibration::...", ...] } ] }                        # open only
# answer of begin: df.verify-build/1
{ "build": ["reify-eval::harness_modal@debug", ...], "left_out": [{"program": "...", "tests": 243}] }
```

The part after `@` names the pass: `debug`, `release`, or `debug+gui` for the pass that turns on a package's
`gui` feature, so one test built two ways is two units. A Rust unit's id is its program and test name. A call
that only lists tests passes straight through. `run` removes `DF_VERIFY_UNITS` from what it starts, so a test
that itself runs tests is observed once, from outside.

**Selection.** A build recording keeps the program's tests per selection. `begin` leaves a program out only
under a selection it has recorded. A changed filter therefore builds; it can never silently drop a test. The
packages a verify covers decide which programs are in the document, and are not part of a selection.

**Re-running one unit.** The project gives one command, `rerun_unit_command`, that runs a named unit in the
checkout it is called in, as the verify ran it. The loop uses it (A8.6).

**Policy.** The project's `--policy` file, tracked in its repository, names the environment variables to fix
and the paths to ignore (below). Each row carries a reason and is reviewed like code. Only an ignored path can
cause a wrong replay, so the list starts with the three kinds in the table and nothing else.

### Observations

`run` gives the unit a temporary directory of its own, points `TMPDIR` and `PYTHONPYCACHEPREFIX` at it, and
traces the unit and its descendants. The tracer is `df_child_trace.py` and its shim, in production for the
observed pass. It records reads only today (`_read_open` drops every writing open), so leaf B adds writes,
renames, removals and new directories. `run` stores, per path, one observation:

| Observed | Stored as |
|---|---|
| a tracked file read | its git object id |
| any other file read, executed or mapped (host libraries, tools) | its content hash, cached by device, inode, size and mtime |
| a test program | its *content identity* (below) |
| any other file a verify can write (`target/`, `gui/dist`, `node_modules`) | its content hash, asked only at `run`. Such a unit cannot be decided at `begin`, so its program is always built |
| a path probed and absent | absence |
| a directory opened | the names and types of its entries |
| existence or type asked, content never read | existence and type |
| a file the unit's own process tree created inside its temporary directory | nothing |
| a file it wrote anywhere else | the unit is not recorded: another unit may depend on the write |
| a path on the ignore list (`/proc/self`, cgroup files, `/dev/null`) | nothing |
| a Python bytecode file outside its temporary directory | the unit is not recorded. Python reads it in place of the source and only asks the source's time and size, so an edit would be missed |
| a connection outside its own process tree, another process's `/proc`, git's refs or object store | *live*: the unit is not recorded |

Units not recorded are counted by reason in the report. No task is filed for them in this version: by text
search 72 of 315 reify infra scripts touch git's store and 74 of 439 files of infra tests name a fixed `/tmp`
path, and that work must be priced before it is asked of anyone.

**Content identity** is the hash of a program's loaded sections without the build id. Debug sections are left
out because rustc writes a per-session suffix into them. Leaf C2 checks it on every program of two builds of
one tree before anything rests on it: 3 of 8 programs in an earlier sample differed for reasons nobody found.
If it proves unstable, no build recording is made, and the units of a rebuilt program run.

**Environment.** `run` starts the unit with every variable the policy names set to a fixed value or removed;
all others are part of the command. So the unit cannot see a variable that the record does not. Run ids and
`DF_VERIFY_ROLE` are fixed this way; `run_all.sh` already fixes the role. A varying variable nobody listed
costs replays and shows in the report. It cannot cause a wrong one. The processor count and the affinity the
unit starts with are part of the command too.

**Paths** inside the checkout are stored relative to it, and the unit's temporary directory as a placeholder.
A checkout can be seen at two roots (reify's scripts run at the real path, its cargo children at
`/opt/reify-canon/ws`); the policy names the second, and both map to one relative path. The path a program was
built at is a fact of the build, so a host that builds elsewhere does not match.

### Invariants

- **R1 Fail open.** If the executable is missing, errors, or answers late, everything builds and runs, and
  the report says why. It never turns a verdict red and never skips on a fault. Three verifies in a row that
  fail open on one host raise one level-1 escalation.
- **R2 A replay cites** the recording and the event that ran it. The dispatcher backs every citation against
  its registry before the verdict is used, as I9 does today.
- **R3 What may be recorded.** Only a unit that passed at its first attempt, ran to completion with a final
  trace, and was neither live nor writing outside its temporary directory. It is stored even when its verify
  is red, since each unit's pass stands alone.
- **R4 One registry**, the dispatcher's. A runner keeps only a cache of shipped read sets, named by content.
- **R5 Never replayed:** a retry's units, a pinned unit, a unit in open flake debt, and the units of a program
  drawn for the spot check.
- **R6 A recording expires** after 30 days, as the plan's do. A replay does not renew it.
- **R7 No tree green rests on replays.** A verify with any replay records no tree-tier entry.
- **R8 A program is left out of a build only if** its build recording holds under this selection, every one of
  its units replays, and it was not drawn for the spot check. Binaries that tests start are always built.
- **R9 A verify whose `target/` may become the warm base builds everything**, because every task lane is
  seeded from it. The dispatcher knows which these are (the persistent merge lane, and drift checks, which
  promote too) and says so in the session it hands over; the project needs no rule of its own.
- **R10 One decision per unit**, before it starts, unchanged for the rest of the verify.

### Remote verifies

The recordings a verify may use travel as a file beside the dispatch, not in its command line, which is
limited to 131,071 bytes (`verify_runner.py::_MAX_REMOTE_COMMAND_BYTES`). Read sets are named by content and
kept on the runner, so a dispatch carries only those the runner lacks. The report returns with the result.
Recordings serve across hosts (A6): a host whose libraries differ observes different content and misses.

## A8.5 Cost

| Item | Basis |
|---|---|
| Tracing a Rust test | 25 to 46 ms of CPU (100 tests of 4 programs, one process each, a shorter syscall list than production uses). About 7% of a full debug run by arithmetic |
| Tracing an infra script | 1.7 to 4.9 times its CPU (5 scripts, no seccomp filter); 3.2 instead of 4.9 with it on the worst one |
| Observations of a Rust test | median 0 repository files, about 126 host files, about 60 absent paths; 5 distinct host sets in 55 tests |
| The first verify, a new toolchain, or a changed host library | every recording misses: a full traced run |
| Log mode | the tracing cost on every verify, with no saving, until the class turns on |
| The spot check | about 2% of what is saved |

- **Before any verify is traced** (leaf P): one full Rust run and one full infra pool, traced with production
  options against untraced, off the merge path. It compares outcomes and wall time. Any test whose outcome
  changes under tracing is explained or put on a never-traced list first.
- `run` starts no interpreter per unit. One collector per session reads finished traces and deletes them.
- **Where recording happens.** In the ordinary run if observing adds at most 15% to the step's wall time.
  Otherwise misses run unobserved, and an offline-lane command records them on the landed head.
- **A class must pay for itself.** Over any seven days without a toolchain or host-library change, recording
  must cost less CPU than its replays save (in log mode, would save). If not, the class goes to, or stays in,
  `log`, and one level-1 escalation proposes `off` for it. Rust is the main prize; infra may well fail this.

## A8.6 The loop

Each class has a state in the registry: `log` or `on`. Configuration, per class, only allows
(`verify_cache.units.rust: auto`) or forbids (`off`, the default); the loop moves the state.

| Divergence | Evidence |
|---|---|
| *missed input* | a unit whose recording held was run and failed, and failed again in at least two of three later runs |
| *unstable result* | the same first failure, but fewer than two of the three later runs failed |
| *unstable observations* | a unit whose recording held was run and passed, but read the content of a file its recording does not name |
| *wrong build* | a build recording held, the program was built anyway, and its content or test list differed |
| *unclassified* | a unit whose recording held failed, and the later runs could not be completed |

The three later runs happen on the same host, in the verify's own checkout, straight after the verify has
reported, at the verify's priority, for at most ten minutes. They never change a verdict: a unit that failed in
a verify is a failure of that verify.

**On every divergence, with no human involved:** the unit is pinned (it always runs), and a task is filed for
an agent to debug and fix at the root, carrying both traces compared. A test's defect goes to the project's
store; a gap in the tracer or the policy goes to dark-factory's. One open task per program or script and access.
A pin lifts when its task is done and the unit has gone a day without a new divergence.

**log to on.** All of these, over the same 24 hours or more:
- no *missed input*, *wrong build* or *unclassified* divergence in the class. Any of them starts the period again;
- at least ten merge verifies ran, and at least 1,000 held recordings were checked by a real run (100 for
  `infra`; for `gui`, every unit ten times);
- the *canary* passed that day on every host that ran a verify. The canary is a small program of
  dark-factory's own with an input the tracer cannot see. The loop records it, changes the input, runs it, and
  must see a missed input. It runs outside any verify and is never pinned, filed or counted. It proves that the
  recording, checking and classifying work on that host, and nothing about the project's tests.

This is weaker evidence than it looks. A missed input shows only when a test that would have replayed fails,
and few fail: on verify-trial 16 Rust tests in seven days, all in task verifies. The spot check, which never
ends, is what carries the risk after the switch.

**While on.** Each verify draws 2% of the programs that have replaying units (for `infra` and `gui`, 2% of the
units), builds them if they were left out, compares their content, and runs all their units. A missed input
found this way evicts every recording of that unit. Two missed inputs in seven days return the class to `log`,
and the clean period starts again.

**Storms.** At most ten tasks a day per class; the rest are listed in one summary task, whose completion lifts
their pins. If more than 1% of a class is pinned, or the cap is reached twice in a week, one level-1 escalation
is raised and the class stays in, or returns to, `log`. Leo gets one note when a class changes state.

## A8.7 Resolved design decisions

1. A recording is checked by asking its observations again, not by a key over a declared input list.
2. The unit is what has its own process. Its code is compared as the whole program. The recording's code field
   is a list, with one entry today, so that a finer measure can be added without a new format.
3. Skipping happens in the prefix, so nextest and `run_all.sh` still see every unit, and their counts, reports
   and retries work unchanged. Only programs left out of the build are absent, and the report counts them.
4. Dark-factory owns the decision, the tracer, the records and the loop. The project owns what only it knows:
   its programs, their build inputs, its policy file, and where its test processes start.
5. These units turn on under this amendment's switch, not the plan's `merge_mode`. The guard test
   `test_no_cache_mode_is_on_while_the_audit_entry_is_disabled_or_absent` gains the units' rule: `auto` is
   allowed only while the spot check's share is above zero.
6. The step skip-set (`DF_VERIFY_SKIP_STEPS`), its step ids and its inputs table are withdrawn.

## A8.8 Boundary tests (executed by leaf I on a fixture)

Fixture: a small Rust workspace under nextest and three shell scripts, driven through the real verify entry.

| # | Scenario | Expected |
|---|---|---|
| 1 | second verify of one tree, class on, spot check off | every unit replays; no program is built |
| 2 | a source file of one program changes | only programs that include it are built; only their units run |
| 3 | a comment changes | programs are built; content is unchanged; units replay |
| 4 | an embedded (`include_str!`) file from another package changes | the program is rebuilt and its units run |
| 5 | a file read at run time by one unit changes | its program is built; that unit runs; the others replay |
| 6 | a file appears in a directory a unit listed, or at a path it found absent | that unit runs |
| 7 | a host tool a script executes changes | that script runs |
| 8 | a unit connects outside its own tree, or writes outside its temporary directory | never recorded; counted by reason |
| 9 | unit A writes a file in `target/` that unit B reads | A is never recorded |
| 10 | a unit fails, then passes on retry | not recorded |
| 11 | a unit depends on an unobserved input, which changes | missed input: pinned, filed, evicted; the period restarts |
| 12 | a unit's result is random | unstable result: pinned and filed; the period goes on |
| 13 | the executable is missing, crashes, or hangs at each of the four calls | everything runs; the verdict is the tests'; the reason is reported |
| 14 | the runner cites a recording evicted meanwhile | no verdict; re-dispatched |
| 15 | the test filter changes and nothing else does | programs are built; no test is dropped |
| 16 | a day meets every condition; the same day with the canary missed on one host | the class turns on, one note; it does not |
| 17 | two missed inputs in seven days, then a clean period | back to log, then on again; two notes |
| 18 | a recording made on another host | replays if every observation matches, else runs |
| 19 | a program left out is drawn for the spot check | built, compared, all its units run |
| 20 | a variable the policy fixes has a different value outside | the unit sees the fixed value |
| 21 | the session says this `target/` may become the warm base | every program is built, whatever holds |
| 22 | a script imports a Python module that is then edited, with bytecode caches present | the script runs |
| 23 | a unit writes a temporary file, then renames it to a path in the checkout | never recorded |
| 24 | a failing unit's later runs are cut off | unclassified; the period restarts |

## A8.9 Seams

| Other plan | Direction | Seam | Owner |
|---|---|---|---|
| reify `docs/prds/v0_6/skip-unchanged-tests.md` | consumed by | the four calls, `df.verify-programs/1`, the policy file's format, `rerun_unit_command` | this amendment owns the contract; reify its callers and its policy rows |
| `plans/verify-result-cache-prd-a7-per-test.md`, task 13342 | parallel | one registry file, separate tables; the shared tracer | A7 keeps pytest; leaf A owns the schema change |
| the plan, § Reify seam contract | replaces | — | leaf J edits the plan |

## A8.10 Decomposition (dark-factory)

Every signal below is shown on the fixture project, so no leaf here waits for reify. Reify's leaf θ switches the
feature on for real verifies and carries the production signal.

| # | Task | Signal | After |
|---|---|---|---|
| A | Registry tables: unit and build recordings, read sets by content, pins, class state; expiry and eviction | unlocks C1, C2; `orchestrator verify-cache units status` prints class states and counts, and says "nothing recorded yet" for an empty store | — |
| B | `run`: observed execution of one process tree outside pytest; write detection; the observation table; the policy file; the collector | unlocks P, C2; a script run through it prints its observations and its writes | — |
| P | Traced against untraced, on reify's built test programs and infra scripts, by a harness of its own off the merge path | leaf: a committed report with outcomes and wall time per class, the 15% rule applied, and a never-traced list if one is needed | B |
| C1 | `begin`: build recordings, selections, programs left out, R9 | unlocks G; names the programs to build | A |
| C2 | `open`, unit decisions, `close` and the session report; content identity checked on two builds of one tree | unlocks D1; a second run reports units that would replay | A, B |
| D1 | Local dispatch: hand over the variable, admit recordings, back citations, unit and program counts on `merge_verify` and `workflow_verify` | unlocks D2, E1; a local verify event with a non-zero count of units that would have replayed | C2 |
| D2 | Remote dispatch: recordings as a file, the read-set cache, building the client and shim on the runner | leaf: the same event from a remote runner | D1 |
| E1 | Classifying divergences, the three later runs, pins | unlocks E2, E3, F, G; a seeded missed input pins its unit | D1 |
| E2 | Filing, one task per site, the storm cap, routing between the two stores | leaf: a seeded missed input files one task, and eleven sites in a day file ten and a summary | E1 |
| E3 | The canary, the state changes, the note, the per-class switch | leaf: a day that meets every condition turns the class on and sends one note | E1 |
| F | The spot check; the guard test's new rule | leaf: with the class on, an event lists drawn programs beside replayed units | C1, E3 |
| G | Programs left out in `on`; the wrong-build check in `log` and in the spot check | leaf: an event names the programs left out and how many contents were checked | C1, E3 |
| H | The pays-for-itself rule, and the offline recording command for a class over 15% | leaf: the status command prints each class's weekly cost and saving | E3, P |
| I | Integration gate: the 24 rows | leaf: all rows pass on main | D2, E2, F, G, H |
| J | The plan's § Reify seam contract points here; OPERATIONS.md: switch, states, pins, reading a divergence | leaf: the docs landing | E3 |
| K | Close: status header of this file. Does not wait for a class to be on | leaf: the header | I, J |

## A8.11 Out of scope

Clippy and typecheck steps. Tests that share a process. Skipping the compile of a program some of whose units
must run. Leaving out binaries that tests start. Dark-factory's own suite.

## A8.12 Open questions (tactical)

1. Whether `run` is a compiled client or a shell script around `strace`. Decide in B: no interpreter per unit.
2. How many recordings per unit to keep. Suggested: the four most recent. Decide in C2.
3. Whether git commands that only read the index can be stored as the tracked file list instead of being
   live. Decide from the counts of the first log-mode week.
4. The time limit after which a call counts as late (R1). Suggested: 120 s for `begin` and `open`, measured
   on a loaded host. Decide in C2.
5. Function-level records. Not built. Look again if, once Rust has been on for a month, more than half of the
   Rust test time still run belongs to programs whose content changed; measure then on consecutive merges.
   `entered_functions.c` in the evidence folder is a working recorder.
