# Evidence for amendment A7 of the verify-result cache plan, and for section 14 of the rotating merge-test schedule plan

This folder is the record behind the figures in `plans/verify-result-cache-prd-a7-per-test.md` ("A7") and in section 14 of
`plans/rotating-merge-test-schedule-prd.md` ("section 14"). The amendment cites it as the definition of its key rule
and as the source of every number it puts to the owner. This report ties each figure to the file here, or the document
section, it comes from, and says what the figure counts. Where a source could not be found, it says "source not found"
(section 4); it does not guess.

## 0. Stage-1 index (added 2026-12-08)

The plan was staged on 2026-12-08. `plans/verify-result-cache-prd-a7-per-test.md` is now **stage 1** only, and its
section numbers are new. **Sections 2 to 5 below were written for the fifth full draft, and every "A7.n" in them is that
draft's section number, not stage 1's.** That draft and its successors are in `stage2-drafts/`. This index ties the
figures stage 1 itself states to their source. Three folders were added after sections 1 to 6 were written and are
indexed only here: `observe-at-verify/`, `recursive-closure/`, `fallback-burndown/`.

| Figure in stage 1 | Where it is stated | Source here | What it counts |
|---|---|---|---|
| One module of 385 tests recorded; 5.2% of tests blocked against 87.9% | A7.1 | `observe-at-verify/observe-at-verify-pilot.md`, part 2; section 3 below, "A7.1" | tests of the 2026-12-06 merge verify's junit files outside `fused-memory`, with a refused load-time access in their file's static import closure; per module against per process |
| 1.03, 1.16 and 2.42 times the CPU of an unobserved run | A7.1, A7.2 | `observe-at-verify/observe-at-verify-pilot.md`, part 1 | user plus system CPU summed over 10 rounds of four modules at three workers |
| Child tracing at least 1.26 times | A7.1, A7.2 | `tracing-pilot/`, the result's Q2 | 771 against 614 CPU-seconds on 656 tests; **both arms had the old recorder on**; the tracer's own CPU is not counted |
| Eight tests hang or fail without the shim | A7.2 | `tracing-pilot/noshim8.txt`, the result's Q1 | tests of the 656 that fail under the wrapper with the preload shim switched off |
| 83.4% of keys hold; 0.2 points for side statements of every file; the graph's size and build times | A7.1, A7.5 | `recursive-closure/recursive-closure-pricing.md`, sections 2 and 8 | section 2 below, "sampled" rule: 2,096 tests, 238 merge verifies, pooled by module test count; counts of tests |
| 72.3% on the widest key; 46.8% to 67.6% of keys hold; 15.7% of `fused-memory` stay with ten places fixed | A7.1, A7.8 | `fallback-burndown/fallback-burndown-pricing.md`, section 1 | the same sample; a range is two stand-ins for the files a test's process loads |
| 2,711 tests passed with the working directory moved | A7.7 | `working-directory-pilot/` | `orchestrator` tests that start a subprocess |
| 38% of test time starts children; 2.3 to 3.3 CPU-hours of test legs | A7.2 | section 2 below | 63% to 88% of 3.70 CPU-hours per full merge verify |
| 0.6 to about 1.3 CPU-hours a day for an observed pass | A7.2, A7.11 | none: the amendment's own arithmetic | (0.16 + 0.26..0.62 x 0.38) x 2.3..3.3 |
| 87 fall-back places added and 18 removed over 377 landings; 2.9 to 4.2 CPU-hours for the strict form | A7.4, A7.11 | `stage2-drafts/drafts6-critic-findings.md` | that reviewer's own counts; not reviewed |
| 29 of 49 audit detects red; a median detect of 106 minutes | A7.11 | the stage-1 review's findings | that reviewer's own count of the lane's run records, 2026-12-01 to 2026-12-08; not reviewed |

The stage-1 amendment's closure rule (its A7.5) is not the measured rule in two respects, which it states; no figure here
prices it in that form.

## 1. How to read this folder

**What the scripts are.** The scripts are a record of what was run, not code you can run from here. Two things stop
them. Their path lines were changed for the commit (see "Replacements" below). And they read the investigation's
scratch data, which is not committed: a clone of the repository at the recording commit, about 180 MB of scratch data
(a 144 MB copy of the repository's Python sources, the coverage shards, the per-test matrices), and the pilot's trace
files (about 1.6 GB). The result files next to each script are what that script wrote, so a figure can be checked
against them. Re-running a script needs the scratch data to be rebuilt first.

**Replacements made in every copied file** (the owner's rule: no home paths or host names in tracked files), applied in
this order:

| Text | Replaced by | Meaning |
|---|---|---|
| the investigation's scratch root | `<scratch>` | where the investigation kept its scratch copies and outputs |
| the temporary scratch folder | `<tmp-scratch>` | a second scratch folder holding the test lists and digests of the first pilots |
| the session folder | `<session>` | the working folder of the drafting session |
| the main checkout | `<main-checkout>` | the production checkout of the repository |
| any other home path | `~` | for example `~/.gitconfig`, `~/.local/bin/uv` |
| a lint-suppression comment on a line of a script (the `noqa` kind) | removed, keeping any note that followed it | the repository's suppression ratchet counts every such comment in a tracked file; these scripts are a record and are not linted |
| the file name `check.out` in `recursive-closure/` | `check.out.txt` | the repository's list of file extensions does not know `.out`; the content is unchanged |

One consequence to know: after the replacement, `tracing-pilot/digest.py` holds `CHECKOUT_ANCESTORS = {'/', '/home', '~', '~/.cache', '<scratch>'}`,
which is no longer the set of folders the script compared against. The search for what remains is in section 6.

**Names of the folders.** The scratch folders were named differently from the folders here:

| Here | In the scratch root |
|---|---|
| `key-rule/` | `fn/` |
| `fallbacks/` | `fallback/` |
| `strict-rule/` | `strict/` |
| `tracing-pilot/` | `tracing2/` |

Scripts that name a sibling folder (for example `fn/results.json` in a docstring) use the scratch names.

**What is in the folder.**

| Path | What it holds |
|---|---|
| `REPORT.md` | this report |
| `investigation/redesign-brief.md` | the investigation report of 2026-12-06, with its addendum of 2026-12-07 (sections 2 to 4, 6, 10 and 11 carry the measurements and their rules) |
| `key-rule/` | the key-width simulation: `fn.py` (the keys, named `F0`, `F1`, `F2`, `F2c` and others below), `srcmodel.py` (what one source file exposes), `closure.py` (decides which file an import names), `simulate.py` and `simulate2.py` (the replay simulator, adapted), `dsim.py` (the whole-file designs `D2n`, `D3n`, `D4n`), `soundness.py` and `soundness2.py` (counts of patterns under which a key under-keys), `decompose.py` (where invalidations come from), `tables.py` (pooling); and the results they wrote: `results.json`, `results_imptime.json`, `soundness.json`, `soundness2.json`, `decompose.json`, `dsim_check.json` |
| `fallbacks/` | pricing of the three process-wide fall-backs: `fb.py`, `fb2.py`, `results.json`, `results2.json`, `sites.json` |
| `strict-rule/` | pricing of the rule "a recording keys a test only while every input it lists still has the value it had": `strict_recording_price.py` and its `.json` |
| `replay-simulation/` | the investigation's replay simulation (the 15%, 19% and 50% of A7.1): its scripts and the tables they printed (`tables2.txt`). Its input data is not here |
| `leak-measurement/` | the 217 judged failures of A7.3: the scripts and the hand adjudication (`adjudication.json`). Its input data is not here |
| `kernel-comparison/` | the script that compared the recorder with a kernel trace (A7.1's 3,827 tests). The traces are not here |
| `per-file-pilot/` | the 24-file pilot of A7.4: three scripts and the three tables they wrote |
| `working-directory-pilot/` | the script and plugin of the 2,711-test working-directory pilot (A7.4). Its output is not here |
| `tracing-pilot/` | the pilot that traced every child a test starts: `tracing-pilot-result.md` (the result, with the section "The wrapper as measured"); the wrapper and shims (`plug/tracewrap.py`, `stracefork/*.c`, `interpose/*.c`, `run_arm.sh`); the digesting scripts (`digest.py`, `analyze.py`, `q3extra.py`, `compare.py`); the sample (`sample-656-tests.txt`); test lists; small outputs under `runs/` and `probes/` |

**Dates and commits.**

- The investigation's production figures come from the background lane's recorder run of 2026-12-06 13:06 UTC at commit
  `77417b`. The replay simulation used the recordings of the run at commit `306f60`, copied out before the run deleted
  them. The per-test samples of `key-rule/` were recorded on a scratch clone at `77417b`
  (`77417b4b7999d87692e235d0af82f8a5fddd2a14`, `key-rule/results.json` `_meta`); `closure.py` resolves imports over the tree
  of `306f607ec7`.
- The tracing pilot ran on 2026-12-07 on the same scratch clone (the plain arm's junit timestamp is 2026-12-07 17:26 UTC).
- The fall-back pricing and the second-step figures were made on 2026-12-07 on the key-width sample.
- The schedule plan's evidence (`plans/rotating-merge-test-schedule-prd.evidence/REPORT.md`) was gathered on 2026-12-01
  against main `7a08281d93`. It is cited, not copied.
- The amendment's code anchors were verified against main `7081ca216a` (2026-12-07).
- The merge-verify counts by host (A7.1) were measured on 2026-12-07 in the orchestrator's event store.

**The three labels in the "Reproducible" column.**

- *reproducible from this folder*: the figure can be read out of a result file here, or recomputed from files here by the
  arithmetic stated, without the scratch data.
- *needs the scratch data*: a script or a result of this folder is behind it, but the figure cannot be rebuilt, or its
  input checked, without data that is not committed.
- *not reproducible*: no script or file is behind it (a one-off count, a dated read of a live store, an estimate), or
  its source is a document outside this folder. The "Source" column says which.

**Not copied.** Everything over 1 MB, and all `.npz`, `.pkl`, `__pycache__` and compiled `.so` files, were left out. So
were the pilots' junit files (they carry the machine's name) and the strace and interposition trace files.

| Left out | Size | What it is |
|---|---|---|
| `fn/py_sources.json` | 143.6 MB | the repository's Python sources at the recording tree, read by `closure.py` and `fb.py` |
| `fn/blob_models.pkl` | 32.5 MB | cached source models |
| `fn/landings_units.json`, `fn/cases.json`, `fn/cases_imptime.json`, `fn/tree_entries.json` | 3.7, 2.7, 2.9, 1.1 MB | the 238 landings with their changed files; per-case detail; the tree's entries |
| `fn/inv.npz`, `fn/inv_imptime.npz`, `fn/dsim.npz`; `fallbacks/flags.npz` | 187, 188, 149, 51 KB | per (test, landing) "key moved" matrices: the input of `strict-rule/` and `fb2.py` |
| `fn/rec/` | 14 MB | the per-module coverage shards the sample was built from |
| `tracing-pilot/runs/s656/strace/digest.json`, `.../s656/interpose/digest.json`, `.../s656v2/interpose/digest.json` | 54, 40, 51 MB | per-test digests of the trace files (the input of `analyze.py` and `q3extra.py`) |
| `tracing-pilot/runs/s656/q4-compare.json` | 3.9 MB | interposition v1 against `strace`, test by test |
| `tracing-pilot/runs/` trace files and junit files | about 1.6 GB in all | strace and interposition output |
| `tracing-pilot/stracefork/*.so`, `interpose/*.so`, `__pycache__/` | 15 to 36 KB each | compiled shims; byte code |

Small scratch files that sit beside the copied ones were not in the list of what to copy and are not here: logs
(`fn/fn.log`, `fn_imptime.log`, `dsim.log`; `fallbacks/run.log`, `run2.log`, `run.out`, `run2.out`),
`fn/junit_pins.json`, `fn/plugin_bound.json`, and the pilots' probes and outputs other than those named above.

## 2. Populations and counting rules used by many figures

**S-KEY, the key-width sample.** 2,096 passed, recordable tests of nine modules, with per-test line coverage recorded at
`77417b`: `orchestrator` 304, `fused-memory` 421, `tests/scripts` 244 (it stands in for `scripts`, whose sample was lost),
`shared` 260, `escalation` 209, `dashboard` 170, `client-feed` 347, `cockpit` 44, `sampler` 97. They are replayed over
the 238 merge verifies of seven days (`dsim.py` asserts 238). The figure is the share of (merge verify, test) pairs
whose key does not move at a merge verify, pooled by each module's real test count (47,444; 42,055; 17,396; 13,248; 5,075;
3,696; 1,737; 542; 385; 131,578 in all; `key-rule/tables.py::WEIGHTS`). It is a count of tests, not of test time (the
sample carries no durations). A pass is assumed to have been stored at the previous merge verify; every refusal and the
schedule are ignored. The pooled values are in `key-rule/results.json`, `summary.pooled_replay`; per-module rows in
`summary.replay`.

**The designs in `key-rule/`.** The codes the result files use, and the rows of A7.5's table they give:

| Code | What the key holds | Pooled | A7.5 row |
|---|---|---|---|
| `D3n` | every module the test's file imports, directly or indirectly (import surface); listings by names | 60.67% | "every module the test's file imports ...": 61% |
| `D4n` | executed files whole, plus modules imported directly by executed code | 74.88% | 75% |
| `D2n` (equal to `F0`) | executed files whole, nothing for what they refer to | 89.13% | 89.1% |
| `F1` | executed functions, plus each file's import surface | 89.84% | not in A7.5 (investigation §11.3: 89.8%) |
| `F2cov` | definitions the executed code refers to, by name, within the executed files | 92.82% | not in A7.5 (92.8%) |
| `F2` | the same, also following names into modules the test never ran a line of | 90.56% | not in A7.5 (90.6%) |
| `F2c` | `F2` with every soundness patch the seat could identify: the rule A7.5 writes as (a) to (d) | 87.86% | "the rule above, without its fall-backs": 87.9% |
| `F2ci` | `F2c` run with `FN_IMPTIME=1`: functions that ran at import time keyed by their source (`results_imptime.json`) | 87.74% | "the same, with functions that ran at import keyed ...": 87.7%; `orchestrator` 78.68% = 78.7% |

A7.5's rule (a) to (d) is a reading of `fn.py::test_inputs`, `::_add_followed`, `::follow` and `::evaluate`, with
`srcmodel.py::classify` (defining statement or side statement), `fn.py::resolve_import` and `closure.py::ImportGraph`
(which file an import names). An import that `closure.py` cannot place is treated as third-party with no reason recorded;
this is what the fall-back `unplaced_import` adds in the amendment.

**S-FALL, the fall-back pricing** (`fallbacks/`). On S-KEY, the share of tests whose key also moves when any first-party
file their process loaded changed. Two grains: (i) by object id; (ii) by import surface (`verify_cache/keys.py::import_print`,
function bodies cut). Two stand-ins for "the files the test's process loaded", neither of them one process per file:
*worker* (every repository module the sample's one shared worker had imported, 2,318 for `orchestrator`; overstates the
set) and *closure* (the static first-party import closure of the test's own files, median 572 for `orchestrator`; not an
upper bound, it misses computed imports and plugins loaded by name). A test is a fall-back test when a function it executed
(in its own coverage context or a visible wider fixture's) holds, outside any nested function, a site of `computed_attribute`,
`dynamic_namespace` or `computed_import` as `fb.py`'s docstring defines them; files at the repository root are left out.
It is a lower bound: it sees only calls by bare name, and no site in a statement the key holds under (b) to (d).

**S-PILOT, the tracing pilot's sample.** The 656 tests of the `scripts` module that start a child process
(`tracing-pilot/sample-656-tests.txt`), run three ways (plain; every child under `strace`; every child under a preloaded
interposition library), recording on, each test's working folder moved, at most four pytest processes, on a host at load
170 to 240 on 32 cores. Test time is each test's seconds in the plain arm: 1,642.6 s in all. "Class 2" is the pilot's
name for files of the user or of another checkout (anything under a home directory, another git checkout, or an `/etc`
entry outside the platform list). A test is placed in the first class that disqualifies it, in the order the pilot
states (`tracing-pilot-result.md`, Q3).

**S-SIM, the replay simulation of the investigation** (§4 of `investigation/redesign-brief.md`). 238 landings of the last
seven days, each compared with the tree of the landing before it (about 22 task branches that landed without a merge
commit were folded into the following landing). Production recordings of all ten modules (copied from the run at `306f60`).
Share of test time avoided per merge verify: each test's recorded duration; a pass is always available from the previous
landing; every refusal is ignored; tests that start a child or open a connection count as never replayed; a module-level
hit avoids the whole module. Its scripts are in the scratch root under `sim/` and are not in this folder (see section 4).

**S-SCHED, the schedule plan's evidence** (`plans/rotating-merge-test-schedule-prd.evidence/REPORT.md`, "evidence 4" in the
amendments). Its section 4 gives the share of test-seconds the value rule runs by number of new requests in the tree
(computed, not backtested): files of non-negative value alone 2.5% at 1 request and 23.3% at 8; with one eighth of the rest
added, 14.6% and 32.9%; "recently red, changed and bound-forced files come on top (about 5 points at 1)". The same section
gives 19.1% for the plan's defaults in a backtest. Its section 2 gives 3.70 CPU-hours per full merge verify, a wall split of
87.9% in pytest sessions and at least 63% in test execution, and 6.1% of merge test-seconds as the module level's real
would-replay (213 `merge_verify` events in `log` mode from 2026-11-24).

## 3. The figures, section by section

In every table: *figure* is as the amendment writes it; *counts* gives the population, what was counted, what was excluded,
and whether it is a count of tests or a share of test time.

### A7.1 Why

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 1.1 | 87,310 refusal lines in the lane's run at commit `77417b` | Lines in the production recorder log of the lane's run of 2026-12-06 13:06 UTC, one per refused test per reason. They are about 82,000 distinct tests, because `scripts` also runs the tests of `tests/scripts`. | `investigation/redesign-brief.md` §2 (opening) and §10; the log is in the main checkout's data folder (not committed) | needs the scratch data |
| 1.2 | "About 90 test files" that the classifier refuses at load time | Test files, approximate. The brief gives per-module counts ("about 15" in `orchestrator`, "about 12" in `tests/scripts`, "about 20 in all" in `scripts`, 42 in `fused-memory` plus about ten of the kinds already listed, one each in three more modules). No single count is recorded. | `investigation/redesign-brief.md` §2.1 table | not reproducible (source not found as a count; see section 4) |
| 1.3 | "65% to 100% of a module's sampled tests had no refused access of their own" in "random samples of 28 to 348 tests per module" | Random samples of tests per module on the scratch copy, with a trace of which code makes each blocking access; a count of tests. Rows of the brief: `cockpit` 28 of 28, `client-feed` 342 of 348, `dashboard` 161 of 170, `escalation` 168 of 185, `shared` 193 of 221, `fused-memory` 339 of 421, `orchestrator` 172 of 235, `scripts` 155 of 216, `tests/scripts` 137 of 211 (65%). The sample sizes there run from 28 to 421, not to 348 (section 5). | `investigation/redesign-brief.md` §2.1, last bullet; scratch `trace/` | needs the scratch data |
| 1.4 | "against a kernel trace of 3,827 recordable tests it missed one access to an existing repository path" | A kernel system-call trace of 4,438 tests (all of `sampler` 385, all of `escalation` 3,696, 357 `orchestrator` tests chosen because their files use SQLite, subprocesses, git or memory maps), compared with the recorder test by test. 3,827 of the 4,438 are the tests the recorder would record. Among them the kernel saw one access to an existing repository path the recorder had not keyed (a late import in one `escalation` test); ten probes of paths that do not exist went unrecorded too. | `investigation/redesign-brief.md` §3.3; scratch `k/` | needs the scratch data |
| 1.5 | "Over the 238 merge verifies of seven days" | The population of S-SIM and S-KEY. | brief §4 ("How it counted"); `key-rule/results.json` `_meta.landings` = 238 | reproducible from this folder (the count; the landing data needs the scratch data) |
| 1.6 | "the module level alone avoids 15%, the per-test key as built 19%, a key of each test's own files 50%" | S-SIM, share of test time, column "if a fresh pass is always available" of the brief's table 4.1. Module level alone 15%; key as built 19%; listings by names 24%; import closure 35%; one hop 42%; own files 50%. | `investigation/redesign-brief.md` §4.1; scratch `sim/` (its scripts and tables are not in this folder) | needs the scratch data |
| 1.7 | "The same model reads about two and a half times high for the one figure with a real measurement beside it" | The model's 15% for the module level against the real would-replay of 6.1% of merge test-seconds (S-SCHED, section 2): 15 / 6.1 = 2.5. Part of the gap is that the measured figure also counts a module that is never cached. | `investigation/redesign-brief.md` §4 and §10; the schedule plan's evidence §2 | reproducible from this folder (arithmetic on two cited figures) |
| 1.8 | "In `orchestrator` the key as built replays nothing" | S-SIM: no `orchestrator` test would replay at any merge verify of the week, because one guard lists the module's folder before and after every test and a listing is keyed by everything beneath it. `orchestrator` is 35% of all tests and 44% of test time. | `investigation/redesign-brief.md` §4.1 | needs the scratch data |
| 1.9 | "Tests that start a subprocess or open a connection are 8% of tests and 38% of test time" | Tests whose recorded run started a child or opened a connection. As production runs them they are 8% of tests and 42% of test time; 38% when the tests that two modules both run are counted once (732 test files; the 40 heaviest hold half of it). The amendment gives the 38%. | `investigation/redesign-brief.md` §4.1 and §11.4; scratch `spawntrace/` and the spawn digests of `<tmp-scratch>` | needs the scratch data |
| 1.10 | The schedule alone: "about 19%" of test-seconds at one request; "about 38%" in batches of eight | One new request: files of non-negative value 2.5 points + rotation turns about 12 (14.6 - 2.5 = 12.1) + recently red, changed and bound-forced files about 5 = about 19.5; the plan's backtest of its defaults gives 19.1%. Batches of eight: 23.3 + about 10 (32.9 - 23.3 = 9.6) + about 5 = about 38. Share of test-seconds, not wall time. Batches are not landed and not backtested. | S-SCHED, its §4 | reproducible from this folder (arithmetic on the cited evidence) |
| 1.11 | The safe form: "about 18% (no lower than 16%)" at one request; "about 28% (no lower than 26%)" in batches of eight | Assumes that half of the test-seconds in a file that allows replay can replay (not measured). The safe form acts on seven dispatches in eight (the file really runs on its rotation turn). Saving, one request: 2.5 x 1/2 x 7/8 = 1.09 points on the value files; "no lower than": 7.5 x 1/2 x 7/8 = 3.28 (the value files plus the recently red files of the 5 points that the tree did not change). 19 - 1.1 = 17.9, 19 - 3.3 = 15.7. Batches: 23 x 1/2 x 7/8 = 10.06 and 28 x 1/2 x 7/8 = 12.25; 38 - 10.1 = 27.9, 38 - 12.3 = 25.7. The split of the 5 points the evidence does not give. | the amendment's arithmetic from S-SCHED | reproducible from this folder (arithmetic); the half is an assumption |
| 1.12 | The deep form: "about 12%" and "about 22%" | One request: 19 - (2.5 + 12) / 2 = 11.75. Batches: 38 - (23 + 10) / 2 = 21.5. The deep form also acts on rotation turns. Same assumption of one half. | same | reproducible from this folder (arithmetic) |
| 1.13 | "524 merge verifies ... 192 ran on the dispatcher (37%), 319 on the laptop and 13 on the rented host" (2026-11-23 to 2026-12-07) | Rule, as measured on 2026-12-07 by the drafting lead and copied here from its description (I did not run the query): the `merge_verify` events of the orchestrator's event store (`data/orchestrator/runs.db`, table `events`) from 2026-11-23 to 2026-12-07, 524 events; grouped by the `runner` field of each event's data: `local` (the dispatcher) 192, the laptop 319, the rented host 13. 192 / 524 = 36.6%. Events, not distinct verifies; whether cancelled verifies are included is not stated. | the lead's measurement; no file | not reproducible (needs the live event store) |
| 1.14 | "On 2026-12-07 ... 6 of 29 did (21%)" | The same rule on 2026-12-07 alone: 29 events, 6 `local`, 10 on the laptop, 13 on the rented host. 6 / 29 = 20.7%. | same | not reproducible |
| 1.15 | "one to three points are about 0.4 to 1.2 points of merge test-seconds ... and about 0.2 to 0.7" | The safe form's saving of 1.09 to 3.28 points (row 1.11) times the local share: 0.37 x 1.09 = 0.40 and 0.37 x 3.28 = 1.21; 0.21 x 1.09 = 0.23 and 0.21 x 3.28 = 0.68. | rows 1.11, 1.13, 1.14 | reproducible from this folder (arithmetic) |
| 1.16 | "about 75% to 80% of tests keep their key at a merge verify, and 55% to 65% of `orchestrator`'s" | S-KEY, the last row of A7.5's table (the "figure to plan on"): 74.8% to 80.0% pooled and 55.2% to 65.3% for `orchestrator`. Count of tests; optimistic model. Not reviewed. See row 5.14. | A7.5 row 5.14 | not reproducible (the script that made it was run from standard input and not kept; its rule is in row 5.14) |
| 1.17 | "(35% of tests, 44% of test time)" for `orchestrator` | Its share of all tests and of test time in S-SIM. | `investigation/redesign-brief.md` §4.1 | needs the scratch data |
| 1.18 | "`sampler` (385 tests)" | `sampler`'s real test count (`key-rule/tables.py::WEIGHTS`); the registry also held 385 test entries on 2026-12-07 (row 14.2). | `key-rule/tables.py` | reproducible from this folder |

### A7.2 A refusal is a defect with an owner

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 2.1 | "1.2 GB a run" for the report's one line per refused test | The size of the production recorder's refusal log. The brief states it (§11.5) without a measurement note. | `investigation/redesign-brief.md` §11.5; the log in the main checkout's data folder | not reproducible (the log is not committed; the size is quoted) |

The limits in A7.2 (ten new tasks a run, one filing per defect site) are chosen values, not measurements.

### A7.3 What the recorder keys instead of refusing

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 3.1 | "On 217 judged real failures of ten days, with listings keyed as built, no key had a confirmed miss." | Every failed verify of the last 10 days in the recorded modules: 109 failed verifies with 568 test failures; in 309 the branch had edited the failing test's own file; of the rest, 217 could be judged. The key as built moved in all 217. The measurement applied one day's recordings to ten days of failures. A weak result: the 150 failures that passed the flake filters come from 44 verifies. | `investigation/redesign-brief.md` §4.2; scratch `leak/` | needs the scratch data |
| 3.2 | "With listings removed altogether ... the key as built failed to move in 12 cases and narrower keys in 30 to 54; at least two are real" | The same 217 with listings taken out (harsher than keying by names): as built 12; import closure 30; one hop 32; own files 54. Of those, 7, 12, 12 and 30 were not checked by hand. At least two of the unchecked are real (`test_code_default_hatch_guard.py` gets its source through a shared fixture whose work runs in child processes). | `investigation/redesign-brief.md` §4.2 | needs the scratch data |
| 3.3 | "388 of the pilot's 656 tests met the launching shell's" `OLDPWD` | Tests of S-PILOT whose children probed the launching shell's working folder (the production checkout) at start-up; an artefact of how the pilot was launched. | `tracing-pilot/runs/s656/analysis-all.txt` (the line for the production checkout: 388 tests, 918.6 s); `tracing-pilot-result.md` Q3 | reproducible from this folder |
| 3.4 | The closed platform list, "the pilot was unsure of three ... found three outside the list" | Distinct platform entries the children of S-PILOT touched and how many tests touch each (for example `/etc/ld.so.cache` 652, `/etc/ssl` 114, `/etc/passwd` 55, `/etc/hosts` 30, `/etc/mime.types` 8, `/etc/os-release` 2). Unsure: `/usr/local`, `/etc/passwd` and `/etc/group`, `/etc/ld.so.preload`. Outside the list but behaving like platform files: `/etc/selinux`, `/etc/gnutls`, `/etc/gitattributes`. | `tracing-pilot-result.md` Q3 ("Platform files"); `tracing-pilot/runs/s656/analysis.json` (`strace.q3.platform_entries`) | reproducible from this folder |

### A7.4 Attribution: whose access is it

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 4.1 | "78 test files carry such marks (a grep)" | Test files under test directories with a `mark.xdist_group` site: 78 files with 150 sites (`orchestrator` 45, `fused-memory` 15, `tests` 9, `scripts` 5, `shared` 2, `dashboard` 1, `escalation` 1). A `git grep`, once, at the substrate check; the earlier "80 files, 243 marks" was corrected. | a one-off grep; no file | not reproducible (a `git grep` for `xdist_group` reproduces it at a given commit) |
| 4.2 | "the shared parse of the repository in `orchestrator/tests` joins 26 files (a grep for its constant)" | Files that carry the one group constant. A grep, not a collection run. | a one-off grep; no file | not reproducible |
| 4.3 | "Measured on 24 random files recorded alone: all passed; 21 had no refused load-time access under today's classifier; an `orchestrator` file's process imported about 436 repository modules against 1,141 in a shared worker" | 24 randomly chosen test files (14 `orchestrator`, 6 `fused-memory`, 4 `shared`) recorded one at a time. 436 is for `orchestrator` files (117 in `fused-memory`, 35 in `shared`). Not run in parallel, so the "do not run together" marks were not tested. | `investigation/redesign-brief.md` §6, Question B4, and §10; scratch `isolation_pilot.tsv`, `startup_cost.tsv`, `perfile_record_cost.tsv` | needs the scratch data |
| 4.4 | "Pilot: `orchestrator`'s 2,711 tests that start a subprocess, recorded with the working directory moved; all passed" | The `orchestrator` tests that started a child in an earlier recording run, recorded with each test's working folder moved to its own temp folder. Counts only; no per-test list is quoted. | the drafting session's hand-off note; scratch `cwdpilot/` and `cwd_pilot.sh` (neither in this folder) | needs the scratch data |
| 4.5 | "Pilot. 656 sampled tests of `scripts` that start a child ... 655 passed and 1 skipped both ways; no test changed outcome" | S-PILOT, plain arm against `strace` arm. Outcomes counted from each arm's junit file: 655 passed and 1 skipped in each; tests whose outcome differs from plain: 0. | `tracing-pilot-result.md` Q2; `tracing-pilot/runs/s656/analysis-all.txt` ("outcomes and CPU") | reproducible from this folder |
| 4.6 | "CPU at least 1.26 times plain recording (771 against 614 user-plus-system seconds): a lower bound" | `/usr/bin/time` over the whole pytest session including reaped children: plain 494.75 + 119.15 = 613.9 s; `strace` 526.65 + 244.59 = 771.2 s; ratio 1.256. The tracer processes are re-parented away from pytest, so their own CPU is not counted: a lower bound. Wall-clock is not reported (the host was loaded). | `tracing-pilot/runs/s656/{plain,strace}/time.txt`; `analysis-all.txt` | reproducible from this folder |
| 4.7 | "2,663 of 2,664 children were wrapped; the other starts a program that does not exist" | Children started during a test's setup, call or teardown by 655 tests of S-PILOT; the one unwrapped is `test_file_escalation_survives_a_missing_uv`. | `tracing-pilot-result.md` Q2; `analysis.json` `strace.spawn_counts` | reproducible from this folder |
| 4.8 | "Tracked files read by a test's children: none for 210 of 655 tests; median 2, 90th percentile 26, maximum 5,687" | Tests of S-PILOT with a wrapped child (655): tracked repository files any child tree touched, per test. | `analysis.json` `strace.tracked_per_test`; `tracing-pilot-result.md` Q3 | reproducible from this folder |
| 4.9 | Interposition: "It cost no measurable CPU. But with its second version 1 test changed outcome and 27 tests lacked a repository path that `strace` saw (3 of them a tracked file)" | S-PILOT, interposition v2 against plain and against `strace`. CPU ratio 0.956 (v1: 1.000), both within run-to-run noise. 27 tests (42.6 s, 2.6% of test time) where `strace` saw a repository path v2 did not; 3 of them a tracked file. | `tracing-pilot/runs/s656v2/analysis-all.txt`, `q4-compare.json` (`summary`), `time.txt` | reproducible from this folder |
| 4.10 | "its first version missed every stat by a Python child, in 156 tests" | v1 against `strace`: 173 tests where `strace` saw a repository path v1 did not (694.1 s, 42.3%); 156 of them a tracked file; 12,709 path misses were Python `stat` (the uv Python is linked against the pre-2.33 names for stat). | `tracing-pilot-result.md` Q4; the v1 comparison file is over 1 MB and is not here | needs the scratch data |
| 4.11 | "In the pilot 6 of 656 tests fail the check with the wait and 19 without it" | Without a wait: 17 children in 17 tests still running or lacking an exit line at teardown, plus 2 traces never written = 19 tests (2.9% of tests, 2.0% of test time). With the wait: the 19 tests re-run alone with the tracer's lock, polling every 5 ms for up to 5 s; 6 children in 6 tests were still not final (2 never started, 2 fixture servers stopped later, 1 leaked grandchild, 1 detached child). | `tracing-pilot-result.md` Q5; the 19 are in `analysis.json` (`strace.spawn_counts`) and `tracing-pilot/incomplete19.txt`; the re-run is `runs/q5lock` | the 19: reproducible from this folder; the 6: needs the scratch data |
| 4.12 | "the longest wait seen was 0.3 s, one observation" | In the re-run above, one child became final after 311.5 ms; every other final child was final at teardown. A single observation under heavy load; no distribution. | `tracing-pilot-result.md` Q5 | needs the scratch data |
| 4.13 | "Without phase H, 297 (45%) are recordable: 1 that nothing disqualifies, and 296 whose only issue is a probe of a path that does not exist ... (225 of them also met the `OLDPWD` probe)" | S-PILOT, first-disqualifying class. 1 nothing; 71 only paths that do not exist; 225 only such paths plus the `OLDPWD` probe; 71 + 225 = 296; 297 / 656 = 45.3%. | `tracing-pilot-result.md` Q3; `tracing-pilot/runs/s656/q3extra-strace.txt` | reproducible from this folder |
| 4.14 | "Phase H adds the tests whose only real file of the user is git's configuration, 137: about 434 (66%)" | Tests whose only disqualifier is class 2 and that read `~/.gitconfig`: 137 (220 touch it). 297 + 137 = 434 (66.2%). | `q3extra-strace.txt` (the line for `~/.gitconfig`: "only 137"); `tracing-pilot-result.md` Q3 | reproducible from this folder |
| 4.15 | "Treating uv's directories as toolchain and fixing the nine reads of the production checkout gives 457 (70%, and 35% of the sample's test time)" | 457 is the pilot's figure with every class-2 read ignored: the 456 tests whose only disqualifier is class 2, plus the 1 with none (569.2 s, 34.7%). The nine reads are 7 tests reading the production checkout's account file and 2 its orchestrator config. Whether the three fixes named (git configuration, uv's directories, the production checkout) cover all of the 160 tests that read a real class-2 file: by the digest, 158 do; the other two also read another checkout's orchestrator config and the user's runtime directory. That gives 455 (69.4%), not 457 (section 5). | `tracing-pilot-result.md` Q3 ("Tests whose ONLY disqualifier is class 2"); `q3extra-strace.txt` | the 457: reproducible from this folder; the 455 check: needs the scratch data (`digest.json`) |
| 4.16 | "if the 48 tests first disqualified by the name-service cache socket and the 61 first disqualified by a loopback connection all become recordable, at most 566 (86%, and 58% of the test time)" | 457 + 48 + 61 = 566 (86.3%). Test time: 34.7% + 7.1% + 16.5% = 58.3% (first-disqualifying table: name-service socket 48 tests, 117.4 s; loopback 61 tests, 271.3 s). The 61 are mostly the tests' own fake servers; the pilot did not check which ports their process trees bound. | `tracing-pilot-result.md` Q3 | reproducible from this folder |
| 4.17 | "What then stays refused: the desktop's display or message-bus socket (45 and 10 tests), a connection off the host (7 tests, 18% of the sample's test time), git's own store or refs (30), and a child record that is not final (6 to 19)" | Tests touching each class (a test is in every class it touches): X11 display socket 45, system message bus 10; connection off the host 7 (289.0 s, 17.6%); git store or refs 30 (8.2%); record incomplete 18 as first disqualifier (6 with the wait, 19 without). | `tracing-pilot-result.md` Q3 and Q5 | reproducible from this folder (the 6: needs the scratch data) |
| 4.18 | "The earlier figure 'tracing at five times the CPU' was for tracing the whole pytest process" | The investigation's first kernel-trace pilot (tracing the recorder's whole pytest process): about five times the CPU of a plain run; two `orchestrator` tests failed only under the tracer; a group of deep merge-queue tests hung. | `investigation/redesign-brief.md` §6, Question D3; scratch `stracepilot/` | needs the scratch data |
| 4.19 | The lane's budget: "at least 7 to 12 CPU-hours" | 3.70 CPU-hours per full verify (S-SCHED §2) x the test share, 63% to 88% (the evidence's wall shares: at least 63% in test execution, 87.9% in pytest sessions; the amendment applies them to a CPU figure) x 1.5 to 2.4 for recording a file alone (measured on the 24 files of row 4.3: 1.5 in `shared`, 1.8 in `fused-memory`, 2.4 in `orchestrator`): 3.5 to 7.8; x (1 + 0.26 x 0.38) for the 1.26 on the 38% of test time that starts children: 3.8 to 8.6; x 15/14 for the second order of one file in fourteen: 4.1 to 9.2; + 3 CPU-hours of process starts (1.4 to 5.6 CPU-seconds each over about 2,800 test files): 7.1 to 12.2. | arithmetic on S-SCHED and rows 4.3, 4.6; `investigation/redesign-brief.md` §6 B4 | reproducible from this folder (arithmetic) |
| 4.20 | "two to three hours of wall time if each gets a core" | 7.1 / 4 = 1.8 and 12.2 / 4 = 3.05 hours, on four file processes. An assumption, not a measurement. | row 4.19 | reproducible from this folder (arithmetic) |
| 4.21 | "as built, about 4.7 to 6.5 CPU-hours took 1.5 to 4.7 hours of wall time" | As built the recorder cost roughly twice a module's CPU (measured on one process: 5.9 to 13 s for `sampler`, 182 to 372 s for `escalation`): 3.70 x 0.63 x 2 = 4.7 and 3.70 x 0.88 x 2 = 6.5. Wall: the recorder's six production runs took 3.7, 4.2, 4.7, 2.7, 1.5 and 3.0 hours. | `investigation/redesign-brief.md` §4.3; the CPU-hours are a reviewer's derivation, recorded in a revision note that is not committed | not reproducible (the runs' logs are not committed) |
| 4.22 | "the audit's median pass is 82 minutes" | Stated by a reviewer. No measurement is recorded anywhere I could read. | source not found (section 4) | not reproducible |
| 4.23 | "As built the recorder ran in every pass and moved passes from every 2 to 5 hours to every 7 to 10" | The background lane's pass interval before and after the recorder joined it on 2026-12-05. | `investigation/redesign-brief.md` §4.3 and §8 | needs the scratch data (the lane's history) |

### A7.5 The key: narrowed toward what the test depends on

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 5.1 | "2,096 sampled tests of nine modules", "1,239 files" | S-KEY; the Python files in which a sampled test executed a line. | `key-rule/results.json`; `key-rule/soundness.json` (`sampled_tests` 2096, `covered_files` 1239) | reproducible from this folder |
| 5.2 | Table row 1: 61% | `D3n` pooled, 60.67% | `key-rule/results.json` `summary.pooled_replay`; `dsim.py` | reproducible from this folder (pooling of the stored rows) |
| 5.3 | Table row 2: 75% | `D4n` pooled, 74.88% | same | same |
| 5.4 | Table row 3: 89.1% | `D2n` = `F0` pooled, 89.13% | same | same |
| 5.5 | Table row 4: 87.9% | `F2c` pooled, 87.86% | same | same |
| 5.6 | Table row 5: 87.7% pooled, 78.7% `orchestrator` | `F2ci` pooled 87.74%; `orchestrator` row 78.68% (`results_imptime.json`) | `key-rule/results.json` `summary.replay`; `results_imptime.json` | same |
| 5.7 | Table row 6: 63.7% to 75.2% pooled, 22.9% to 50.5% `orchestrator` | S-FALL, grain (ii), every site, base `F2ci`: worker 63.71%, closure 75.18% pooled; `orchestrator` 22.9% and 50.5%. Every other test keeps the narrow key. | `fallbacks/results.json`, `results2.json` | reproducible from this folder (stored rows); regenerating needs the scratch data |
| 5.8 | Table row 7: 77.0% to 82.2% pooled, 59.8% to 70.0% `orchestrator` ("once leaf κ0 has rewritten one test guard") | The same with every site in `orchestrator/tests/_spawn_seam_guard.py` taken out (variant `seam_file_out`): worker 77.02%, closure 82.22% pooled; `orchestrator` 59.8% and 70.0%. The leaf is the amendment's; the variant is the price of it. | `fallbacks/results2.json` (`unmoved.F2ci.ii_*_seam_file_out`) | same |
| 5.9 | "44% of the sampled tests, pooled, and every `orchestrator` test" fall back process wide | S-FALL count: 44.1% pooled; `orchestrator` 304 of 304 (the guard's two functions `_resolve` and `restore_spawn_seams` each hold a site every `orchestrator` test executes). Other modules, share of tests: `escalation` 19.6%, `fused-memory` 15.7%, `cockpit` 13.6%, `tests/scripts` 12.3%, `client-feed` 11.2%, `dashboard` 7.6%, `sampler` 6.2%, `shared` 3.5%. | `fallbacks/results.json` (`modules.*.fallback_share`), `sites.json` | reproducible from this folder |
| 5.10 | "With that file's sites taken out: 22% pooled and 38% of `orchestrator`" | The same count with the guard file's sites taken out: 21.7% pooled, 37.8% of `orchestrator`. | `fallbacks/results2.json` (`fallback_share.seam_file_out`) | reproducible from this folder |
| 5.11 | "three validators in `orchestrator/src/orchestrator/config.py`, 63 or 64 tests each; a package `__getattr__`, 30" | Sites by number of `orchestrator` tests that execute them: `_validate_models_in_allowlist` 64, `_honor_deprecated_simple_task_scalars` 64, `MergeDeepConfig._validate_depth_table` 63; `merge_lane/__init__.py` module `__getattr__` 30. | `fallbacks/sites.json` | reproducible from this folder |
| 5.12 | "counting only sites outside test directories, 19% pooled" | S-FALL count with sites in test directories left out: 18.9% pooled (33.6% of `orchestrator`). | `fallbacks/results.json` (`fallback_share.no_tests_dir`) | reproducible from this folder |
| 5.13 | "2,318 for `orchestrator`: 2,263 imported files, test files included, and 54 Python files read as data"; "a median of 572"; "about 436 measured in one process per file" | The low end of the range: every repository module the sample's one shared worker had imported. 2,318 is the figure in `fallbacks/results.json` (`loaded_files_median.worker`; 2,317 files in `worker_loaded_py_files`). The split 2,263 + 54 comes from the shard data, which is not here. 572 is the median of the static closure (`loaded_files_median.closure`). 436 is row 4.3. | `fallbacks/results.json`; row 4.3 | 2,318 and 572: reproducible from this folder; the split and 436: needs the scratch data |
| 5.14 | Last row of the table, in bold: 74.8% to 80.0% pooled, 55.2% to 65.3% `orchestrator` ("the figure to plan on"); also the preceding "`re_export` and `unresolved_name` ... alone cost 0.2 to 0.3 points" and "90% of tests have at least one" `second_step_reference` | A reviewer's figures (delta review, finding 5, addendum), on S-KEY, S-FALL's pooling and base 87.7%. **Rule.** A file in the set below is keyed by object id: the test's key also moves when that file changed at the merge verify. *Strict reading* (`re_export`, `unresolved_name`): for every name the key follows into another file (the union of what `fn.py::follow` returns for the test), if that file itself imports the name the chain is chased to the defining file and every file past the first step joins the set; if the name is not a top-level name of the file, the file joins the set. *Wide reading* (`second_step_reference`): the same chase for every name in a followed file's closure that the file imports, not only the followed name. Results, tests whose key does not move, pooled / `orchestrator`: base 87.7% / 78.7%; strict added 87.4% / 78.5%; wide added 84.6% / 71.8%; after κ0 as row 5.8, strict added 76.8% to 82.0% / 59.7% to 69.9%; after κ0, wide added 74.8% to 80.0% / 55.2% to 65.3%. Share of tests with at least one file in the set: strict 69% pooled (every `orchestrator` and `fused-memory` test, through one conftest import each); wide 90% pooled, median 32 files for an `orchestrator` test. The wide figure is a lower bound on its set. Reviewed by nobody; the revision did not re-run it. | the reviewer's read-only scripts, fed on standard input, built on `fallbacks/fb.py` as `fb2.py` is, reading `fallbacks/flags.npz`; nothing was saved | not reproducible (no script kept); `fb2.py` shows the pattern |
| 5.15 | "Keying the loaded files by object id instead of import surface gives 0.3 to 0.7 points less at every figure" | S-FALL, grain (i) against grain (ii), base `F2c`: pooled 63.02 against 63.72 (0.70) and 74.51 against 75.19 (0.68) for every site; 76.74 against 77.06 (0.32) and 81.95 against 82.26 (0.31) with the guard file out. | `fallbacks/results2.json` (`unmoved.F2c`) | reproducible from this folder |
| 5.16 | Fall-back table, "In the sample" column: `re_export` 1,070 follows; `unresolved_name` 66 follows, 2 targets | Sums over the nine modules of `stats.followed_name_is_reexport` (1,070), `followed_name_not_top_level` (66) and `followed_into_unparsed` (2): follows of a name into another file that the key makes. | `key-rule/results.json` (`<module>.stats`) | reproducible from this folder |
| 5.17 | `metaclass_or_class_keywords`: "6 classes in 4 files" | Classes with a metaclass or class keywords among the 1,239 covered files: 6 classes, 4 files. | `key-rule/soundness.json` | reproducible from this folder |
| 5.18 | `global_assigned_in_function`: "34 names in 11 files" | Module-level names assigned through `global` in a function: 34 names in 23 files. The 11 files are those with a function that reads a global assigned in another function (17 functions). The amendment's "11" does not match "34 names" (section 5). | `key-rule/soundness.json` (`module_globals_assigned_in_functions`, `functions_reading_a_global_assigned_in_another_function`) | reproducible from this folder |
| 5.19 | `cross_module_mutation`: "4 statements in 3 files"; the residual "69 such calls in 37 covered files" | Top-level statements that assign to an attribute or item (4 statements, 3 files); top-level bare calls (69 calls, 37 files), over the 1,239 covered files. | `key-rule/soundness2.json` | reproducible from this folder |
| 5.20 | `computed_attribute`: "141, 7, 20 and 1 bare sites; 8; 11"; `dynamic_namespace`: "2, 2, 1"; `computed_import`: "9 calls in 7 files; 2 files" | Over the 1,239 covered files: `getattr` 141 (86 files), `hasattr` 7, `setattr` 20, `delattr` 1 with a non-literal name; `__dict__` 8; `vars()` 11; `globals()` 2, `locals()` 2, `eval` 1 (`exec`: no count); `import_module` with a computed name 9 calls in 7 files; modules defining `__getattr__` 2. | `key-rule/soundness.json` | reproducible from this folder |
| 5.21 | "A first-party import made inside a function ... 664 statements in 85 of the 1,239 covered files" | Function-local `from` imports of first-party modules. | `key-rule/soundness.json` (`function_local_first_party_from_import`) | reproducible from this folder |
| 5.22 | "(measured: ... a pass assumed stored at the previous merge verify; every refusal and the schedule are ignored)" | The rule of S-KEY. | S-KEY | see rows 5.2 to 5.8 |
| 5.23 | `second_step_reference`: "90% of tests have at least one"; `memoised_function`, `star_import`, `patched_by_string`, `unplaced_import`: "not counted" | The first is row 5.14. The others have no count anywhere; the weekly report is to price them. | row 5.14 | not reproducible |

### A7.7 Beside the rotating schedule

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 7.1 | "one dispatch in eight either way"; the rotation-turn condition "costs about nothing" | A file on its rotation turn really runs on one dispatch in eight, and is then credited, which resets the count the bound reads; so the rotation-turn run takes the place of the bound's forced run. With the rule the file may replay on 7 of 8 dispatches; without it, on the dispatches of 7 moves in 8; both are 7/8. The period is the bound (8 moves). | a reviewer's finding in the revision notes (not committed); `merge_test_schedule/plan.py::_decide`, `::is_rotation_turn` | reproducible from this folder (arithmetic) |
| 7.2 | "37% of merge verifies over fifteen days and 21% on the rented host's first day" | Rows 1.13 and 1.14. | rows 1.13, 1.14 | not reproducible |
| 7.3 | "task 12825 measured 38 to 47 s for 20,000 synthetic recordings" | Keying 20,000 tests with 400 shared inputs each; the figure is task 12825's measurement. | `investigation/redesign-brief.md` §6, Question F; task 12825 | not reproducible (the task's measurement is not in this folder) |
| 7.4 | "can exceed the 131,072-byte limit of one command argument" | The per-argument limit of a command line on Linux (32 pages of 4,096 bytes), which bounds the remote spec; the cache plan's open question 6 states it. A constant, not a measurement. | the cache plan's open question 6 | not reproducible |

### A7.10 Resolved design decisions, and the text they change

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 10.1 | "the share of tests that replay falls from 87.9% to 32% with one recording a day (26% to 40% by the hour), 49% every eight hours, 60% every four, 68% every hour" | S-KEY with key `F2c`, pooled. As built: replay at a merge verify unless the key moved (a pass assumed stored at the previous merge verify). Strict: a recording is taken every `period` hours; a key move voids the recording until the next one; while void the test runs and stores nothing; after a recording the test must really run once to store a pass. Mean over phases of the recording clock, and min and max: every 24 h 32.3% (26.0 to 40.4); every 12 h 42.5%; every 8 h 49.4%; every 4 h 59.6%; every 2 h 65.0%; every 1 h 68.0%. An upper-bound model: every refusal ignored, tests that start children not excluded. A count of tests. | `strict-rule/strict_recording_price.json` (`F2c`); `strict_recording_price.py` | reproducible from this folder (the stored result); regenerating needs `fn/inv.npz` (not here) |
| 10.2 | "Charging executed code to every test of the file. The share falls from 87.9% to at most 87.6% (only sampled tests could be united; computed ad hoc from the sample's arrays, no script kept)" | S-KEY, key `F2c`: the share of tests whose key does not move when the executed code of every test of the same file is charged to each test of it. Computed once, read-only, from `fn/inv.npz` in the first revision. 87.86% to 87.56% (the per-file union). | a revision note (not committed); no script, no file | not reproducible |
| 10.3 | "About 16% of sampled tests had no key move in 24 hours (also ad hoc and not reproducible), so at one run a day it saves about a sixth of a run" | S-KEY, key `F2c`: the share of tests whose key did not move in a 24-hour window, 16% overall, 15% to 19% by the phase of the window; computed once from `fn/inv.npz`. Re-recording a test file only when one of its inputs changed would skip those tests: 16% is about a sixth of a run. | a revision note (not committed); no script, no file | not reproducible |

### A7.11 What the owner has ruled, what is written in, and the decisions that are still his

(The figures in decision 1 are left out: the leak-counting text is to change.)

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 11.1 | Decision 3: "17% of `orchestrator` tests read the production checkout's account file, and 7% of `shared` tests the user's Claude settings" | Random samples on the scratch copy (the rows of row 1.3): of the `orchestrator` sample (235 tests) 17% read the production checkout's account file (16% of `fused-memory`, 8% of `escalation`); of the `shared` sample (221 tests) 7% read the user's `~/.claude/settings.json` (3% of `orchestrator`). A count of sampled tests. | `investigation/redesign-brief.md` §2.1, last bullet | needs the scratch data |
| 11.2 | Written in 4: "After it 38% of `orchestrator` tests still fall back to the widest key" | Row 5.10: 37.8%, a lower bound. | `fallbacks/results2.json` | reproducible from this folder |
| 11.3 | Written in 5: "about three points pooled and seven for `orchestrator`, the delta critic's unreviewed figure" | Before leaf κ0: 87.7% to 84.6% pooled (3.1 points) and 78.7% to 71.8% for `orchestrator` (6.9) when the second import step is closed at file-whole grain (row 5.14, wide reading). | row 5.14 | not reproducible |
| 11.4 | Decision 7: "In the pilot's 656 `scripts` tests that start a child, 45% are recordable without it and about 66% with it; nearly every test that runs `git` (a third of the sample) is refused without it" | S-PILOT. 297 (45.3%) and 434 (66.2%): rows 4.13 and 4.14. "A third": the 220 tests that read `~/.gitconfig` of 656 = 33.5%. | `tracing-pilot-result.md` Q3; `q3extra-strace.txt` | reproducible from this folder |

### A7.14 Contract additions, "Bounds"

These are estimates. Each states the population and the size it assumes; none was measured except the registry's 4.3 KB.

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| 14.1 | "at most 50 entries each ... about 15 KB per module unit; unbounded, a verify replaying 15,000 tests would write about 2 MB" | A cap of 50 per-test entries on a verify event's lists: 15 KB / 50 = 0.3 KB an entry, the size row 14.5 uses, but the rule is not recorded. The 2 MB is 15,000 entries of about 0.13 KB, which does not match 0.3 KB; the entry size behind it is not stated. | the amendment; no file | not reproducible (estimate; section 4) |
| 14.2 | "4.3 KB on average for the 385 test entries in the registry on 2026-12-07" | A read-only read of the live registry on 2026-12-07: 385 test entries, the average size of the `inputs` list in a consumed row. A one-off. | a revision note (not committed); no file | not reproducible |
| 14.3 | "about 0.4 KB" per consumed row without the list | An estimate of a row's fixed columns. | none | not reproducible (estimate; section 4) |
| 14.4 | "131,578 tests of the nine sampled modules ... about 1,600 rows and 0.7 MB a verdict at one request, about 20 MB in all; about 15,000 rows and 6 MB a verdict in batches of eight, under 200 MB in all" | 131,578 = the sum of the nine modules' real test counts (S-KEY weights; `tests/scripts` stands in for `scripts`). Rows a verdict: test-seconds spread evenly over the tests; half of the tests in files that allow replay replay; files of non-negative value are 2.5% (one request) and 23.3% (batches of eight) of test-seconds (S-SCHED): 131,578 x 2.5% x 1/2 = 1,645 and 131,578 x 23.3% x 1/2 = 15,330. Sizes: 1,600 x 0.4 KB = 0.64 MB; 15,000 x 0.4 KB = 6 MB. "In all": rows and markers are kept for the newest 32 moves of main: 0.7 x 32 = 22 MB and 6 x 32 = 192 MB. | `key-rule/tables.py::WEIGHTS`; S-SCHED | reproducible from this folder (arithmetic) |
| 14.5 | "a test entry holds its key and the id of the recording's list, at most two per test and role, about 0.3 KB each: about 80 MB for every test at the merge role" | 131,578 tests x 2 entries x 0.3 KB = 79 MB. | `key-rule/tables.py::WEIGHTS`; the 0.3 KB is an estimate | reproducible from this folder (arithmetic); the entry size is an estimate |
| 14.6 | "Recordings: ... about 1.5 KB a test, about 200 MB in all" | 131,578 x 1.5 KB = 197 MB. The 1.5 KB is an estimate. | same | same |

### Section 14, "Rough size"

| # | Figure as written | What it counts | Source | Reproducible |
|---|---|---|---|---|
| S.1 | "At one new request the schedule runs about 19% of test-seconds: ... 2.5 points, ... about 12, ... about 5"; "in batches of eight about 38%, of which files of non-negative value are 23 points and rotation turns about 10" | Row 1.10. | S-SCHED §4 | reproducible from this folder (arithmetic) |
| S.2 | "one to three points, so about 18% and no lower than 16%"; "about 28% under the safe form, no lower than 26%" | Row 1.11. | same | same |
| S.3 | "The deep form ... about 12%"; "about 22%" | Row 1.12. | same | same |
| S.4 | "192 of the 524 merge verifies ... (37%), and 6 of 29 on the rented verify host's first day (21%), which makes one to three points about 0.4 to 1.2, or 0.2 to 0.7" | Rows 1.13, 1.14, 1.15. | the lead's measurement | not reproducible |

### Figures outside the indexed sections that I noticed

These were not asked for; they are listed so the amendment's other sections can be checked.

| Where | Figure | Source |
|---|---|---|
| A7.8 | "Provisioning a tree took 99 s in the audit's narrowed confirm" | the cache plan's amendment of 2026-12-04; not in this folder |
| A7.9 | "about 260 MB a run as built" | `investigation/redesign-brief.md` §8, piece 1; the size of the copied run's shards (`lane-shards/`, 259 MB); not in this folder |
| A7.9 | "about a seventh high": in record-only a `VALUE` file is credited at every move, so would-replays are counted on 8 dispatches in 8 instead of 7 in 8 | arithmetic: 8/7 |
| A7.9 mark 6 | "at most 5.4 hours in 24 ... under a third" | 4 hours (the wall limit) + 82 minutes (row 4.22) = 5.4; 5.4 / 24 = 22.5%. The 82 minutes has no source |
| Section 14 rule 11 | "about 3,250 characters" | one character per file for the files the schedule enumerates: 3,246 files with the 118 untimed files at the median (S-SCHED §1) |

## 4. Figures whose source I could not find

1. **"The audit's median pass is 82 minutes"** (A7.4, and through it "5.4 hours in 24" in A7.9). Stated by a reviewer; no
   measurement or file records it. It is not in the investigation report or in the schedule plan's evidence.
2. **"About 90 test files"** (A7.1). The investigation report gives per-module counts that add to about that
   (about 15, 12, 20, 42 and a few more, with overlaps), but records no single count. The figure first appears in a hand-off
   note.
3. **The sizes in A7.14 "Bounds"**: 15 KB per module unit, about 2 MB, about 0.4 KB a consumed row, about 0.3 KB a stored
   pass, about 1.5 KB a test. The amendment calls them "estimates, each with its rule"; the rule is recorded only for the
   multiplications (rows 14.4 to 14.6), not for the per-row sizes. The 4.3 KB is a dated read of a live store with no file.
4. **The delta review's second-step figures** (A7.5's last row and the sentence on `re_export` and `unresolved_name`; A7.1's
   75% to 80% and 55% to 65%; A7.11 written-in 5). The source exists (the review's addendum), and its rule is in row 5.14,
   but the scripts were run from standard input and not saved, so they cannot be re-run. They are unreviewed.
5. **87.6% and "about 16%"** (A7.10). Computed once from `fn/inv.npz`; the amendment already marks them not reproducible.
6. **The merge-verify counts by host** (A7.1; A7.7; section 14): 524, 192, 319, 13; 6, 10, 13 of 29. The source is the lead's
   query of 2026-12-07; the rule is in rows 1.13 and 1.14. No file records it, and "events, not distinct verifies"
   and the treatment of cancelled verifies are not stated.
7. **The one-off greps**: 78 files and 26 files (A7.4). The rule is stated; no output was kept.
8. **Sources whose scripts are here but whose data is not.** The 15%, 19%, 24%, 35%, 42%, 50% simulation of A7.1
   (`replay-simulation/`); the 217 judged failures and the 12 and 30 to 54 unmoved keys of A7.3 (`leak-measurement/`); the
   3,827-test kernel comparison (`kernel-comparison/`); the 2,711-test working-directory pilot
   (`working-directory-pilot/`). The 24-file pilot's tables are here in full (`per-file-pilot/`). The 87,310-line
   production log is not here. Rows 1.4, 1.6, 3.1, 3.2, 4.3 and 4.4 above still read "needs the scratch data" for
   that reason.

## 5. Where the amendment's text and its source differ

All five were corrected in the amendment on 2026-12-08, after this report was first written; they are kept here as the record of what was checked.

1. **A7.5, `global_assigned_in_function`: "34 names in 11 files".** `key-rule/soundness.json` has 34 names in 23 files; the
   11 files are those with a function reading such a global (17 functions).
2. **A7.1, "random samples of 28 to 348 tests per module".** The investigation's own table has samples from 28
   (`cockpit`) to 421 (`fused-memory`); 348 is `client-feed`'s.
3. **A7.4, "gives 457 (70%, and 35% of the sample's test time)" for the three fixes named** (git configuration, uv's
   directories, the production checkout). 457 is the pilot's figure with every class-2 read ignored. By the digest of
   the strace arm, 2 of the 160 tests that read a real class-2 file also read something none of the three fixes covers (the
   orchestrator config of another checkout, and the user's runtime directory), so the three fixes give 455 (69.4%). The
   difference is two tests and does not change the percentage as written. This check needs `digest.json`, which is not here.
4. **A7.4 and A7.9, "63% to 88%" of 3.70 CPU-hours.** The schedule plan's evidence gives 87.9% and 63% as shares of wall time
   (pytest sessions; test execution) and 95.5% of CPU as pytest's. The amendment applies the wall shares to a CPU figure.
5. **A7.1, "8% of tests and 38% of test time".** The investigation gives 8% and 42% as production runs the tests, and 38%
   when tests that two modules both run are counted once. The amendment gives the 38%.

## 6. Search of this folder for instance-specific text

Done with `grep` over every file after the replacements; what remains:

- `/home/`: only `/home/lib`, in `tracing-pilot/tracing-pilot-result.md` (line 219) and in `analysis.json`,
  `analysis-all.txt` and `analysis-strace.txt` of the pilot. It is a path a child process probes while looking for its
  Python prefix, and it does not exist; it is not a path of this host. `/home` alone is also named as a folder above the
  checkout, in `tracing-pilot-result.md` lines 144 and 240 and `digest.py` line 76.
- The login and the machine's name: they were in one line each of `tracing-pilot/probes/q6/out-plain/q6.jsonl` and
  `out-interpose/q6.jsonl` (the output of `sudo -n -l`). That field is redacted in both files. In
  `investigation/redesign-brief.md` the owner's first name appears in prose, as it does throughout the plans.
- Host names: none. No URL or address of this installation is in the folder.
