# Recursive-closure key: price on the key-width sample, and build cost of a whole-code-base graph

Measurement seat, 2026-12-08. For the lead; not reviewed. Scripts and results:
`<scratch>/closure2/` (paths at the end). Read-only on `fn/` and `fallback/`.

## In short

- **Rate.** The recursive closure (R-s1) keeps a test's key at **79.8% pooled, 67.0% for `orchestrator`**. Against the one-step rule
  that is 87.7% / 78.7%, and against whole files at the second step (the critic's wide reading) 84.5% / 71.7%. Every R variant
  falls between 79.6% (R-s2) and 83.9% (the narrowest one: annotations not followed, and only imports that can run for this test).
- **Most of the gap is one reading.** Following every import of the test file and its conftests, including imports inside fixtures the
  test never ran and imports under `if TYPE_CHECKING:`, costs 3.6 points (R-s1 79.8% → R-s1-runs 83.4%). Not following annotations
  gains only 0.5 to 0.9 points: the definitions that move keys are reached through code as well.
- **Planning figure** (R plus the process-wide fall-backs as `fallback/` prices them, spawn-seam guard file out): **70.3% to 75.7%
  pooled** for R-s1, 73.4% to 78.7% for R-s1-runs, 74.0% to 79.1% for R-noann-runs. One step was 77.0% to 82.2%. `orchestrator`:
  50.5% to 61.2% (R-s1), against 59.8% to 70.0%.
- **Caution.** If a fall-back site in a function that ran while the process loaded counts (R keys those bodies by source), the
  share of tests falling back rises to 71.5% pooled (R-s1), and the planning figure falls to 45.8% to 66.4%. The same count drops the
  one-step figure to 59.1% to 74.5%, so this is a gap in the existing fall-back price, not only in R.
- **Build cost.** 5,560 files, 211,056 definitions, 213,448 reference and import edges, largest cycle 15 definitions (inside one
  file). Cold: **162 CPU seconds**, 144 of them parsing. After a typical landing (7 Python files changed): **5 to 8 CPU seconds**;
  21 when the landing adds a file (my update then rebuilds every edge).
- **Hubs that make keys move:** `orchestrator/config.py::OrchestratorConfig` (reached by 38% of tests pooled, changed at 13 of 238
  merge verifies), `escalation/categories.py::EscalationCategory` (36%, 9), `fused_memory/services/memory_service.py::MemoryService`
  (29%, 7), `merge_lane/types.py::InflightEntry` (33%, 6), `event_store.py::EventType` and `git_ops.py::GitOps` (5 each). None of
  these is reached mainly through annotations (0 to 12% of the tests reaching each would stop reaching it under R-noann).

## 1. Reproduction check

Same population and price rule as before: 2,096 sampled tests of nine modules, per-test line coverage at `77417b`, the 238 merge
verifies of seven days; the share of (merge verify, test) pairs whose key does not move; pooled by each module's real test count
(`fn/tables.py::WEIGHTS`); a pass assumed stored at the previous merge verify; refusals and the schedule ignored; a count of tests,
not test time.

| Figure | Expected | Mine | |
|---|---|---|---|
| base (F2c, functions run at import keyed), pooled | 87.7% | 87.74% | reproduced |
| base, `orchestrator` | 78.7% | 78.68% | reproduced |
| critic's wide reading, pooled | 84.6% | 84.50% | within 0.1 |
| critic's wide reading, `orchestrator` | 71.8% | 71.69% | within 0.1 |
| base + fall-backs, seam file out, worker to closure | 77.0% to 82.2% | 77.02% to 82.22% | reproduced |

The base is `fn/fn.py` run unmodified (its blob-model write removed, as `fallback/fb.py` does); my run also asserts that its matrix
equals `fallback/flags.npz`'s `base|F2ci`, which fixes the test order for the fall-back matrices I reuse. The wide reading was
rebuilt from the critic's description (the scripts were not kept): for every name in a followed file's F2c closure that the file
imports, chase re-exports to the defining file and key every file past the first step whole by object id; a name the followed file
does not bind keys that file whole; followed files the test also covers are skipped as starting points.

## 2. Every design, pooled and per module

Share of (merge verify, test) pairs whose key does not move, in %. Rules below the table.

| Design | Pooled | orch | fused-mem | tests/scripts | shared | dashboard | escalation | client-feed | cockpit | sampler |
|---|---|---|---|---|---|---|---|---|---|---|
| D3n: every transitively imported module by import surface (quoted from `fn/results.json`) | 60.7 | 48.8 | 63.9 | 50.3 | 93.0 | 84.0 | 51.2 | 96.7 | 97.9 | 97.1 |
| WIDE: base + second step, files whole (critic) | 84.5 | 71.7 | 87.6 | 95.2 | 97.1 | 96.3 | 92.6 | 97.8 | 97.9 | 97.8 |
| base: one step (F2c, import-time functions keyed) | 87.7 | 78.7 | 89.7 | 95.2 | 97.2 | 96.4 | 93.3 | 97.9 | 97.9 | 97.8 |
| **R-s1** | **79.8** | **67.0** | 84.1 | 82.8 | 96.1 | 96.2 | 86.8 | 97.8 | 97.9 | 97.7 |
| R-s2 | 79.6 | 66.9 | 83.7 | 82.8 | 96.1 | 96.2 | 86.6 | 97.8 | 97.9 | 97.7 |
| R-noann | 80.6 | 67.5 | 85.6 | 83.6 | 96.1 | 96.3 | 89.8 | 97.8 | 97.9 | 97.7 |
| R-noann-fn | 80.5 | 67.4 | 85.4 | 83.6 | 96.1 | 96.3 | 87.8 | 97.8 | 97.9 | 97.7 |
| R-s1-runs (sensitivity) | 83.4 | 67.7 | 89.0 | 95.2 | 96.1 | 96.3 | 90.6 | 97.8 | 97.9 | 97.8 |
| R-noann-runs (sensitivity) | 83.9 | 68.6 | 89.5 | 95.2 | 96.1 | 96.4 | 91.8 | 97.8 | 97.9 | 97.8 |
| R-s1-nolocal (sensitivity) | 82.8 | 70.4 | 88.7 | 84.9 | 96.1 | 96.3 | 89.5 | 97.8 | 97.9 | 97.8 |
| R-s1-bareok (sensitivity) | 81.8 | 70.2 | 86.4 | 82.9 | 97.1 | 96.3 | 88.3 | 97.8 | 97.9 | 97.7 |
| R-s1-noimpbody (sensitivity) | 79.9 | 67.3 | 84.2 | 82.8 | 96.1 | 96.3 | 86.9 | 97.9 | 97.9 | 97.7 |

**Rule of R (all variants).** The key holds: the test file and conftest chain by object id, reads and listings (as the base); the
functions the test executed, by source; every defining statement in the closure, by its import-surface hash; side statements as the
variant says; and the files keyed whole (below), by object id. The closure starts from rule (c)'s set exactly as `fn.py` builds F2c:
the names the executed functions load and do not bind, the top-level statement enclosing each executed function, the names bound or
referred to by top-level statements that ran a line in the test, and the names the side statements of executed files refer to. It
is closed to a fixpoint: a defining statement (function bodies cut) contributes every name it refers to; a name the file imports
is followed through first-party imports, re-exports included, to the defining file, and the closure continues there; references
keep their attribute chain (`mod.Cls.attr`), resolved through submodules. Then the readings of section 7, chiefly: a name its target
does not bind, a target that does not parse or is dirty in the clone, a first-party module object used bare, and a first-party star
import each key the target file whole, and a whole file has every import it makes followed; the test file and its conftests, which
are whole by item 1, have every import they make followed, at any nesting; a function that ran while the process loaded (the
recording's empty coverage context) and whose top-level name is in the closure is keyed by source and its names followed.

- **R-s1**: side statements of executed files and of files entered at import step 1 (rules (b), (d)); deeper files only when a name
  is bound inside one of their side statements.
- **R-s2**: side statements of every file the closure enters.
- **R-noann**: as R-s1, but a name a defining or side statement uses only inside annotations (parameter, return and variable) is not
  followed, and imports under `if TYPE_CHECKING:` are not followed (in side statements and in whole files). The executed functions'
  own references are not filtered.
- **R-noann-fn**: only parameter and return annotations ignored; class-body and module-level variable annotations followed;
  `TYPE_CHECKING` imports followed.
- **-runs**: the test file, conftests and other whole files follow only imports that can run for this test: top-level imports, imports
  in side statements other than under `TYPE_CHECKING`, and the function-local imports of the functions the test executed.
- **-nolocal**: function-local imports are not followed anywhere (the base's treatment), whole files follow top-level imports only.
- **-bareok**: a first-party module used bare keys nothing (the base's treatment).
- **-noimpbody**: bodies of functions run at import are not added for files the test does not execute.

**Where R loses against one step.** `tests/scripts` (95.2 → 82.8) is entirely the conftest reading: `tests/scripts/conftest.py` imports
`OrchestratorConfig` under `TYPE_CHECKING` and inside fixtures; R-s1-runs gives 95.2. `escalation` (93.3 → 86.8) is half that reading
and half annotations. `orchestrator` (78.7 → 67.0) is mostly the closure itself: the -runs reading recovers only 0.7 points, R-noann
0.5, the bare-module reading 3.2. `fused-memory` (89.7 → 84.1): -runs recovers 4.9.

**Effect of excluding annotations.** In the whole-code-base graph, 151,176 edges run from a defining or side statement to a name of
its file; 88,623 of them (59%) are annotation-only (80,049 only in parameter or return annotations, 8,574 only in variable
annotations), so R-noann removes 88,623 such edges and R-noann-fn 80,049; 896 of the 62,272 resolved import edges are under
`TYPE_CHECKING`. On the sample, R-noann reaches 39,543 distinct definitions against R-s1's 42,222 (outside executed files: 9,819
against 15,593). The rate gain is small (0.9 points pooled; 3 in `escalation`) because the moving hubs are reached through code too.

## 3. Planning figure: R with the process-wide fall-backs

Fall-backs as priced in `fallback/` (`fb.py`, `fb2.py`): seam-guard file's sites taken out; grain (ii), import surface; the two
stand-ins for the loaded set, worker (low end) and static closure (high end), reused read-only from `fallback/flags.npz`. Flag rule
P1, the same as `fb.py`'s: a site of `computed_attribute`, `dynamic_namespace` or `computed_import` in a function the test executed
(own context or a visible wider fixture), or a file the key enters that defines a module `__getattr__`. Under R the key enters many
more files, which is the only change.

| Design | Tests falling back (P1), pooled / orch | Pooled, worker to closure | `orchestrator`, worker to closure |
|---|---|---|---|
| base (A7.5's row) | 21.7% / 37.8% | 77.0% to 82.2% | 59.8% to 70.0% |
| R-s1 | 23.1% / 40.1% | **70.3% to 75.7%** | 50.5% to 61.2% |
| R-s2 | 23.1% / 40.1% | 70.1% to 75.5% | 50.4% to 61.1% |
| R-noann | 23.1% / 40.1% | 70.8% to 76.2% | 50.6% to 61.3% |
| R-noann-fn | 23.1% / 40.1% | 70.8% to 76.2% | 50.6% to 61.3% |
| R-s1-runs | 22.7% / 39.1% | 73.4% to 78.7% | 51.3% to 61.7% |
| R-noann-runs | 22.3% / 37.8% | 74.0% to 79.1% | 52.5% to 62.5% |

**Range to plan on: 70% to 79% pooled**, the low end R-s1 on the worker stand-in, the high end R-noann-runs on the closure stand-in;
`orchestrator` 50% to 63%.

Two other readings of the flag, priced for the lead to choose from:

- **P2, narrower:** a module `__getattr__` counts only when the closure looks up a name the module does not bind (the only case in which
  it runs). R-s1: 20.8% / 35.5% fall back; 71.2% to 76.0% pooled; `orchestrator` 52.4% to 61.9%. R-noann-runs: 74.6% to 79.5%.
- **P3, wider and, I think, what the written rule implies:** also a site in a function R keys because it ran while the process loaded.
  R-s1: 71.5% / 99.7% fall back; 45.8% to 66.4% pooled. R-s1-runs 61.1% to 72.9%; R-noann-runs 62.5% to 73.7%. The sites are
  mostly `__post_init__` and validators that run at import and use `getattr` with a computed name over their own fields:
  `artifacts.py::PlanLifecycle.__post_init__` and `.markers_present` (265 `orchestrator` tests), the three `config.py` validators
  (210 more than the base sees), `services/mem0_write_retry.py::Mem0RetryPolicy.__post_init__` (419 of 421 `fused-memory` tests).
  The base keys such bodies in executed files too and `fb.py` did not count them: counted the same way, the base's own figure falls
  from 77.0%–82.2% to **59.1% to 74.5%** (`extras.json`; `fused-memory` goes to 100% falling back). This is a hole in the existing
  fall-back price, and the lead should take it to the plan whatever key is chosen.

## 4. Closure sizes and depths (R-s1; R-s1-runs in brackets)

Per test, median and 95th percentile. Definitions are top-level names keyed by their defining statement; files are files the closure
entered; whole is files keyed by object id other than the test file and conftests.

| Module | Definitions | Files | Whole files | Functions by source |
|---|---|---|---|---|
| orchestrator | 2,709 / 4,259 (2,567 / 3,845) | 218 / 325 (209 / 306) | 5 / 7 | 325 |
| fused-memory | 1,040 / 2,582 (545 / 2,248) | 82 / 207 (42 / 179) | 3 / 5 | 206 |
| tests/scripts | 432 / 644 (239 / 450) | 30 / 45 (13 / 23) | 1 / 2 | 81 |
| shared | 317 / 532 (298 / 512) | 24 / 33 (22 / 31) | 2 / 3 | 72 |
| dashboard | 533 / 917 (523 / 889) | 49 / 70 (47 / 60) | 1 / 3 | 140 |
| escalation | 581 / 2,271 (322 / 1,900) | 41 / 174 (21 / 146) | 2 / 7 | 83 |
| client-feed | 264 / 1,461 (same) | 13 / 51 (same) | 1 / 2 | 73 |
| cockpit | 194 / 556 (181 / 518) | 11 / 37 (11 / 34) | 1 / 2 | 61 |
| sampler | 270 / 372 (221 / 372) | 16 / 20 (14 / 20) | 1 / 1 | 73 |

For comparison: the static import closure of an `orchestrator` test's own files has a median of 572 files.

**Depth at which the closure stops growing** (largest number of import steps, shortest path, to any file it enters). Pooled share of
tests: R-s1 — 2 steps 6%, 3 steps 27%, 4 steps 36%, 5 steps 4%, 6 steps 27%. By module: `orchestrator` 3:3, 4:70, 5:12, 6:219
tests; `fused-memory` 3:45, 4:350, 5:26; `escalation` 3:133, 4:3, 5:18, 6:55; `tests/scripts` 3:219, 4:21, 5:3, 6:1; `shared`
2:28, 3:232; the four small modules 2 or 3. R-noann stops earlier (1 to 5 steps; 34% at 5). Nothing goes past 6 in any variant but
R-s2 (7 steps for 24%). So one step is never the fixpoint, and the second step (the critic's) still stops short for most tests.

## 5. The hubs

**The twenty definitions reached by the most tests** (outside files the test executes; a definition in an executed file is in every
design's key) are all in two shared pytest helpers that changed at none of the 238 merge verifies: four in
`shared/src/shared/pytest_fake_clock.py` and `testing_fake_clock.py` (1,852 sampled tests, 87% pooled; `FakeClock` reached only through
an annotation in both files) and sixteen in `shared/src/shared/account_reserve.py` (1,280 tests, 81%; 19% of those tests reach them
only through annotations, 100% for `datetime`, `ClassVar` and `TypeAlias`). They cost nothing. The full list is
`pooled.json`, `hubs_by_tests`.

**The definitions that make the key move**, ranked by tests reaching × merge verifies at which the definition changed. Changed means
its import-surface defining statement changed (for a class: its body with method bodies cut, so fields, method signatures and
decorators). Annotation-only: share of the tests reaching it under R-s1 that do not reach it under R-noann.

| Definition | Tests (pooled share) | Changed at (of 238) | Annotation-only | Tests under R-s1-runs |
|---|---|---|---|---|
| `orchestrator/src/orchestrator/config.py::OrchestratorConfig` | 502 (38%) | 13 | 7% | 230 |
| `escalation/src/escalation/categories.py::EscalationCategory` | 362 (36%) | 9 | 8% | 331 |
| `fused-memory/src/fused_memory/services/memory_service.py::MemoryService` | 387 (29%) | 7 | 0% | 53 |
| `shared/src/shared/cli_invoke.py::AgentResult` | 1,136 (76%) | 2 | 0% | 583 |
| `orchestrator/src/orchestrator/merge_lane/types.py::InflightEntry` | 296 (33%) | 6 | 2% | 290 |
| `orchestrator/src/orchestrator/event_store.py::EventType` | 352 (34%) | 5 | 1% | 347 |
| `orchestrator/src/orchestrator/git_ops.py::GitOps` | 334 (32%) | 5 | 12% | 289 |
| `fused-memory/src/fused_memory/backends/graphiti_client.py::GraphitiBackend` | 401 (30%) | 4 | 0% | 401 |
| `orchestrator/src/orchestrator/config.py::TimeoutsConfig` | 502 (38%) | 3 | 7% | 230 |
| `orchestrator/src/orchestrator/config.py::GitConfig` | 502 (38%) | 3 | 7% | 231 |
| `orchestrator/src/orchestrator/merge_lane/types.py::LandingCandidate` | 296 (33%) | 4 | 7% | 290 |
| `shared/src/shared/vllm_bridge_route.py::BridgeSettings` (and its `dataclass` import) | 1,182 (80%) | 1 | 98% | 630 |
| `shared/src/shared/config_dir.py::TaskConfigDir` | 1,144 (78%) | 1 | 0% | 588 |
| `shared/src/shared/cli_invoke.py::BridgeSettings` (import) | 1,136 (76%) | 1 | 100% | 583 |
| `orchestrator/src/orchestrator/verify_plan.py::VerifyPlan` | 558 (47%) | 2 | 49% | 305 |
| `escalation/src/escalation/models.py::Escalation` | 511 (44%) | 2 | 25% | 462 |
| `orchestrator/src/orchestrator/merge_lane/dispatch_ports.py::DispatchCustody` | 336 (36%) | 3 | 4% | 323 |
| `orchestrator/src/orchestrator/config.py::EarlyStartConfig` | 502 (38%) | 2 | 7% | 230 |
| `orchestrator/src/orchestrator/merge_lane/types.py::TerminalOutcomeRecord` | 333 (33%) | 3 | 93% | 290 |

Test counts are of the 2,096 sampled tests; pooled share is weighted by module test count. `OrchestratorConfig` is the one to watch:
the `tests/scripts` conftest makes it reach every `tests/scripts` test under R-s1 (a `TYPE_CHECKING` import and fixture-local imports),
which is why R-s1-runs halves its reach. Only the `BridgeSettings` pair and `TerminalOutcomeRecord` are reached mainly through
annotations, and they change rarely.

## 6. What the closure cannot follow

Counts over the 5,560 files of `fn/py_sources.json` (`extras.json`, `static`), unless marked as the sample.

- **Names a target does not bind.** Plain first-party imports: 0 of 49,620 fail to resolve after following 924 re-export steps.
  Through attribute chains (`mod.attr` where `attr` is not a top-level name of `mod`): 383 events in the sample; 38.5% of tests
  pooled have at least one, each keying its target file whole. This count depends on the order of the walk (a file already whole is
  not counted again); the key does not.
- **Module objects used bare** (passed or stored, not reached through an attribute): 8 top-level statements in the code base; in the
  sample, 4,566 uses in executed functions and in whole files (for example `monkeypatch.setattr(module, 'name', ...)` in a test;
  I did not break the count down by kind), in 86% of tests pooled. Keyed whole (R-s1-bareok prices ignoring them: +2.0 points).
- **Module `__getattr__`:** 3 files; 1 lookup in the sample reached one with a name it does not bind.
- **Star imports:** none in the code base.
- **Imports under `if TYPE_CHECKING:`:** 746 of 91,480 import bindings.
- **Computed lookups** (already counted by the fall-back scan, quoted from A7.5): `getattr`/`hasattr`/`setattr`/`delattr` with a
  computed name 141, 7, 20 and 1 bare sites; `__dict__` 8; `vars()` 11; `globals()` 2, `locals()` 2, `eval`/`exec` 1; computed
  `import_module`/`__import__` 9 calls in 7 files. A computed name passed to a helper (`monkeypatch.setattr(obj, name, ...)`) and
  `mock.patch('pkg.mod.attr')` strings are not counted by any scan.
- **String annotations** (`"Foo"`, and everything under `from __future__ import annotations` read at run time by
  `typing.get_type_hints`): not followed by any variant, nor by the base.
- **Definitions that call something while the module loads.** 31,207 of 119,347 defining statements do (a call in an assignment's
  value, a decorator, a class's bases or keywords, a call in a class body, a default value); 18,234 of them are decorated functions or
  classes. A called function's body ran at import, so a signature-only key misses it. The recording shows such bodies: the empty
  coverage context `''` holds the lines that ran while the worker loaded (`fn.py`'s `IMPORT_TIME_FUNCS`; for `orchestrator`, 1,164
  functions). What I did: when the closure reaches a top-level name and a function under it (the name itself, or a method of the
  class) ran at import, that function is keyed by source and its names are followed. 88% to 98% of tests get at least one such
  body outside the files they execute; 111,053 additions in all. They cost the replay rate little (0.2 points: R-s1-noimpbody) but
  carry the fall-back sites of section 3, P3. Limits: the context is the whole worker's, a superset for any one test; a function run
  at import in another process is not seen.

## 7. Readings I had to choose

Where the brief did not settle a case I took the reading that moves the key more, and priced the other where it mattered.

1. **Whole files follow every import they make**, including imports inside functions and under `TYPE_CHECKING`: the test file and
   conftests (whole by item 1), and every file made whole. Other reading: R-*-runs (+3.6 points pooled).
2. **Function-local imports of executed functions are followed** (A7.5's written rule; the measured base did not). Other reading:
   R-s1-nolocal (+3.1).
3. **A first-party module used bare keys that module whole.** Other reading: R-s1-bareok (+2.0).
4. **A name bound only inside a top-level `if`/`try`/`with`/loop** keys its file's side statements (at any depth), and that
   statement's references and imports are followed.
5. **A name its target does not bind, or a target that does not parse or is dirty in the clone, keys the target whole**, and its
   imports are followed; a module `__getattr__` is treated the same, and counted.
6. **Functions run at import are keyed by source when their top-level name is reached** (section 6). Other reading: R-s1-noimpbody.
7. **R-noann filters defining and side statements, not executed functions.** An executed function's names are all followed, its
   annotations included. R-noann also skips `TYPE_CHECKING` imports in whole files.
8. **Import steps** are counted along the shortest path; a file first entered at step 1 gets its side statements under R-s1.
9. **The fall-back flag under R:** P1 (the `fb.py` rule, a module `__getattr__` in any file the key enters) is the planning row;
   P2 and P3 are priced beside it.
10. **The key's shape is taken at the recording tree** and only checked for change at each merge verify, as the base does. A
    landing that adds a reference to a new file moves the key through the changed statement, but the new file is not followed.

## 8. Build cost of a whole-code-base definition graph

`buildcost.py`, `buildcost_noadd.py`; CPU seconds of one process (`time.process_time`), `nice -n 19`, host loaded (wall time is
quoted only once). Tree: `fn/py_sources.json`, 5,560 first-party Python files, 138 MB; it is the tree `fn/closure.py` was built
over (`306f607`), not the recording tree (`77417b`).

- **Graph.** One node per (file, top-level name bound by a defining statement, an import or a side statement), 211,056, plus one per
  file (5,560). Edges: 151,176 from a statement to a name of its file; 62,272 import edges resolved to the defining (file, name) or,
  for a module object or a name not bound, to the target's file node; 211,056 from each file node to its names. 216,552 strongly
  connected components; 25 larger than one; the largest has 15 definitions, all in one file. Cross-file cycles do not appear at
  this grain, because function bodies are cut.
- **Hash.** Per component in reverse topological order: SHA-1 over the members' own hashes and the successors' hashes, one hash per
  definition covering everything it reaches.
- **Cold, one process:** parse and model every file 143.9 s; resolve imports and build edges 15.9 s; components and hashes 2.4 s;
  **162.2 CPU seconds** (235 s wall). Parsing dominates: my model parses each file twice (once for the import-surface form) and walks it
  several times. A production version that reuses one parse would be cheaper. I did not measure that.
- **Update after one landing:** 220 of the 238 merge verifies changed Python files, a median of 7 (maximum 1,408). For three median
  landings that add or remove no file: re-parse the 7 files 0.5 to 1.0 s; rebuild the edges of those files and of the 254 to 916
  files with an edge into them 1.7 to 4.1 s; components and hashes, in full, 2.5 to 2.6 s; **5.1 to 7.8 CPU seconds in all**.
  The definitions whose hash moved were 51, 1,056 and 8,140. For three median landings that each add a file, I rebuild every
  edge, which is the cautious choice: **21.0 to 21.3 CPU seconds**. A smarter update would resolve again only the imports that name
  the added module. The component pass is recomputed in full each time; an incremental one would take most of its 2.5 s off.
- For scale, the simulation's own per-test closure walk (no graph, nine variants) ran 306 CPU seconds for 304 `orchestrator` tests,
  about 0.1 s per test per variant.

## 9. What I could not measure

- Test time: every figure is a count of tests.
- The real loaded set per test file (the two stand-ins, as before), so the planning figures are a range.
- Fall-back rows other than the three process-wide ones and the ones R builds in (re-exports, unresolved names, bare modules, star
  imports): `global_assigned_in_function`, `memoised_function`, `cross_module_mutation`, `patched_by_string`, metaclasses.
- Import-time execution per test file: the empty context is the worker's.
- Strings that name code (`mock.patch('a.b.c')`, `get_type_hints` on string annotations).
- The incremental build with a smarter update than "dependents' edges plus a full component pass".
- The pass-1 run (`pass1/`) had a bug in R-noann (it still followed `TYPE_CHECKING` imports in whole files) and no -runs variants;
  every figure above is from pass 2 (`results/`). R-s1 and the base are identical in both passes.

## 10. Re-derivation

`check.py` recomputes the headline figures straight from the saved matrices (`inv/*.npz`, `fallback/flags.npz`), with the weights
read from `fn/results.json` rather than `fn/tables.py`, and compares them with `pooled.json`; every row matches to 1e-9
(`check.out.txt`): base 87.74 / 78.68; WIDE 84.50 / 71.69; R-s1 79.77 / 66.97; R-s1 planning 70.26 to 75.65 (orch 50.47 to 61.16);
R-s1-runs 83.36, planning 73.42 to 78.70; R-noann-runs 83.90, planning 73.98 to 79.13. The build cost figures come from
`buildcost.json` and `buildcost_noadd.json`.

## Paths

All under `<scratch>/closure2/`:
- `fnlib.py` (loads `fn/fn.py` read-only), `defgraph.py` (file model, references, annotation kinds, import resolution),
  `price.py <module>` (all designs for one module → `results/<module>.json`, `inv/<module>.npz`), `pool.py` (→ `pooled.json`),
  `extras.py` (base with import-time sites; static counts → `extras.json`), `buildcost.py` / `buildcost_noadd.py`
  (→ `buildcost.json`, `buildcost_noadd.json`), `trace.py` (prints the path by which a test reaches a definition), `check.py`
  (→ `check.out.txt`), `logs_*.log`, `run_price.out`, `pass1/` (superseded first run).
- Re-run: `cd` there, then `GIT_OPTIONAL_LOCKS=0 PYTHONDONTWRITEBYTECODE=1 nice -n 19 <main-checkout>/.venv/bin/python -B
  price.py <module>` for each of the nine modules, then `pool.py`, `extras.py`, `check.py`; `buildcost.py`, `buildcost_noadd.py`.
