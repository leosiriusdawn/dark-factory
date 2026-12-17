<!-- Third full critic, 2026-12-08, on draft 6 of A7 (cache plan) and draft 7 of section 14 (schedule plan). The seat could not write files; the lead saved this from its reply. Code was read at main 0f475f0313. "Mine" marks a figure the critic computed itself; none is reviewed. -->

# Critic findings on draft 6 of A7 and draft 7 of section 14

## 1. Must fix before the owner rules

**1. The price put to Leo for "record in the ordinary run or a separate pass" is not a fair comparison and omits the peaks.**
- Where: A7.11 price table, "The separate daily pass it replaces | at least 7 to 12 CPU-hours"; A7.4, "at least 26% more on a traced test that starts children" and "12% of every test leg".
- Evidence:
  - The 7 to 12 figure is draft 5's rule: "times 1.5 to 2.4 for recording a file alone … plus 3 CPU-hours of process starts". That is the retired line tracer in one process per file. With the new tracer and load records, a daily pass costs (2.3 to 3.3) × (1.16 + 0.26 × 0.38) = 2.9 to 4.2 CPU-hours for every test, or 2.0 to 2.8 for the 68% whose inputs changed in a day (mine, from the strict-rule 32%).
  - `tracing-pilot-result.md` Q2: every arm ran with "recording on", and the summary says "1.26 times plain recording". The draft adds 26 points to an unobserved base.
  - `observe-at-verify-pilot.md` arm D ran the access observer for every test. No arm measured it installed but idle, and load-time and fixture work need it installed all session. If idle cost is not zero, `log` is up to 16 + 26 × 0.38 × 0.4 = 20% of every test leg, not 12% (mine).
  - Peaks are absent. The first observed verify observes every test in full: at least 26% on a full run. A conftest is keyed by object id (A7.5 item 1), and `orchestrator/tests/conftest.py` changed in 9 first-parent commits between 2026-12-01 and 12-08 (`fused-memory` 6). So about once a day every `orchestrator` test (44% of test time) is observed in full at one verify. Every rule-version change does the same for all tests.
- Fix: price the alternative with the new tracer; add rows for the first verify and for a conftest or rule-version change; state the two assumptions as unmeasured; give the merge-path cost in minutes per dispatcher-run verify.

**2. The ratchet is a protective restriction with no price, and three of its stated properties are false.**
- Where: A7.5 "Prevention", "The test fails for a site with no entry, and for an entry whose site is gone"; "at every merge verify"; "must name the task that authorised it".
- Evidence (my AST scan; rule: functions in tracked `.py` files holding a bare `getattr`/`hasattr`/`setattr`/`delattr` with a non-literal name, `.__dict__`, `vars()`, `globals`/`locals`/`eval`/`exec`, a computed `import_module`/`__import__`, or a module `__getattr__`):
  - The baseline is about 790 functions, 622 of them in test files. The draft says "the sample's tests reach 151" and "not counted".
  - From `bf2e28f05a` (2026-12-01) to head: 87 sites added (72 in tests), 18 removed, over 377 merges. That is about 13 guard failures a day.
  - Schedule plan L6: guard files are not forced, except "the 22 files of `tests/repo_guards`, which no task verify runs". In `orchestrator/tests` the guard is left out at most verifies once the schedule is on, and a new site shows up to seven moves later as a red main. In `tests/repo_guards` every author meets it only at the merge.
  - INV-12 requires "owner a live task … not `done`". The authorising task is done when it merges, so every later entry has a dead owner.
  - The precedent, `orchestrator/tests/merge_lane_ratchet_raises/`, holds 349 authorised raises.
- Fix: scope the guard to sites that can widen more than their own test (source, conftests, shared helpers: 168 by my count), or to sites above a reach threshold in the report. Make each entry debt with a live owner or a ratification row. Choose the directory and say what an author sees. Put the rate in written-in item 1.

**3. The headline rate rests on β2, which cannot be built as described; β4 contradicts another plan; an option is not offered.**
- Where: A7.16 β2, "name the attributes they read: … the per-role model and backend of every role field, the two deprecated scalars"; A7.19 G6, "least of all β4 and β7"; A7.1, "76% to 80%".
- Evidence:
  - `config.py::OrchestratorConfig._honor_deprecated_simple_task_scalars` docstring: it reads `self.__dict__` because "a normal `self.simple_task_...` read would itself fire pydantic's deprecated-field access warning on every single config construction". Naming the attribute restores the warning.
  - `::_validate_models_in_allowlist` loops over `type(self.models).model_fields`, with a comment on why. Naming every role hard-codes the list, and a new role is then silently unvalidated. `fallback-burndown-pricing.md` §2: this site "alone keeps every `orchestrator` test on the widest key".
  - `merge_lane/__init__.py` is lazy by contract ("so importing any one submodule never drags in the worker", `plans/merge-lane-quality-prd.md` ζ1 and ζ2, pinned by `test_merge_lane_package.py`). The obstacle is that contract, not an import cycle.
  - β3 and β6 unroll a table (`_LIFECYCLE_KEYS` is used at six sites; `Plan.to_json`, rank 13, keeps the lookup) or a `fields(self)` loop: duplication against heuristic 11, or lost coverage.
  - β7 is fixable: its `getattr` re-reads a value `inspect.getmembers` already returned.
  - The fall-back is syntactic. `model_dump()`, `dataclasses.asdict`, `operator.attrgetter` and `obj.__getattribute__(name)` are in no row, so a site can be removed without anything becoming more sound.
- Fix: per site, write the permitted fix and its acceptance ("still covers every field, pinned by a test"). Offer Leo the unpriced third option: tool rules for lookups on `self` and constant names, with code changes only for the allowlist validator, β0, β1 and β7, and a rule that reads β4's literal table. Say that if β2 stops, `orchestrator` stays at 100% on the widest key and 22.5% to 49.6%.

**4. "Observation never turns a verdict red" routes observer defects into the flake ledger, flake-debt tasks and a level-2 escalation, with no back-off.**
- Where: A7.4, "the verdict takes that outcome as it does for any flake today"; "The cost falls only on failures"; I25; row 38.
- Evidence:
  - `flake_recorder.py::_bump_suppression_streak_and_maybe_escalate` files "a born-at-L2 storm escalation" at every fifth suppression. The counter resets only at the threshold.
  - `::record_call_site_observations` writes `flake_occurrence` rows and due items, from which the flake-debt drain files tasks against the test.
  - Nothing stops a test listed under "fails only under observation" from being observed in full at its next run. Row 38's ptrace test fails at every observation.
  - `verify.py::confirm_isolated_rerun_verdict` attempts no re-run for `other_leg_failed`, `leg_without_verdict:*` or `no_recoverable_node_ids`, so I25 does not hold there.
- Fix: record such a rescue under its own flag, outside the storm counter and the debt list. A listed test runs unobserved and stores no pass until its task closes. Reword I25 to what holds.

**5. The unobserved re-run of a broken leg is a free retry for every worker death, and a leg that keeps breaking never converges.**
- Where: A7.4, "is run once more with observation off before the verdict is used"; A7.11 item 4, "So the observer cannot block a merge by itself".
- Evidence:
  - Observation is on at every dispatcher-run verify, so the rule applies to deaths the observer did not cause.
  - The comment above `test_command` in `dark-factory-orchestrator.yaml` says pytest-timeout's thread method `os._exit()`s the worker, so an intermittent hang or deadlock is a worker death. Today that is red (`verify.py::_unmeasured_session_reason`, `session_truncated`).
  - The observer "writes what it saw when the session ends". A killed session leaves no recordings, so the next verify observes everything in full again and pays double again.
- Fix: say in item 4 that every worker death on a dispatcher-run verify gets one retry. Write observations between tests (I15 allows it). After N truncated observed legs of a module, switch observation off for that module until its task closes.

**6. The per-run comparison has no false-alarm price, and two of its rules cannot hold.**
- Where: A7.4, "The mark is lifted when a later run, observed in full, has inputs equal to the merged list"; "That fix is not measured"; I11; I22; A7.11 item 3.
- Evidence:
  - Pilot, "Across runs": 0 to 7 of 200 tests differ per pair of runs (`orchestrator` 5 and 7). Memoised functions and timing are not absorbed.
  - Under `log` about 137,000 tests run per dispatcher verify. If 0.1% of unchanged tests differ, that is about 80 marks a verify and 1,000 a day (mine).
  - The live-thread fix adds a server thread's functions to every later test of the worker, whether or not the test can see the fixture. That creates differences. The pilot's five misses were a session fixture's server thread.
  - Once a marked test's code changes, the merged list holds functions that no longer exist, so equality can never be observed and the mark never lifts.
  - A merged list is neither "observed in that run" nor "unchanged since the run that observed it", so I11 forbids a marked test from storing a pass. Whether a marked test replays is not said.
  - The sample reaches a given unchanged test about once in 14 × 8 / 0.3 dispatches, roughly eleven days. It is an estimator, not a net.
- Fix: build memoised-function charging with the load records, before `log`. Charge a fixture-started thread to the fixture. Lift on N full observations that add nothing, and start a fresh list on a key move. Say what a marked test may store and replay. Name the row's site.

**7. Load records: no rule for two records of one file content, "one verify wide" is not true, and a package's record dies at every redeploy.**
- Where: A7.4, "it uses the newest record for that path"; "The exposure is one verify wide"; "by the toolchain identity for a third-party package"; A7.11 item 5.
- Evidence:
  - Work done once per process lands in whichever module ran first. The pilot fixed this for libraries only. First-party cached load-time work has the same shape (`_config_default_scan.py` loading the config, 2,837 tests), and a module imported or reloaded inside a test is recorded under that test's patched environment. "Newest" then replaces a fuller record with a thinner one.
  - The window lasts until the next dispatcher-run verify whose sessions load the module: 63% to 79% of verifies are remote, and the schedule may leave out every importer.
  - `toolchain.py::ToolchainFingerprint` holds `orchestrator_code`, so every package record is orphaned at a redeploy. `needs_recording` excludes that field; the record's key does not.
- Fix: merge records of one content, never replace. Key a package's record without the orchestrator's code. State the window as it is. Build the in-session check now: deselection already happens after collection (`df_verify_cache_plugin.py::_ReplayPlugin.pytest_collection_modifyitems`). Add an index from record to passes to the contract.

**8. The closure rule contradicts itself, and item 0's price is the most favourable one.**
- Where: A7.5 rule, "for a deeper file only when a reached name is bound inside one"; "Readings adopted", "Side statements of every file the closure enters … Adopted"; "each node carries one hash that covers everything it reaches"; A7.11 item 0, "it costs about one point".
- Evidence:
  - The first sentence is the report's R-s1, the second R-s2. The bold 83.4% row is R-s1-runs; R-s2-runs was not priced.
  - "First import step" depends on the test, so one hash per definition (report §8) can serve only a context-free rule.
  - Key item 5 (side statements over a load closure of 572 files, median, against 209) is unpriced and missing from item 0.
  - Against the key Leo ratified and saw priced, the closure costs 4.3 points pooled and 11 for `orchestrator`. As the code stands it is 46.8% to 67.6% against 59.1% to 74.5%.
- Fix: one rule (R-s2, with whole-file import edges fixed per file and executed functions as entry points). Mark the row "not priced in this exact form". Give item 0 all three comparisons and the build cost.

**9. The widest key, redefined over the load closure, is not sound for a computed import or a module `__getattr__`.**
- Where: A7.5, "The widest key is: the import surface of every first-party Python file of the test's load closure"; "Why it is sound".
- Evidence: the load closure sees a lazily loaded module only when this test is the first in the worker to load it. `merge_lane/__init__.py`'s `__getattr__` and `_spawn_seam_guard.py::_resolve` return modules another test may have loaded. The adopted reading does not follow the type-checking block. A test that takes `MergeLane` as a mock spec and runs none of its methods has nothing of `worker.py` in its key. Draft 5's set (everything the recorder's process loaded) was sound; it is the low end of every range.
- Fix: the observer records what `import_module` and `__import__` returned during a test observed in full, loaded already or not, and keys those files. Otherwise say the sound grain is the worker's loaded set and plan on the low ends.

**10. INV-8 is not walked, and the graph has no stated place to run.**
- Where: A7.19 G7 (no INV-8); A7.5, "162 CPU-seconds … 5 to 8 … and 21 when the landing adds a file"; A7.14 `async def graph`.
- Evidence:
  - INV-8 asks for the worst-case time each coroutine holds the loop thread. Today's keying offloads AST work with `asyncio.to_thread` (`verify_cache/per_test.py`), which still shares the interpreter lock.
  - 208 of 608 first-parent commits since 2026-12-01 add a `.py` file (mine), so the 21-second case is one landing in three.
  - A cold build follows every redeploy unless per-file parts persist (open question 15).
  - The mode table's task-verify row keys with the new graph on every task verify, with no consumer before τ.
- Fix: walk INV-8. Build in a subprocess or lane command with persisted parts. Say what a verify does when the graph is not ready or fails (run everything, counted, with an alarm). Key nothing at task verifies until τ, or price it.

**11. The pass marks no longer fit their producers, and the marks he pre-authorised have changed without A7.11 saying so.**
- Where: A7.9 marks 1, 2 and 4; A7.11 "Ruled on 2026-12-08", "switched on by a check against the pass marks of A7.9"; A7.8, "in a trailing window of 300 landings".
- Evidence:
  - A would-replay needs a run reason. With `log` independent of the schedule, part of the window can have none. Mark 2 ("fewer than six") then passes on nothing, and mark 4 fails and escalates for a reason that is only "not yet".
  - Fourteen days hold about 180 dispatcher-run landings (100 at 21%), fewer than the rule's 300. A rate four times the accepted one passes mark 2 about 84% of the time (mine, Poisson).
  - Mark 1 restarts at every rule-version change, and A7.5 says of report-driven fixes "A rule changes the rule version".
  - Two marks were dropped and one reworded after he ruled. Only A7.9 says so.
  - The stop rule's denominator is undefined. If "landings" are all landings, 0.5 per 100 is 1.4 to 2.4 per 100 verifies that can replay.
- Fix: compute marks 2 and 4 over landings whose event carries run reasons, with a minimum count. Say what restarts mark 1. Define the denominator. Move the changed marks to "written in".

**12. Child tracing as measured needs a compiled preload library, which the plan does not mention.**
- Where: A7.4, "as the pilot measured it … with its own standard streams on `/dev/null`"; "The tracer holds a lock for its whole life"; A7.12, "No new third-party substrate"; κ4, "a new root module".
- Evidence: `tracing-pilot-result.md`, "The wrapper as measured": both properties come from a C shim preloaded into `strace` only (`tracer_stdio.so`, `tracer_stdio2.so`). Without it eight tests fail or hang for 120 s. Also, κ4's "probes `strace` in a merge verify's environment" is not something a task agent can do.
- Fix: name the shim as built substrate (where it is compiled, per host, where it lives without an instance path), or measure a shim-free form first. Replace the probe with a `host`-class test plus a predicate on a real dispatcher verify.

## 2. Can be fixed at decompose

1. **Evidence (blocks the commit).** `observe-at-verify/`, `recursive-closure/` and `fallback-burndown/` do not exist under `evidence-staging/`. The three reports carry home paths throughout. `REPORT.md` ties none of the new figures.
2. **ρ1 and ω2 bundle a reload with waits on evidence.** ρ1's signal (a dispatcher-run event, recordings per module, the first report, one to ten filed tasks) cannot exist when the reload runs. A7.16's own rule is "a wait on evidence is a predicate task".
3. **"Each leaf is one mechanism" is false** for κ2 (six), κ5, κ11, κ12 (six, five files), κ13 (at least eight), κ19 and ω1.
4. **κ2 must edit conftests and does not list them.** By static count the first-party files loaded above the plugin line are 155 of 161 for `dashboard`, 9 for `orchestrator`, 7 for `scripts`. Make the guard assert the observed "loaded before the observer" list; an import-order check misses transitive imports.
5. **κ15's list goes stale between authoring and merge** at about 11 new sites a day, and every in-flight branch that added a site fails after it lands. It needs a regenerate step and a plan for the burst.
6. **β0** must use attribute access and assignment. `setattr(module, …)` or passing the module makes `verify.py` (14,492 lines) whole in every `orchestrator` key. What the fixed guard adds to every key is still priced at nothing. **β4**: say "cancel with a disposition", not "its edge is dropped".
7. **κ16 removes `record-run`** while the yaml lists `verify-cache-record` until σ1. Reorder, or check the config-reader tests.
8. **Contract gaps in A7.14:**
   - a format number and a skew rule for the hand-off and return files, between the tree's plugin and the deployed dispatcher (the guard also runs the tree's source model while the key uses the deployed one);
   - totals on `PerTestTally` that do not depend on run reason;
   - how an import resolves to a file (per-suite `sys.path` roots; use the observed module-to-path pairs);
   - parent `__init__` files in the load closure;
   - how functions executed in the `graphiti` and `mem0` submodules are keyed;
   - an invariant that the closure is computed on the verified tree.
9. **Phases W and H sit behind all of phase 1** (ω1 after κ14, ω2 after ρ1). μ1 is then priced without `fused-memory` (31% of tests) and most tests whose children run `git`.
10. **The 10% alarm** fires once per site ever, never for an owned site (a blocked β4 is owned for good), and its denominator is small early.
11. **λ after a failed mark:** no retry rule, and "the window" is not defined as first or trailing. `unexplained` is "not yet" until its cause task closes.
12. **Row 36 and the one-second wait** build a test on a wall-clock threshold. The pilot's incomplete set moved from 19 to 7 between runs, so refusals will flap.
13. **Figures:**
    - the definitions table drops `AgentResult` (rank 4 by its own rule);
    - β3's lookup is over a mapping, not a tuple;
    - the 38% includes tests that open connections;
    - the one-in-fourteen sample (about a point under `log`) is not in the 12%;
    - the four measured modules cover about 47% of gate test time;
    - trace parsing at session end is in no figure.
14. **S14 rule 12's heading "A recording cannot be stale there" overclaims.** What remains is exactly a key that is too narrow. S14 G6 handles the open decision correctly.
15. **What came back from `drafts3-delta-critic-findings.md`:**
    - 15, a restriction adopted unpriced (the ratchet);
    - 18, marks that pass or fail for the wrong reason;
    - 21, the guard rewrite priced at nothing;
    - 2, interlocking decisions: if he keeps the separate pass, written-in items 3 to 6 and the mark changes lapse, and the row does not say so.
16. **Length.** These can go to the evidence folder or be cut without losing a rule:
    - A7.1's arithmetic bullets (repeated in A7.4, A7.11 and S14 "Rough size");
    - A7.3's platform-list provenance;
    - A7.4's three pilot paragraphs;
    - A7.5's rejected rows, definitions table, prices of readings and "The earlier planning figure was wrong";
    - A7.6 "What that removes";
    - A7.9 "Two marks of the earlier draft go" (after telling him in A7.11);
    - A7.10 "Considered and priced";
    - A7.19's repeated lists.
    
    I found no text that still assumes the retired pass as live.

## 3. The decisions put to Leo, checked

| Item | Can a reader rule | Price accurate | "If he objects" complete | Hidden or mis-filed |
|---|---|---|---|---|
| Ruled: pass-mark switch-on | Yes | n/a | n/a | The marks changed after he ruled (finding 11) |
| Ruled: 0.5 per 100, sixth in 300 | Yes | Denominator undefined | n/a | No |
| Ruled: alarm at 10% | Yes | n/a | n/a | "Once per site, not for owned sites" is the author's |
| 0 Closure | Yes | No: best comparison only; item 5 and build cost absent (finding 8) | Yes | No |
| 1 Ratchet and β leaves | Yes | No price (findings 2, 3) | No: third option missing | Changes a ruling, said openly |
| 2 Imports that can run | Yes | Yes (3.6) | Yes | Also applies to other whole files; say so |
| 3 Comparison and sample | Not without a volume | No (finding 6) | Partly | No |
| 4 Unobserved re-runs | First half no; second undersold | No (findings 4, 5) | Yes | Second half changes gate behaviour for all worker deaths |
| 5 Load record stands in | Yes | Window misdescribed (finding 7) | Yes | An accepted soundness gap; belongs under "still his" |
| 6 Observer start and guard | Yes | "The few" is 155 files for `dashboard` | Yes | No |
| 7 Patch by string | Yes | None given | Yes | Said openly |
| Still his 1: in-run or separate | Yes | No (finding 1) | No: items 3 to 6 and the marks also change | No |
| Still his 2: constant names | Yes | Right alone; the combination is unpriced | Partly | Any later rule restarts mark 1 |

## 4. The strongest case against the rewritten design

- **The cost is certain and the benefit is deferred.** By the drafts' own arithmetic the safe form at one request saves less than observing costs. The saving waits on the deep form and remote replay, which are the next amendment. Meanwhile this one builds a tracer, a compiled shim, a whole-code-base graph and about 55 leaves, edits production validators to suit a tool, and adds two behaviours to the gate's verdict path.
- **Recordings come from a shrinking minority of verifies.** 37% over fifteen days, 21% on the rented host's first day.
- **The price follows a choice, not a necessity.** Every test whose key moved is observed in full, including tests of files the safe form can never replay.
- **A cheaper first step exists and is not offered:** the function tracer alone at the gate (3%), the closure key and the report in `log`. That measures the key by test time and the comparison's alarm rate before the access observer, `strace` or the ratchet are built.

What the drafts understate to the owner:
- `log` is pure cost on the merge path for an unbounded number of weeks.
- A whole module is re-observed about once a day.
- The ratchet taxes about one landing in four.
- Observer defects can reach him as level-2 storms.
- The headline rate depends on one validator that cannot be changed as described.

## 5. Checked and found correct; not checked

**Correct.**
- The two mode tables are byte-identical.
- All cited task ids exist with the stated status (task store, read-only).
- `verify.py::_merge_gate_isolated_rerun` hands the cache nothing; the gate refuses a re-run on `session_truncated`.
- The plugin arms in `pytest_configure`.
- The author's conftest counts hold: I get 476, 161, 88 and 39.
- Every figure quoted from the three pricing reports and the observe pilot matches.
- A7.4's arithmetic is right as arithmetic.
- The trip count of 6 is right (Poisson mean 1.5).
- The decomposition graph is acyclic.
- The dispatcher's systemd unit has no syscall filter.
- β1, β5 and β2's depth-table site are trivially fixable.

**Not checked.**
- Ptrace in an agent sandbox or a real merge verify (no runs allowed).
- Whether a task verify selects the guard.
- The schedule plan beyond L6 and section 14's own text.
- A7.3 and A7.8's carried text.
- `fallback/fb.py` against my scan (my site counts are approximate).
- Existing retry paths for truncated sessions in the merge lane.
- Pending tasks' text.
