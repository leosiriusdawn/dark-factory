# The per-test level of the verify-result cache: design record for stage 2

**What this is.** Between 2026-12-06 and 2026-12-08 the per-test level of the verify-result cache was
investigated, redesigned, measured and reviewed five times, and Leo ruled on it on 2026-12-07 and
2026-12-08. On 2026-12-08 he ruled that it is built in two stages. Stage 1
(`plans/verify-result-cache-prd-a7-per-test.md`) observes and reports. This record is what stage 1's
capstone carries to him: everything ruled so far, where the design had got to, what was measured, what is
known to be wrong with the full drafts, and what stage 1's data is meant to settle. He asked that it be
"reassessed in the light of the things we learned from stage 1". Nothing in it is in force except where
section 1 says "ruled".

**Words used.** The *verify-result cache* lets a test, lint or type run whose inputs are unchanged stand on
an earlier pass instead of running. Its *per-test level* does this for single tests. A test's *key* is a
hash of what the test depends on at one tree; a *stored pass* says the test passed under one key; a test
*replays* when its key matches a stored pass, which means it is not run. A *recording* is the list of what
a test depends on, taken by watching it run. A *fall-back* is what the key does where it cannot follow a
lookup in the code: it widens, at worst to the *widest key*, which moves at most landings. The *schedule*
is the rotating merge-test schedule (`plans/rotating-merge-test-schedule-prd.md`), which runs only part of
the test files at each merge verify; the *bound* is its rule that no file goes more than seven landings
without a real run. The *dispatcher* is the host that runs the orchestrator; a *remote host* runs verifies
sent to it. The *offline lane* runs background commands on main after landings; the *audit* is its command
that runs every test uncached.

## 1. What Leo has ruled

Quotation marks hold his words. Everything else is the lead's record of what he approved.

### 1.1 Principles (2026-12-07)

- "We're leaving a lot of caching opportunities on the table. The tests are supposed to be deterministic
  on the state of the code under test. Where they're not, I want us to consider hard whether we should be
  testing at all, and to what depth."
- The exact source dependency of each test is knowable in principle. The key is to be narrowed toward the
  true dependency; the questions are access, development effort and runtime overhead.
- "If tests actually depend on things they shouldn't then that's a test defect that should be addressed
  in the test implementation. If tests appear to our tools to depend on things they don't then that's a
  tooling defect that should be addressed somewhere, with a tooling fix and/or a workaround in the test
  implementation to make it more legible."
- On learning that the schedule switches the cache off for merge-verify test runs: "I do not want this. I
  expected the cache and the rotating test schedule to be complementary."
- A standing rule of 2026-12-06 that bears on the tests of this work: a test must not use a wall-clock or
  CPU-time budget to decide correctness.

### 1.2 Decisions of 2026-12-07

1. Reopen the schedule plan's cache-off rule (its decision D13) for the per-test level, and amend both
   plans.
2. How deep the two compose: "safe then deep". In the safe form a replayed test never counts as a run,
   and the cache never excuses a file from its rotation turn or its bound turn. The deep form, in which a
   file whose recorded inputs are all unchanged also skips those turns under a longer bound, is a second
   step behind its own switch, decided by him once observe-only data has priced it.
3. A replayed test that later fails: "just demote". Demote that one test and count it within the
   schedule's accepted leak rate, not under the cache's own rule that two leaks in seven days switch the
   whole cache off. (The counting was changed on 2026-12-08; see 1.4.)
4. Narrow keys, ratified "with logging to record wide fall-backs, and a delayed milestone or two to
   analyse the detected leaks and fall-backs and decide on which soundness and/or narrowing patches to
   build (if any)".
5. Each test's working directory becomes its own temp directory, on every run: "LGTM".
6. Switch the old recorder off until the rebuild lands: "yes, do. No direct commits: go through the merge
   lane". Done by task 13119.
7. Retire task 11957 (which was to enforce a marker on tests that read repository state) and re-point
   task 7254 (the gate on widening the task-verify test floor) in the same step.
8. Not objected to when listed as written in: the per-test key ignores only which files the schedule
   selected; task verifies stay observe-only; the schedule's own turn-on is not held for any of this.
9. His proposal: "How about we wrap shell scripts in strace, following children, (or similar)
   systematically and do the dep tracing automatically." Adopted and piloted.

### 1.3 Decisions of 2026-12-08

Seven decisions, ruled as recommended:

1. The designs of replay on remote hosts and of the deep form are written next and brought to him with the
   first priced report. The deep form's switch stays his decision on the data.
2. A test that reads a file of the user or of another checkout is refused until fixed, one task per site;
   a closed list of platform files is ignored like the interpreter's own.
3. Per-test replay at merge verifies is switched on by a check against stated pass marks, with no further
   decision from him unless a mark fails.
4. The per-test setting is its own switch and does not need the cache's merge mode to be on.
5. Everything is built before the first priced report, switched off. (Superseded the same day by the
   staging ruling; see 1.4.)
6. Every test run gets an empty home directory and a masked git configuration.
7. The amendments are committed direct to main.

And, the same day:

- Wrong replays are counted separately from the schedule's leaks: "accepted wrong replay rate 0.5/100".
- On dropping the ban on replay in a train's verify, the solo re-verify and the gate re-verify: "LGTM".
- On recording: "Why do we have a distinct recording pass? If a test has changed then it needs to be
  re-run. If it needs to be re-run then its deps might have changed. How expensive is the dependency
  recording? What happens if we run it every time we rerun a test because of a cache miss?"
- On the alarm for one place that widens a module's keys: "I think that the correct threshold is more
  like 10% at the most (not 50%), I'm considering that perhaps the widest key list should be on a
  burndown ratchet or similar so that wide tests stop being the norm and stop burning so much test CPU
  once the cache is running."
- On the key: "I'm thinking that the key should cover the recursive closure of the names? I'm sure that
  there should be a reasonably efficient way of acquiring that once for the entire code base in one go
  and then querying it for each name."
- Not objected to: one leak is one episode (the failing checks one landing caused), however many tests;
  the defect report joins the quality-findings contract as an instrument, with two departures; the opt-out
  marker names an owner, and a test demoted three times is given it by a filed task; demotions are kept
  in their own store; the amendment is a file of its own with its evidence committed as a record.
- **The staging ruling** (2026-12-08, late): "stage it (Write it, /reflect, hand off the decompose).
  Capstone of stage 1 = milestone to design stage 2. Record all the decisions we've made so far and the
  direction that our design has taken us so far in the capstone to be reassessed in the light of the
  things we learned from stage 1."

### 1.4 What was reversed, and why

- **One leak count became two.** On 2026-12-07 he ruled that a wrong replay counts within the schedule's
  accepted leak rate. Review showed what that meant: ruled sentences of the schedule plan's stop rule would
  change, and a defect in a cache key could switch the schedule off. On 2026-12-08 he ruled the two are
  counted apart, with 0.5 per 100 landings accepted for wrong replays on top of the schedule's 1.0. The
  schedule plan's stop rule is then untouched.
- **The rotation-turn clause.** His safe form says the cache never excuses a file from its rotation turn
  or its bound turn. One revision dropped the rotation-turn half, pricing it at "an eighth of the replay".
  A reviewer showed the clause costs about nothing (a real run on a file's rotation turn takes the place
  of the run the bound would force, one dispatch in eight either way) and that dropping it changed his
  ratified wording. It was restored. This was the drafts' reversal, not his.
- **"Everything is built before the first report"** was his ruling on the lead's recommendation. After
  the fifth review the lead reversed that recommendation and he ruled staging.
- **Fall-back patches "decided at the milestones"** (2026-12-07) and his later suggestion of a burn-down
  ratchet (2026-12-08) pull in different directions. Neither is settled; see position 3 below.
- **Tests that run a repository shell script "stay uncached at first"** (not objected to on 2026-12-07)
  was overtaken by his own proposal to trace children.

### 1.5 Decisions of 2026-12-10 and 2026-12-12

- **The cache audit is off** (2026-12-10). His words: "I got rid of the main tip sweep because it uses a
  lot of CPU and CPU is scarce. The audit is reintroducing a similar amount of CPU load that the main tip
  sweep took." And then: "Is the audit hot reloadable? If so, turn it off and pre-authorise turning it on,
  or set milestones pre-authorised to turn it on, for the stage 1 observation requirement." What was done
  with it: the audit was switched off at once. The lead then found that stage 1's observation did not need
  the audit at all, made the observed pass a command of its own, at most one pass a day, and left the audit
  off. He was told so on 2026-12-10 and again on 2026-12-12 and did not object; he has not ruled on it in
  words. Plan section A7.21; section 8 below.
- **One pass in seven runs plain** (2026-12-12). With the audit off, the cost of observing and the rotating
  schedule's replay timing had no plain full-suite baseline. He was given three options: one daily observed
  pass in seven runs plain; drop the timing mark from the schedule's turn-on check; leave it. His words:
  "One daily observed pass in seven runs plain". Plan section A7.22.

## 2. The direction the design has taken

Each position is marked **ruled** (section 1), **proposed by Leo and adopted**, **the lead's
recommendation**, or **open**.

1. **Where a test is recorded: in its ordinary run at the merge gate, or in a pass of its own.** *Open.*
   He proposed the first. Its price was put to him and then found unfair by the last review. Corrected:
   - *In the ordinary run:* about 3% of CPU on every test that runs, 13 points more on each test that
     needs a recording, and at least 26% more on a recorded test that starts child processes (measured
     against a run with the old recorder on; against an unobserved run, between 26% and about 62%). By arithmetic that is
     about 3 to 4 points of a full run's test-seconds at each merge verify the dispatcher runs, against a
     saving from the safe form of 1 to 3 points. Not in that figure: the first observed verify, where
     every test is recorded; a change to a module's `conftest.py`, which re-records the whole module
     (about once a day for `orchestrator`); and what the file-access observer costs while installed but
     idle, which nobody measured.
   - *In a pass of its own, with the new tracer:* 2.9 to 4.2 CPU-hours a day for every test, or 2.0 to 2.8
     for the tests whose inputs changed that day, none of it on the merge path (the reviewer's own
     figures). The earlier "7 to 12 CPU-hours" was for the retired line tracer.
   - Stage 1 takes a third course for now: it observes inside the audit pass, which is where the plan
     first put it, and measures the real cost there.
2. **The key covers the full recursive closure of the names a test's executed code refers to,** computed
   on one graph of the whole code base. *Proposed by Leo and adopted.* It costs 4.3 points of key
   stability against a one-step key, and 11 for `orchestrator`; it is bought for soundness.
3. **Fall-backs: an alarm at 10%, and a burn-down ratchet.** The threshold is *ruled*. The ratchet is
   *proposed by Leo ("I'm considering") and the lead's recommendation*, and *open*: as drafted it would
   fail about thirteen times a day and was not priced. Stage 1 counts how often fall-back places are
   added.
4. **Safe form first, deep form second.** *Ruled.*
5. **Wrong replays are counted apart from the schedule's leaks, at 0.5 per 100 landings.** *Ruled.* The
   drafts turn it into "per-test replay switches itself off at the sixth wrong-replay episode in a
   trailing 300 landings". What a "landing" is in that count is not defined.
6. **No ban on replay in a train's verify, the solo re-verify or the gate re-verify.** *Ruled.*
7. **Switch-on by a check against pass marks, without a further decision.** *Ruled*, on a set of marks
   that the drafts have since changed without saying so in the list put to him.
8. **The per-test setting is its own switch.** *Ruled.*
9. **A test that reads the user's files is refused until fixed.** *Ruled.*
10. **Remote hosts and the deep form are designed together, and brought with the first priced report.**
    *Ruled.* **Verifies the dispatcher runs come first:** *the lead's recommendation.* Only 37% of merge
    verifies ran on the dispatcher over fifteen days, and 21% on the first day of a rented verify host, so
    the safe form alone reaches a shrinking minority.
11. **A wrong replay demotes the one test.** *Ruled.* The drafts add a store for demotions, a probe that
    finds the cause mechanically, and rules by which a test returns: *the lead's recommendation*.
12. **Child processes are traced with `strace`.** *Proposed by Leo and adopted;* piloted. In stage 1.
13. **A temp working directory per test; an empty home directory and a masked git configuration.**
    *Ruled.* In stage 1.
14. **A refusal is a defect with an owner,** listed by site and filed as a task. *Ruled in principle
    (1.1); the report's form is the lead's recommendation.* In stage 1.
15. **Work done once per process is charged to what did it:** a module's loading to the module, a wider
    fixture's to the fixture. *The lead's recommendation,* measured (5.2% of tests blocked against 87.9%).
    Recorded in stage 1; the rules that would make a key depend on it are *open*.
16. **Every run compares what a test did with its recording** ("same key, different inputs"), in place of
    a second recording in reversed order. *The lead's recommendation; open:* no false-alarm price.
17. **Observing must never turn a verdict red,** by re-running unobserved. *The lead's recommendation;
    open:* as drafted it feeds the flake ledger and gives every worker death a free retry.
18. **A pass is admitted per test, and the per-test key ignores only the schedule's selection.** *The
    lead's recommendation; the second half not objected to.*
19. **The task role stays observe-only** until a decision task. *Not objected to.*
20. **Out of a test file and its conftests, only imports that can run for the test are followed.** *The
    lead's recommendation,* worth 3.6 points.
21. **A tool rule that reads names taken from constants as literals.** *Open;* offered, priced alone.
22. **The largest fall-back places are fixed in the code by named tasks.** *The lead's recommendation;*
    five are in stage 1. The others are *open*, for these reasons:
    - `config.py::OrchestratorConfig._validate_models_in_allowlist` loops over a model's fields on purpose,
      so that a new role is validated. Naming each role would lose that. It alone keeps every
      `orchestrator` test on the widest key.
    - `config.py::OrchestratorConfig._honor_deprecated_simple_task_scalars` reads `__dict__` on purpose, to
      avoid a deprecation warning. The constants rule of position 21 would cover it.
    - `artifacts.py::PlanLifecycle` (two methods) and `token_pricing.py::TokenUsage.__post_init__` read
      their fields through a table or a loop. Naming each field copies the table.
    - `merge_lane/__init__.py` is lazy by the merge-lane quality plan's contract, pinned by a test. It
      needs a rule that reads its literal table as imports.

## 3. What has been measured

Each line gives the figure, its rule, and the report under `plans/verify-result-cache-prd.evidence/`. Counts
of tests are not test time unless said. "Sampled" means 2,096 tests of nine modules with per-test line
coverage, over the 238 merge verifies of seven days, pooled by each module's test count, a pass assumed
stored at the previous merge verify.

**The recorder as built** (`investigation/`, `REPORT.md`).
- It recorded one module, 385 tests, and refused every other whole (87,310 refusal lines in one run).
- 65% to 100% of a module's sampled tests had no refused access of their own (samples of 28 to 421; the
  investigation's table has a 421-test sample, though its own sentence says 348).
- Against a kernel trace of 3,827 recordable tests the in-test observer missed one repository path.
- Share of test time avoided, optimistic model: the module level alone 15%, the per-test key as built
  19%, a key of each test's own files 50%. The model read about two and a half times high where checked.
- Tests that start a subprocess or open a connection: 8% of tests, 38% of test time.
- On 217 judged real failures of ten days, no key missed with directory listings keyed as built; with
  listings removed, 12 to 54 misses by key, at least two real (`leak-measurement/`).

**Children** (`tracing-pilot/`, `working-directory-pilot/`).
- 656 tests of `scripts` that start a child: no outcome changed under `strace`; CPU at least 1.26 times
  the same run without it, where both runs had the old recorder on and the tracer's own CPU is not
  counted; 2,663 of 2,664 children wrapped.
- 19 of 656 tests had a child whose trace was not final when the test ended; 6 still had one after a
  wait of up to five seconds. Which tests they are moved between two runs.
- The wrapper needs a small compiled shim preloaded into `strace`; without it 8 tests hang or fail.
- Recordable on that sample: 45% with empty probes ignored; about 66% with git's configuration masked;
  about 69% with nine reads of the production checkout fixed; at most 86%.
- With the working directory moved, all 2,711 `orchestrator` tests that start a subprocess passed, and
  61% of them no longer had a subprocess or connection refusal.

**Observing** (`observe-at-verify/`).
- CPU against an unobserved run, user plus system over 10 rounds on four modules at three workers: the
  function tracer 1.03; with the access observer 1.16; the recorder as built 2.42. No outcome changed.
- In 200 random tests per module the function tracer missed nothing the line tracer saw; over all tests
  it missed 5 of 3,696 in one module, a server thread started by an earlier test.
- Tests blocked by a refused load-time access, outside `fused-memory`: 5.2% charged to the module, 87.9%
  under the rule that one refusal blocks the process. With `fused-memory`: 17.4% to 34.3%.
- Between two separate runs, 0 to 7 of 200 sampled tests per module executed different functions.

**The key** (`recursive-closure/`, `key-rule/`). Sampled; share of tests whose key does not move at a merge
verify, pooled and for `orchestrator`, with no test on the widest key.
- Every imported module by import surface: 60.7% and 48.8%. (The closure stops growing at three to six
  import steps for 94% of tests.)
- Executed functions and one import step: 87.7% and 78.7%. Two steps, second step whole: 84.5%, 71.7%.
- The full closure, every import of a whole file followed: 79.8% and 67.0%. Only imports that can run:
  83.4% and 67.7%.
- The graph: 5,560 files, 211,056 definitions; 162 CPU-seconds cold, 5 to 8 after a typical landing, 21
  when one adds a file. `OrchestratorConfig` is reached by 38% of tests and changed at 13 of 238 verifies.

**Fall-backs** (`fallback-burndown/`, `fallbacks/`). Sampled; ranges are two stand-ins for the files a
test's process loads.
- As the code stands, 72.3% of tests are on the widest key (every `orchestrator` and `fused-memory` test)
  and 46.8% to 67.6% of keys hold. For the one-step key: 52.0% and 59.1% to 74.5%.
- Largest places fixed first: 5 leave 47.7% on the widest key (58.3% to 72.4% hold); 10 leave 16.6%
  (76.0% to 79.6%); 20 leave 12.7% (77.6% to 80.4%); all 151 leave none (83.4%).
- A rule for lookups on `self`: 71.5% still on the widest key. A rule for names from constants: 43.6%,
  and 63.5% to 74.6% hold; `orchestrator` unchanged.

**Other.**
- A recording usable only while every listed input is unchanged: the share of tests that replay falls
  from 87.9% to 32% with one recording a day, 49% every eight hours, 60% every four, 68% hourly
  (`strict-rule/`).
- Merge verifies by host, 2026-11-23 to 2026-12-07: 192 of 524 on the dispatcher (37%); 6 of 29 on the
  rented host's first day (21%).
- Arithmetic from the schedule plan's evidence, assuming half of the eligible test-seconds replay: at one
  request per verify the schedule runs about 19% of test-seconds, 18% with the safe form (no lower than
  16%), 12% with the deep form; in batches of eight 38%, 28% and 22%. Not a backtest.
- The last reviewer's own counts, not reviewed: about 790 functions hold a fall-back place, 622 of them in
  test files; 87 added and 18 removed over 377 landings; `orchestrator`'s `conftest.py` changed in 9
  commits in eight days; 208 of 608 commits add a Python file.

## 4. The open defects stage 2 must answer

From the fifth review, of the full drafts (`stage2-drafts/drafts6-critic-findings.md`). "A" numbers are its
twelve findings that had to be fixed before a ruling; "B" numbers its sixteen that could wait for
decompose.

**The price and the plan to pay it.**
- A1. The price table for position 1 compared against a separate pass priced on the retired tracer, added
  the child-tracing cost to the wrong base, and left out the peaks.
- A10. Where the graph is built was not said. A landing in three adds a file (the 21-second case); a cold
  build follows every redeploy; the orchestrator's loop-thread rule (design invariant INV-8) was not
  walked; and task verifies would key with the graph with no consumer.
- A12. Child tracing as measured needs the compiled shim; the plan did not mention it.

**Fall-backs.**
- A2. The ratchet is a restriction with no price: about 790 places, 13 new a day; its guard would not run
  where authors meet it; an entry's "owner" task is done as soon as it merges.
- A3. The headline "76% to 80% once ten places are fixed" rests on a validator that cannot be changed as
  described (position 22), and a fix can remove a place without anything becoming more sound.
- A9. The widest key, redefined over a test's own imports, misses modules reached by a computed import or
  a module `__getattr__` that another test loaded. The sound set is everything the worker loaded, which is
  the low end of every range.

**Observation at the gate.**
- A4. A test rescued by an unobserved re-run would be written to the flake ledger and flake debt, and
  every fifth rescue escalates to him. The re-run is also not attempted in three cases the rule claimed.
- A5. Re-running a broken session unobserved gives every worker death a free retry, and a leg that keeps
  breaking never converges because its observations are lost each time.
- A6. The per-run comparison could raise about a thousand marks a day; its mark can never lift once the
  test's code changes; a marked test could store no pass by the drafts' own invariant; the one-in-fourteen
  sample reaches a given test about once in eleven days.
- A7. A module's load record: no rule for two records of one content; the "one verify" window is really
  "until the next dispatcher-run verify that loads the module"; a package's record is orphaned at every
  redeploy.

**The key and the marks.**
- A8. The closure rule contradicted itself on which side statements are keyed, one hash per definition
  cannot serve a rule that depends on the test, and the price given was the most favourable variant.
- A11. The pass marks no longer fit their producers: two can pass on no data, fourteen days hold fewer
  landings than the rule's window of 300, one restarts at every rule change, and three were changed after
  he ruled on them.

**For decompose (B).**
- *Evidence and delivery.* B1: the three new reports were not in the evidence folder and carry local
  paths. B2: two reload steps were bundled with waits on evidence. B7: the recorder's code was removed
  before its lane entry. B9: the test-environment changes sat behind everything else, so the first report
  would have been priced without `fused-memory`.
- *Leaves.* B3: several leaves were six or eight mechanisms. B4: one leaf had to edit conftests and did
  not list them; 155 of 161 first-party files load before the observer for `dashboard`. B5: the ratchet's
  list goes stale between authoring and merge. B6: the spawn-seam guard must be fixed with attribute
  access and assignment, never `setattr` on the module, and what it then adds to every key is unpriced.
- *Contract.* B8: no format number or version-skew rule between the tree's plugin and the deployed
  dispatcher; no totals independent of run reason; how an import resolves to a file; parent `__init__`
  files; functions executed inside the submodules; an invariant that the closure is computed on the
  verified tree.
- *Rules.* B10: the 10% alarm fired once per place ever and never for an owned place. B11: no retry rule
  after a failed pass mark. B12: a boundary test built on a one-second wait, against the rule of 1.1.
- *Figures and wording.* B13: six figures slightly wrong or missing (one definition left out of a table;
  the four measured modules are about 47% of gate test time; trace parsing is in no figure). B14: "a
  recording cannot be stale" overclaims. B15: four earlier findings that came back. B16: length.

**The reviewer's strongest case against the full design.** The cost is certain and the benefit deferred:
at one request per verify the safe form saves less than observing costs, and the saving waits on the deep
form and remote hosts. Recordings come from a shrinking minority of verifies. A cheaper first step
existed. Stage 1 is that step, taken further off the merge path.

## 5. What stage 1's data is meant to answer

| Question | Stage 1's figure | The decision it bears on |
|---|---|---|
| How often would a narrow key hold at a merge verify, by test time? | keys that would not have moved, with and without fall-backs | whether per-test replay pays at all (positions 2, 4); A8 |
| How much of that falls in files the schedule would let stand on a stored result, and how much on rotation and bound turns? | the same, by run reason | the size of the safe form against the deep form (positions 4, 10) |
| How often do two runs of one test differ under one key, and in what? | same key, different inputs, between two observed passes | whether a per-run comparison is affordable, and what must be charged to fixtures, modules or memoised functions first (position 16; A6) |
| What does observing cost on real runs? | CPU of observed against unobserved audit passes | position 1; A1 |
| Do two loads of one module content do the same work? | differing load records | whether a load record can be reused (position 15; A7) |
| How many tests are blocked at load, per module, once work is charged to the module? | blocked at load | position 15; what the empty home buys |
| How many fall-back places are there, how much test time does each reach, and how fast are they added? | the widest-key table; places added and removed per landing | the ratchet's scope and price (position 3; A2); which tool rules to build (positions 21, 22; A3) |
| Which set of files makes the widest key sound, and what does each cost? | the widest key priced two ways; dynamic imports recorded | A9 |
| Is a "final trace" rule stable from run to run? | children whose trace was not final, by route | position 12; B12 |
| How many tests fail only when observed? | the third table | position 17; A4, A5 |
| What loads before the observer can see it? | the "loaded before the observer" list | whether conftests must be reordered (B4) |
| What do the two test-environment changes free? | the report before and after each switch | positions 9, 13 |

What stage 1 cannot answer: anything about a real replay (no test is skipped), the behaviour at a gate run
as against the audit's run, and remote hosts.

## 6. What a redesigner would otherwise miss

**The pass marks he pre-authorised the switch-on against** (position 7). As put to him: (1) fourteen days
in observe-only mode under one version of the key's rule, counted from the day the per-test setting and
the leak probe are both live; (2) over that window the per-test stop rule would not have tripped on
replays that would have been wrong; (3) none of those would-be wrong replays is unexplained; (4) at the
median verify, the test time a replay would save exceeds the time spent computing keys; (5) the daily
recorder's last run was complete, and every test that fails only under the recorder has an owner task;
(6) the audit's lag behind landings is at most one and a half times its baseline. The sixth draft dropped
(6) and the recorder half of (5) and reworded the rest, without listing that as a change put to him.

**"Admitted per test"** (position 18). Today a test's pass is stored only when its module's whole test run
is admitted, so one red test or one flake rescue anywhere stores nothing for the module. The drafts store
a test's pass when that test itself passed in a session that ran to completion, was not rescued by a
re-run, and is not a test already known to be failing on main.

**How noisy the audit is** (the stage-1 reviewer's own counts from the lane's records for 2026-12-01 to
2026-12-08, not reviewed). 29 of 49 audit detects were red; the median detect took 106 minutes; the
lane's confirm cleared 77 detected failures against 24 it reproduced. So a failure in a full run is more
often a flake than a real red, and a rule that reacts to "failed while observed" meets flakes first.

**What the last full-design review said the drafts understated to him.** Observe-only mode at the gate is
pure cost on the merge path for an unbounded number of weeks. A whole module is observed again about once
a day. The ratchet taxes about one landing in four. Observer defects can reach him as level-2 escalation
storms. The headline key rate depends on one validator that cannot be changed as described.

**What stage 1 wrote in without a ruling** (its section A7.11, "written in unless he objects"): observation
rides the audit's own run with an unobserved re-run of failed tests, the strict alternative priced beside
it; one observed pass a day, every test in full; the report files its own rows slowly and never files a
site twice, a third departure from the quality-findings contract; five fall-back places fixed now; no
guard, escalation or tasks for fall-back places; the tracer's shim compiled on the host; the
test-environment changes not waiting for observation.

**What cancelling a stage-1 gate releases.** A cancelled task counts as a satisfied dependency. Abandoning
either test-environment predicate releases its switch unproven. Cancelling the capstone's predicate
releases the milestone. Cancelling the milestone releases task 7254 (the gate on widening the task-verify
test floor) and tasks 12825 and 12707 (changes to the keyer as built). Task 7254 is only parked: it fires
fourteen days after the milestone is resolved unless re-pointed or cancelled with a disposition.

## 7. Where the full drafts are

`plans/verify-result-cache-prd.evidence/stage2-drafts/` holds the full draft of the cache amendment (the
sixth) and of the schedule plan's section 14 (the seventh), the pair before them, which used a separate
daily recording pass, and the reviewers' findings on both pairs. **They have known defects:** section 4 lists them. They are a starting text, not a design to build
from. The design decisions their author made without a ruling are listed in the dispositions file kept
with them (`revision5-dispositions.md`).

## 8. The audit: is it retired once the cache is stable? (added 2026-12-10)

Leo asked on 2026-12-10: "Is the audit intrinsic to the design that we're settling on? Is there any plan
for retiring it once we've stabilized the cache?" He then ruled it off, with only what stage 1's
observation needs pre-authorised (plan section A7.21). Stage 1 turned out not to need the audit: its
observed pass is its own command. So the audit is off, no plan brings it back, and stage 2 must decide
whether anything like it returns. Everything below is the lead's analysis, not a ruling.

**What it cost.** One pass is every module's whole suite, about 3.7 CPU-hours. Run on every lane pass it
came to about 5.3 passes a day in the week to 2026-12-10, with 58% of the week inside a pass.

**What it did.**

- Its stated job: re-run everything uncached, so that a wrongly replayed result shows as a red, and feed
  the kill switch. Nothing replays, so this caught nothing.
- A by-product: full-suite runs on main at idle priority, from which the lane filed flaky-test and
  red-test tasks. That stopped on 2026-12-10. Merge verifies still meet a red main.
- A baseline: a plain full-suite time on the lane, which the rotating schedule's replay comparison and
  stage 1's cost-of-observing figure both used.

**Where something like it would be needed.**

- Whole-module, lint and type replay, the levels above the per-test level: the plan that turns any of them
  `on` must say what audits them. A test of the committed config now refuses `on` while the audit entry is
  disabled.
- Per-test replay beside the rotating schedule does not need it: the schedule's own turns re-run each test
  file within a bound of landings, and that plan's decision D11 calls the audit a second detector, not a
  requirement.
- Recording: stage 1 observes in its own daily pass. If recording moves into the test's own run on a cache
  miss (Leo's question of 2026-12-08, section 2), even that pass ends.

**A candidate answer.** An audit that re-runs only what was replayed since its last pass, not everything.
Its cost then follows the replay rate, is zero while nothing replays, and it still feeds the count of
wrong replays that the stop rule of 0.5 per 100 landings reads.

**What stage 2 must decide.** (1) What detects a wrong replay at each level that replays, and what that
costs in CPU a day. (2) Whether the guard of 2026-12-10 (no `verify_cache` mode may be `on` while the
audit entry is disabled) is kept, replaced by a narrower rule, or dropped with the audit. (3) Whether the
lane should again find flaky and red tests from full runs, and by what means, or leave that to merge
verifies. (4) Whether stage 1's daily observed pass continues once stage 2 has a home for recording.
(5) Whether the weekly plain pass (plan section A7.22) continues once the rotating schedule's turn-on check
has passed and the cost of observing is known.

