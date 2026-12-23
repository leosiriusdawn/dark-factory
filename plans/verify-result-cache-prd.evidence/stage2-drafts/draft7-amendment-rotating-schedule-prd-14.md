<!-- DRAFT 7, not committed. To be appended to plans/rotating-merge-test-schedule-prd.md as section 14. Revised on 2026-12-08 for the cache amendment's two design changes (tests are observed in their ordinary run at the gate, with no separate recording pass; the key covers the full closure of names) and for Leo's rulings of that day. Its counterpart is draft 6 of the cache plan's amendment A7, which is to live in plans/verify-result-cache-prd-a7-per-test.md; "A7.n" below is a section of that file. -->

## 14. Amendment 2026-12-08 (Leo): the verify cache's per-test level works beside the schedule

Leo ruled on 2026-12-07 that the schedule is not to switch the verify cache off: he expected the two to be
complementary. This section reopens decision D13 for the cache's per-test level. The cache plan's amendment
(`plans/verify-result-cache-prd-a7-per-test.md`, "A7") carries the other side. Where this section and an
earlier one differ, this section stands. Code anchors were located by symbol at main `ab8ba650f0`
(2026-12-08).

He also ruled these things that shape it. The two are composed in a *safe form* first (rules 1 to 11) and a
*deep form* second (rule 12), which waits behind its own switch and his decision. A test whose replay turns
out wrong is demoted by the cache, one test at a time. On 2026-12-08: such leaks are counted apart from the
schedule's own, at an accepted rate of 0.5 per 100 landings (rule 10), so K11, section 6.9, L5 and L7 are
not changed; and a train's verify, the solo re-verify and the gate re-verify are treated like any merge
verify (rule 2).

**Terms added.**

- The cache's *per-test level* *observes* tests at the merge verifies the dispatcher runs: it takes what a
  test executed and read, in the test's ordinary run (A7.4). A *recording* is that list for one test. At a
  verify the cache computes the test's *key* from its recording and the tree. A *stored pass* says the test
  passed under one key. A test whose key matches a stored pass may *replay*: it is deselected and not
  executed. The cache *evicts* a stored pass by deleting it, and *demotes* a test by taking it out of
  replay until the cause of a wrong replay is dealt with (A7.8). There is no separate recording pass.
- A file *allows replay* at a dispatch when rule 2 says so.
- The *per-test setting* is the cache's `verify_cache.per_test_merge_mode`: `off`, `log` or `on`.
- A *key match* is a test whose key equals that of a stored pass. A *would-replay* is a key match that did
  not replay because nothing may replay yet, in a file that would allow replay. The test runs. A *per-test
  would-leak* is a would-replay that failed for a cause that was not already on main and was not a flake.
- An *episode* is this plan's unit of a red main (section 6.7): the checks of one file open at the same time,
  and the entries one landing caused.

1. **D13, reworded.** "While the schedule is on, a merge verify's module-level test unit and its tree unit
   are neither replayed from nor recorded in the verify-result cache. The cache's per-test level is governed
   by the cache's own setting, and under it a test may replay only in a file that allows replay (section
   14). Lint and type legs are unaffected." The price stated with the earlier wording stands for what it
   priced: 6.1% of merge test-seconds was the module level's share. A7.1 gives the per-test level's
   arithmetic.

2. **Which files allow replay, and when a dispatch may replay** (section 6.2). The schedule owns both.
   - A file *allows replay* at a dispatch only when its run reason is `VALUE`, it is not bound-due and it is
     not on its rotation turn. This is the safe form as Leo ratified it: the cache never excuses a file from
     its rotation or bound turn.
   - Why the last two conditions: the planner decides `VALUE` before it tests the bound and the rotation turn
     (`merge_test_schedule/plan.py::_decide`, first match), and a file that is never credited only grows in
     value. Judged by run reason alone, a file that is always worth running would replay without limit. The
     rotation-turn condition costs about nothing: a credited rotation-turn run takes the place of the bound's
     forced run, one dispatch in eight either way.
   - `FileDecision` gains `allows_replay: bool`, computed in `_decide` with the two functions the planner
     already uses (`is_bound_due`, `is_rotation_turn`). Every other run reason gives `False`.
   - A dispatch *may replay* only when neither the schedule nor the cache's per-test level is tripped. The
     schedule owns the first fact (`mode_state`, section 6.9) and tells the dispatch; the cache owns the
     second (A7.8). The files' `allows_replay` stays true while either is tripped, so that would-replays
     can still be counted.
   - When the plan is unavailable the cache is handed no run reasons, so nothing replays: a consequence,
     not a restriction. A train's verify, the solo re-verify and the gate re-verify all go through
     `run_post_merge_verify`, where the one selection per dispatch is computed (section 6.4), so this rule
     applies to them as to the lane's own verify (ruled 2026-12-08).
   - On a dispatch where a file does not allow replay, every test of it really runs. So no test goes unrun
     for more than the bound, by the gate itself. D11 stands.

3. **A replayed test is left out with a reason; it is never a run** (sections 6.1 and 6.3).
   - Section 6.3's table gains a row: "A file with a replayed test | No". `record_verdict`'s credited files
     exclude every file the cache reports a replayed test in (A7.14, `replayed_files`).
   - S2 gains a clause: no test of a bound-due file replays. `record_move` is handed the files with a
     replayed test and reports a bound-due file among them as a breach, with the same event and level-1
     escalation as a bound-due file left out.
   - Section 6.1: a merge verify in which a test of a file replayed counts neither exposure nor a catch for
     that file in the class rate, and does not count toward the file's mean run time. Counting the catch
     without the exposure would inflate the rate of the class that replays most; exposure in proportion to
     the tests that ran needs per-file test counts the fit does not have. A leak row of class `CACHE_REPLAY`
     is one catch of the class the file had, as a `SCHEDULE` row is.
   - D1, D3 and D4 are unchanged in wording.

4. **S9, rebuilt as a seam** (section 6.13). As written, S9 made every merge-role pytest unit a cache miss
   through the cache decision's never-cache argument. That returns a miss that still carries a key, and the
   cache's per-test path accepts such a miss, so per-test decisions would still have been made.
   - S9 now reads: "While the effective mode is `on`, a merge-role module test unit and the tree unit are a
     cache miss with reason `scheduled` and are not recorded. A test unit replays only in a file that allows
     replay."
   - The dispatch hands the cache, with its selection, whether each file that runs allows replay. The cache
     computes a key for every recorded test of every file that runs, so that a real run can store its pass
     whatever the file's run reason, and honours a match only in a file that allows replay, at a dispatch
     that may replay. S1 holds: every missing input makes a test run.
   - Scenario 16 of section 7 becomes: mode `on`, cache merge mode `on`, per-test setting `on`: the module
     test units and the tree unit are misses with reason `scheduled`; a test whose key matches, in a file
     that allows replay, replays; every other selected test runs and may store its pass; lint and type units
     replay as before.

5. **When the two settings meet.** One table. A7.7 holds the normative copy and this one repeats it word for
   word. Where two rows fit a merge verify, the one lower in the table wins.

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

   Refused when the config loads, beside the condition of section 6.11: `per_test_merge_mode: on` unless
   `merge_test_schedule.mode` is `on`; and `per_test_merge_mode` other than `off` with the cache's
   `merge_mode: off`. The per-test setting is otherwise independent of the cache's merge mode (ruled
   2026-12-08, A7.11). Under `log` the cache observes tests whether or not this plan's schedule is on; what
   the schedule adds is the run reasons by which key matches are counted.

6. **The key does not see the selection** (section 6.4). For a run of kind `SCHEDULED` the cache keys a test
   from the module's test command as planned for a full run, with the excluded targets removed, so a pass
   earned under one selection serves another. A run that is narrow for any other reason keeps its own
   command in the key. Task 12428 (leaf A4) therefore keeps the exclusions as `PlannedRun.excluded_targets`
   and renders `--ignore` from them, never into the raw command.

7. **Where the cache is not consulted** (section 6.4, last sentence). The per-test level, like the schedule,
   never applies to the audit, a control run, a scan, a search, the flake gate's re-run or the subset replay.
   A verify consults the cache, and so observes its tests, only when its caller hands it the cache's access
   object (`verify.py::_joined_cache_access`); none of those callers does, and the subset replay (task
   12428) must not.

8. **The known-red book** (sections 6.7, K7).
   - A must-run file does not allow replay, which rule 2 gives.
   - Clearing: "whose verify did not exclude the file" reads "whose verify credited the file". A check that
     replayed at a move clears nothing there. Without this, a verify dispatched before a test was armed, in
     which that test replayed, would clear the entry when it lands.
   - Arming a check evicts every stored pass for it (A7.14, `evict_armed`), and the cache never stores a
     pass for an armed test: the dispatch hands it the armed tests with the cover.

9. **Whose leak it is** (section 6.8). For one landing and one test, one of four answers holds: the file was
   left out; the file ran and this test replayed; the test ran and passed; or the cache's record for that
   landing is missing. `classify` gains a per-test lookup, answered by the cache (A7.14, `replayed_at`). The
   sentence of 6.8 becomes: "a lane landing whose verify left the file out for the schedule is `SCHEDULE`;
   one whose verify ran the file with this test replayed is `CACHE_REPLAY`; one whose verify ran the test is
   `RAN_AND_PASSED`."
   - **The cache records by verdict, the search walks advances.** The cache writes its rows against the
     commit a verdict tested. A batch lands on one verdict in several advances, which share that verdict's
     run key in `main_move` (section 6.3). Before asking, the search maps a candidate advance to its
     verdict's commit through `main_move`.
   - **"Did not replay" is not "missing".** The cache writes a marker for every merge verdict while the
     per-test setting is not `off`, also when no test could replay there (a remote verify, an unavailable
     plan, a caller without a book), and a verdict under `off` says so on its event. Those answer "did not
     replay", and the landing is `RAN_AND_PASSED` if its verify ran the file. Only a verdict whose marker
     is gone (the cache's registry was deleted, or its rows pruned) is missing, and that is `UNSETTLED`,
     never `RAN_AND_PASSED`.
   - **The episode's class.** A search covers one episode. The episode is `SCHEDULE` when any of its files
     was left out at the cause; otherwise `CACHE_REPLAY` when any of its checks replayed at the cause;
     otherwise as today. With no cause found: `SCHEDULE` if at every candidate the file was left out, as
     today; `CACHE_REPLAY` if at every candidate the test replayed; `SCHEDULE` if the candidates mix those
     two and nothing else; otherwise `UNSETTLED`.
   - Every test of the episode that replayed at the cause, or at any candidate when no cause is found, is
     reported to the cache (rule 10), whatever the episode's class.

10. **Replay leaks are not the schedule's** (Leo, 2026-12-08). A `CACHE_REPLAY` episode is not counted
    toward this plan's stop rule. K11, the two trips of section 6.9, L5 and L7 stand as written. When the
    search classifies an episode (rule 9), it reports the tests that replayed to the cache, which demotes
    them and counts a `CACHE_REPLAY` episode once in its own stop rule: an accepted rate of 0.5 wrong
    replays per 100 landings, a trip at the sixth in a trailing 300 landings, and its own re-arm (A7.8).
    The total accepted is then 1.5 per 100 landings: this plan's 1.0 and the cache's 0.5. The cache's stop
    rule switches off per-test replay only; this plan's switches off the schedule, and replay with it. An
    episode with both a left-out file and a replayed test is `SCHEDULE` (rule 9): it counts here, and its
    replayed tests are still reported and demoted.

11. **What record-only records** (section 6.5; task 12427, leaf A2). The `schedule` block gains one code per
    enumerated file, beside `excluded_bits`: its run reason and whether it allows replay. It is a fixed-size
    part: one character per file, about 3,250 characters. With it the cache plan's daily report prices
    replay inside the files the schedule runs, by reason and by number of members, before either is switched
    on. The schedule computes no would-replay figure; A7.9 says who does.

12. **The deep form: the later slice of section 10, now defined** ("using the verify cache's per-test tier
    to stop counting exposure for files whose inputs did not change"). It stays later, behind its own
    setting, which is not a value anyone can set until its leaf exists. Its switch stays Leo's decision
    once observe-only data has priced it, as he ruled on 2026-12-07. It reopens L3 for the files it covers
    and for no others. No leaf of either plan builds it now. Its design is the next amendment, written
    together with observation and replay on remote hosts, drafted from the day this one is committed and
    brought to him with the cache plan's first priced report (ruled 2026-12-08, A7.11).
    - A file is *unchanged* at a dispatch when every test of it has a recording and a stored pass under its
      key at this tree. A file with a test that is unrecorded, refused, demoted or marked "same key,
      different inputs" (A7.4) is not unchanged and keeps the ordinary bound.
    - An unchanged file is not exposed, takes no rotation turn and is not bound-due. It must still really run
      within `unchanged_bound` moves of main (suggested 64).
    - **A recording cannot be stale there.** The cache stores a pass only under a key built from a list
      that was observed in the run that earned the pass, or that is unchanged since the run that observed it
      (A7.6). So the earlier draft's limits on a stale recording are gone from this rule: the daily
      recording pass with its eviction, the recording's age limit, and the undecided fourth limit, "a
      recording is usable only while every input it lists is unchanged", which now holds by construction.
      What is left for the longer bound to catch: the one-verify window of a module's load record (A7.4),
      a dependence on company that the cache's per-run comparison has not met yet, and the residuals A7.5
      states.
    - **Two known costs.** Every per-test key changes at a redeploy of the orchestrator, so after one no
      file is unchanged until its tests have really run again, which takes up to one ordinary bound. And
      recordings and stored passes come only from verifies the dispatcher runs, until the next amendment
      (37% of merge verifies over fifteen days, A7.1): a file whose tests' keys moved while only remote
      hosts ran them is not unchanged until a dispatcher-run verify has run it.
    - **What prices it.** Rule 11's record, the verify event's key matches under the rotation and bound
      reasons, and the cache plan's daily report.

13. **The turn-on is not held.** Task 12450's pass marks are unchanged, and no task of this plan gains a
    dependency on a cache leaf. At the schedule's turn-on the per-test setting may be `off` or `log`: in
    neither does anything replay.

**What this section does not change.** The bound, and L3 in the safe form; D1, D3 and D4 in wording; D7 and
K5 (no tree or module pass from a subset); D11 (the audit is not a requirement); L6 (guard files are not
forced); the three "what changed" rules of 3.3 (recorded inputs here only stop a chosen test from running;
they never force a file in); K11, the stop rule of section 6.9, L5 and L7; section 13.

**Rough size, for rules 1 to 11 against rule 12.** Arithmetic from evidence 4's table, assuming half of the
test-seconds in a file that allows replay can replay; not a backtest. At one new request the schedule runs
about 19% of test-seconds: files of non-negative value that are not recently red are 2.5 points, rotation
turns about 12, and recently red, changed and bound-forced files about 5. The safe form acts, on seven
dispatches in eight (the file's rotation turn is the eighth), on the 2.5 points and on the recently red
files among the 5 that the tree did not change, a split the evidence does not give: one to three points, so
about 18% and no lower than 16%. The deep form also acts on rotation turns: 19 - (2.5 + 12) / 2, about 12%.
In batches of eight the schedule runs about 38%, of which files of non-negative value are 23 points and
rotation turns about 10: about 28% under the safe form, no lower than 26%, and about 22% under the deep
form. Four things make the safe form's real saving smaller (A7.1).

- It acts only on verifies the dispatcher runs itself: 192 of the 524 merge verifies from 2026-11-23 to
  2026-12-07 (37%), and 6 of 29 on the rented verify host's first day (21%), which makes one to three
  points about 0.4 to 1.2, or 0.2 to 0.7.
- The files it acts on are the ones the schedule has just judged most likely to catch something.
- "Half can replay" is not measured. The share of tests whose key holds still at a merge verify is 47% to
  68% as the code stands, 76% to 80% once the ten sites the cache plan fixes are fixed, and 83% at the
  ceiling (counts of tests on a sample of 2,096, not test time; A7.5). The earlier draft's 75% to 80% missed
  lookups in code that runs while a module loads.
- Observing tests at the gate has a price the earlier draft did not have: about 3 to 4 points of a full
  run's test-seconds at each dispatcher-run merge verify with the schedule on (A7.4, arithmetic on measured
  ratios). At one request per verify that is as much as the safe form saves, or more. It pays in batches of
  eight and under the deep form.

**Seam owners** (G4; A7.13 is the same table from the other side). "κ" labels are leaves of the cache plan
(A7.16).

| Seam | Owner | Consumer |
|---|---|---|
| whether a file allows replay, and its record per file | this plan (task 12427, or leaf A2b below) | the cache's leaf κ12; the daily report |
| the allowance into the cache's decision; a match honoured only where allowed; the key without exclusions | the cache plan (κ12) | none here |
| which files had a replayed test at a verdict; "did this test replay at this verdict" | the cache plan (κ11, κ12) | this plan's leaf C4 |
| the credit rule, the S2 clause, clearing, the armed tests handed to the cache, `classify`, the report of a replay episode, whether the schedule is tripped | this plan (leaf C4) | the cache's leaves κ12 and κ17 |
| demotion and the eviction at arming; the per-test level's own stop rule | the cache plan (κ17; κ18) | called by this plan's leaf C4 |

**Work.** The text of three pending tasks is amended before they are dispatched, and one leaf is new. Task
12427's only prerequisite is done, so it may be dispatched at any time; the last column says what happens if
a task has landed before this section is committed.

| Task | Leaf | Takes | If it has already landed |
|---|---|---|---|
| 12427 | A2 | rule 2's `allows_replay` on `FileDecision` and in the planner, and the dispatch's "the schedule is tripped" fact; rule 11's code per file in the block | a new leaf A2b, "record the replay allowance", with the same content, depending on 12427 |
| 12428 | A4 | rule 6 (exclusions kept out of the raw command); rule 7 (the subset replay hands the cache no access) | the cache's leaf κ12 depends on 12428 and its first step checks both; a failed check is fixed there |
| 12446 | C1 | rule 4's S9 wording. The mechanism its text names stays (the never-cache argument makes the module test unit and the tree unit a miss that is not recorded), and one sentence is added: test units are governed by the cache's per-test setting, which this task does not touch. It gains no dependency | nothing |
| new | C4 | rules 3, 8, 9 and 10: the credit rule with replays and the S2 clause; clearing by credit; the armed tests handed to the cache and the eviction at arming; `classify`'s per-test lookup through `main_move`, the episode's class and the unsettled cases; the call that reports a replay episode to the cache | not applicable |

- **Why task 12446 needs no edge to the cache plan.** The hole of rule 4 needs three things at once: the
  schedule `on`, the cache's merge mode `on`, and recordings. The merge mode is `log` and no leaf of either
  plan sets it `on`. The only recordings are 385 old ones of one small module; new ones exist only once the
  per-test setting is `log`, which sits behind the redeploy that carries the cache plan's leaves κ8 and
  κ12: under κ8's default nothing is observed or keyed at a merge verify, and κ12 honours a match only
  where rule 2 allows. So the hole stays latent whichever lands first.
- **Same files across the two plans.** One rule: a task of this plan and a leaf of the cache plan that touch
  the same file are ordered by the scheduler's file locks, not by an edge, because an edge either way would
  hold one plan behind the other's chain. A7.16 lists the pairs (`config.py`, `verify_runner.py`,
  `verify.py`, `harness.py`, `cli.py`, `OPERATIONS.md`).
- **C4 is filed now,** with the cache plan's phase 3 (A7.16), behind its prerequisites: tasks 12439, 12440
  and 12446 and the cache's leaves κ12 and κ17. It touches `merge_test_schedule/state.py`, `record.py`,
  `merge_lane/known_red.py` and `merge_lane/causing_landing.py`. Its signal is the cache plan's
  integration gate, which runs rows 49 to 60 below with the cache's rows. Nothing can replay before it:
  the cache's switch-on waits for that gate.

**Boundary rows added to section 7.**

| # | Scenario | Preconditions | Postconditions |
|---|---|---|---|
| 49 | a replay does not outlive the bound | mode `on`, per-test `on`; file F stays `VALUE` over N moves with every key matching | F's tests replay at the dispatches where F allows replay, and F is not credited; on its rotation turn, or by move N-1 when it is bound-due, F does not allow replay, every test of F runs and F is credited. With a fixture cache that replays in a bound-due file, `record_move` reports the breach |
| 50 | a real run stores passes whatever the reason | F has run reason `VALUE` and is on its rotation turn; G is on its rotation turn with value below zero; every key matches | every test of F and G runs; their passes are stored under their current keys; both are credited |
| 51 | a wrong replay is not the schedule's leak | thirty tests of F replay at the landing that broke them and fail on F's bound turn | one episode, class `CACHE_REPLAY`; this plan's stop rule does not count it; the search reports the thirty tests to the cache, which demotes them and counts one replay leak; it is one catch of F's class |
| 52 | the schedule's count ignores replay leaks | seven `SCHEDULE` leaks and five `CACHE_REPLAY` episodes inside the window | the schedule is not tripped; its count is seven |
| 53 | a missing or mixed record | (a) the cache's registry is deleted between the landing and the search; (b) no cause is found and the candidates mix "left out" and "replayed" | (a) `UNSETTLED`, not `RAN_AND_PASSED`; (b) `SCHEDULE`, counted once, and the test is demoted |
| 54 | a replayed check clears nothing; arming evicts | T is armed while a verify in which T replayed is in flight; that verify lands | the entry stays open; T has no stored pass |
| 55 | a replay leak left unfixed | a `CACHE_REPLAY` entry 24 hours old still failing | marked expired once, one level-2 escalation, verifies keep passing over; the schedule is not tripped |
| 56 | a mixed episode is the schedule's | an episode in which file F was left out and a test of file G replayed at the cause | class `SCHEDULE`, counted once here; G's test is still reported to the cache and demoted |
| 57 | a wrong replay inside a batch | a batch of three lands on one verdict in three advances; a test replayed in that verdict; the search's cause is the first advance | the lookup, mapped through `main_move` to the verdict's commit, answers "replayed"; the episode is `CACHE_REPLAY` and the test is demoted |
| 58 | every merge verify is treated alike | mode `on`, per-test `on`; a train's verify; F allows replay and every key matches; later a test that replayed there fails | F's tests replay and F is not credited; the late failure is classified and its test reported to the cache like any other |
| 59 | a verdict where nothing could replay is not missing | the cause landing was verified on a remote host, or with the per-test setting `off`; its verify ran the file | the lookup answers "did not replay"; the landing is `RAN_AND_PASSED` |
| 60 | a tripped schedule stops replay | the stop rule has tripped the schedule; per-test `on` | the dispatch may not replay, with the reason; files are still marked as allowing replay and would-replays are counted |

**Invariants.** S2 and S9 are reworded as rules 3 and 4 say. K11 is unchanged. One is added:

- **S13 (replay is never a run).** A file with a replayed test is not credited. A file allows replay only
  when its run reason is `VALUE`, it is not bound-due and it is not on its rotation turn. Apart from the
  file, a dispatch may replay only when the plan is available and neither the schedule nor the cache's
  per-test level is tripped.

**Gates.**

- **G1.** `allows_replay` and its record: the cache's leaf κ12 and the daily report. The report of a replay
  episode: the cache's stop rule (A7.8). "The schedule is tripped": the dispatch's "may replay".
- **G2.** C4 is an intermediate whose signal is the cache plan's integration gate (rows 49 to 60).
- **G3.** Verified on main at `ab8ba650f0`: `plan.py::_decide` decides `VALUE` before the bound and the
  rotation turn; `FileDecision` has no `allows_replay`; `PerTestTally.leaks` exists on the verify result.
  Carried from the earlier draft, not re-read: `state.py::record_move` checks only the left-out files today.
  Not on main: `merge_test_schedule/leaks.py`, `record.py`, the known-red and search modules (tasks 12427,
  12435, 12439, 12440, pending).
- **G4.** The table above; no seam is owned from both sides.
- **G6.** The arithmetic is labelled as such and is no signal. Rule 10 rests on the search's classes;
  rows 53, 57 and 59 bind the unsettled, batch and "did not replay" cases. Rule 12's "cannot be stale"
  rests on the cache's admission rule (A7.6) and on Leo's decision, still open, to observe tests in their
  ordinary run (A7.11); if he keeps a separate recording pass, rule 12's stale-recording bullet returns to
  the earlier draft's form.
- **G7 (advisory).** A fall-back needs an alarm (INV-4): a breach for a replay in a bound-due file. No silent
  fail-soft (INV-11): a missing cache record is `UNSETTLED`. One fact, one home (INV-9): each plan's leak
  count in its own store; the mode table's normative copy is the cache plan's. Scheduling state survives a
  restart (INV-15): this section adds no state to the schedule.
- **Not met.** S2's wider reading, "selected and not credited for any reason", is not adopted: a file of a
  subtracted known-red check and a leg whose red was flake-suppressed are selected and not credited at
  every move by section 6.3's own table, so that reading would raise a breach per move for an ordinary
  state. The clause covers the case that is a defect: a replay in a bound-due file.
