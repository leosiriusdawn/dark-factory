<!-- Revision seat, fifth revision, 2026-12-08. For the lead. Drafts: draft6-amendment-verify-cache-prd-A7.md ("A7") and draft7-amendment-rotating-schedule-prd-14.md ("S14"), both in this folder. Made from draft 5 of A7 and draft 6 of S14. Code read at main ab8ba650f0. -->

# Fifth revision: dispositions

## 0. Where a disposition could not be written as given, was wrong, or was under-specified

Read these first. Each is also marked in the drafts where it bites.

1. **D3's figures and the `self` rule.** Replaced by your mid-task message and `fallback-burndown-pricing.md`.
   No `[BURNDOWN]` is left. One residue of D3: "59% to 75% for draft 5's key under the same count" is the
   **one-step** key's figure, not draft 5's two-step key (which was never priced under that count). A7.5
   says "the one-step key".
2. **The β leaves' signal cannot be read when a β leaf lands.** Your message gives "the daily report's table
   no longer lists the site". The report has nothing to read before `log` is live (σ1), and the β leaves
   land before σ1. Written as: each β leaf deletes its entries from the guard's list, which the guard
   enforces at that landing; the report's half is read at ρ1 (A7.16, "The signal of β0 to β7"; G2 says not
   met).
3. **"The first ten sites" are twelve sites in eight leaves.** The report's top ten, plus the spawn-seam
   guard's two functions, which every figure leaves out. β0 guard; β1 `_fm_httpx_leaks.py`; β2 the three
   `config.py` validators; β3 `PlanLifecycle` (two methods); β4 `merge_lane/__init__.py`; β5
   `mem0_write_retry.py`; β6 `token_pricing.py`; β7 `_orch_helpers.py::pydantic_spec`.
4. **β4 and β7 may not be fixable in the code.** β4 removes a lazy re-export table; explicit imports may
   create a cycle. I gave β4 a first step that checks and stops with a blocker, after which σ1 does not wait
   for it. Not verified for any β leaf that the lookup can be made legible without changing behaviour.
5. **D1, "as the plugin's fixture buckets do today".** True for a wider fixture's setup only
   (`df_verify_cache_plugin.py::_VerifyCachePlugin.pytest_fixture_setup`). Nothing buckets a teardown today.
   Written as: setup as today, teardown new, mechanism an open question (13), not in the pilot's cost.
6. **D1, "the plugin arms at pytest start-up".** As built it arms in `pytest_configure`
   (`::arm_verify_cache_plugin`), after the module's `tests/conftest.py` has run its top-level imports. By my
   own static count that is 477 first-party files for `orchestrator`, 162 `dashboard`, 89 `fused-memory`, 40
   `shared`, 11 or fewer elsewhere. Charging those whole to every test undoes the narrow key, so I found it
   too wide and wrote: the observer starts when the plugin's module is imported; what is in `sys.modules`
   then is keyed whole and listed; a guard test keeps first-party imports below that line. The alternative
   you named (a start-up module, one change of the keyed environment) is given beside it. Written-in item 6.
7. **D1, load records "content-addressed by object id" cannot stand alone.** A changed file has no record
   until a session has loaded the new content, and the key is computed before any session runs. Requiring a
   record would make every test that imports a changed file run: wider than the 60.7% key. I wrote: the key
   holds the side statements of every file of the load closure plus the content of each record; the newest
   record for a path stands in until the verify's own sessions write the new one; a differing new record
   evicts the passes keyed on the old one; the exposure is one verify wide and has a cause class
   (`stale_load_record`). This is a design decision the disposition left open. Written-in item 5, with the
   in-session check as the alternative.
8. **D1, the share that needs a recording.** "Half to two thirds" corrected to about 60% to 80% with the
   schedule on (derivation in A7.4, from the strict-rule pricing's 60% / 49% / 32% and the fact that only
   dispatcher-run verifies record). So the cost per dispatcher-run verify is about 3 to 4 points against a
   saving of 1 to 3: "as much as the safe form saves, or more", not "about as large". Under `log` with the
   schedule only recording the share is lower (35% to 45%) and the cost is about 12% of every test leg.
9. **D1, the re-run of a test that fails under observation needs no new re-run.** The flake gate's isolated
   re-run already runs without the cache (`verify.py::_merge_gate_isolated_rerun` passes no `verify_cache`),
   so it is unobserved. Written as: that re-run is the judge; the test is also listed. One re-run cannot tell
   an observer defect from a flake, which the text says. **Gap I closed myself:** that gate attempts no
   re-run when a session left tests unjudged (`verify.py::confirm_isolated_rerun_verdict` docstring), so a
   worker killed by the observer would hold a merge red. I added an unobserved re-run of the leg, an event
   field and an alarm. It is new gate behaviour: written-in item 4, second half.
10. **D1, "until a later run agrees" is not safe as one sentence.** A warm run is a subset of the merged
    list and would "agree" at once. Written as: while marked, observations are merged, never substituted;
    the mark lifts only on a full observation *equal* to the merged list; a third mark stays until its task
    is done.
11. **D5, "one redeploy".** Two: ν1 before `log`, ν2 for phase 3's code (demotion, stop rule, probe, C4).
12. **D5/D6, the `log` cell of the mode table's first row changed meaning.** Draft 5: with no schedule,
    nothing is keyed. Now: tests are observed, recorded and passes stored, without counts by run reason. So
    σ1 does not wait for the schedule's record (π0); μ1 still does. Say if `log` should stay tied to the
    schedule.
13. **D8, what is "Ruled".** Beside D4's two items I listed under "Ruled on 2026-12-08" the closure and the
    10% threshold, as things he asked for in the words you quoted. Move them if you read his words as
    proposals.
14. **Form: the amendment got longer, not shorter.** A7 is 1,642 lines (draft 5: 1,271); S14 is 317 (draft
    6: 296). What was cut: one process per file, the budget, the age rule, the two-orders check, the
    `sitecustomize`, four rows of the fall-back table, two pass marks. What grew: A7.4 (the tracer, load
    records, the consistency check, the cost) and A7.5 (the closure, the readings, the burn-down). A second
    trimming pass is needed if length matters more than the detail D1 to D3 asked for.
15. **Dates.** Both headings now read "Amendment 2026-12-08" (draft 5 and 6: 2026-12-07), because the
    content is the 2026-12-08 design. The two insertions for the main plan follow.

## 1. Where each disposition landed

- **D1** A7.4 (whole section), A7.6, A7.9, decisions 24, 26, 27, 32; "Still his" row 1 with the price
  table in A7.11; S14 terms, rule 12, "Rough size". What is retired is said once, at the top of A7.4.
- **D2** A7.5 (rule, graph, measured table, definitions that move keys, readings adopted); decision 23.
- **D3** as amended by your message: A7.5 from "How many tests are on the widest key" to the end; A7.2's
  fourth table; A7.16 κ15 and β0 to β7; written-in item 1; "Still his" row 2 (the constant-names rule).
- **D4** A7.8, A7.14 (`ReplayStopRule` 0.5, trip count 6), rows 74 to 76, pass mark 2, A7.11 "Ruled"; S14
  header and rule 10. The dropped ban: A7.7 "Every merge verify is treated alike", S14 rule 2.
- **D5** A7.16, A7.9 (marks), A7.12, A7.13, A7.19.
- **D6** S14 rule 5 (table), rule 12, "Rough size", seam and work tables, G3, G6.
- **D7** Evidence cited as `plans/verify-result-cache-prd.evidence/observe-at-verify/`,
  `recursive-closure/`, `fallback-burndown/`. No home, scratch or fleet path in either draft (script).
- **D8** A7.11.

## 2. Design points I decided myself

Each is flagged in A7.11 or A7.19 unless said.

1. Items 6, 7, 9 (second half), 10 and 12 above.
2. **"Needs a recording"** compares the tree part of the key and the toolchain identity *without* the
   orchestrator's own code, so a redeploy forces no re-observing. A rule-version change does, once.
3. **The load closure** (which load records a test depends on): imports that run at load, followed file to
   file from the test file and conftests, plus imports inside functions the test executed and inside
   functions those loads ran, plus modules seen to start loading during the test. Its figures (5.1% to 5.2%
   blocked) are the pilot's two neighbouring closures.
4. **Library work is charged to the third-party package that first-party code imported**, not to the
   innermost library module.
5. **The widest key** is the import surface of every first-party file of the test's load closure (draft 5:
   every file the recorder's process loaded, which no longer exists).
6. **The graph takes "functions that ran at load" from all load records together**, so one hash per
   definition serves every test (a superset, as in the measurement).
7. **Side statements of the whole load closure are in the key** (A7.5 item 5). Price not measured; the
   report prices it.
8. **The guard's list is a directory, one file per site**, for the entries written at its landing and for
   later ones (which must name a task). So the β leaves share no file and need no edges among themselves.
   The test also fails for an entry whose site is gone.
9. **The guard runs as an analysis of the orchestrator suite's shared parse**
   (`orchestrator/tests/_tree_scan.py::TreeAnalysis`). Whether a task verify selects it: not verified.
10. **The alarm is raised once per site, and not for a site an open task already owns**, so that the first
    report is tasks and not a burst of escalations.
11. **The constant-names rule's recommendation** ("not now; decide at μ1") is my wording; you gave none.
12. **Cause classes.** `stale_recording` is gone (it cannot happen); `stale_load_record` and
    `warm_recording` are new; the probe's step 3 is rewritten for them.
13. **The leak probe is a lane command of its own** (it was a step of the retired record command), with a
    switch σ2 and reload ρ2. π1 counts from ρ1 and ρ2.
14. **Pass marks.** Mark 5 reworded (newest report at most two days old, the comparison ran, owner tasks);
    the old mark 6 (audit lag) dropped; the cost of observing is reported at μ1 and is not a mark, because
    the recording cost is paid in `log` already and `on` only lowers it.
15. **The sample** is a setting, `verify_cache.per_test_sample_one_in`, in κ8 (it edits `config.py`).
16. **σ1 no longer waits for the census** (draft 5's `log` switch waited for ω2); ω2 now follows ρ1.
17. **`patched_by_string`** stays as written-in item 7 (the surviving half of draft 5's item 4).
18. **Arrows** are kept in table cells and in the same-file chains, as in draft 5.

## 3. Claims verified, with the symbol, section or command

**Code, at main `ab8ba650f0`.**
- `df_verify_cache_plugin.py::arm_verify_cache_plugin`: registers the observer and calls
  `interception.listen` in `pytest_configure`. `::_VerifyCachePlugin.pytest_fixture_setup`: buckets setups
  only. `::_startup_coverage`: coverage from interpreter start on `ctrace`. `::_FixtureBucket`,
  `::classify_subprocess`, `::_runs_python`, `::ENFORCE_ENV`, `::_hide_session_env`, `::_ReplayPlugin` exist.
- Conftest import order: `orchestrator/tests/conftest.py` imports the plugin (line 56) before
  `orchestrator.config` and the rest (lines 87 to 118); `scripts/tests/conftest.py` imports
  `shared.pytest_secret_env` above it.
- `verify.py::confirm_isolated_rerun_verdict`, `::_node_id_test_config`, `::_merge_gate_isolated_rerun`,
  `::_joined_cache_access`.
- `verify_cache/toolchain.py::ToolchainFingerprint` has `orchestrator_code`.
- `merge_test_schedule/plan.py::_decide` returns `VALUE` before `BOUND` and `ROTATION`; `FileDecision` has
  no `allows_replay`; `model.py::RunReason` has nine values; `verify_evidence.py::PerTestTally.leaks`.
- Not on main: `merge_test_schedule/leaks.py`, `record.py`, `merge_lane/known_red.py`,
  `merge_lane/causing_landing.py`.
- The ratchet's form: `orchestrator/tests/merge_lane_ratchet_raises/` (349 one-entry files with `task_id`,
  `reason`, `measures`), `scripts/merge_lane_metrics.py --authorize-raise`,
  `scripts/check_staged_ratchet_raise.py`, `scripts/check_ratchet_advance.py`.
- The nine functions the β leaves name and the module `__getattr__` exist by name at their paths, and the
  guard's file exists. Which class each `__post_init__` belongs to is taken from the report, not re-read.
- `dark-factory-orchestrator.yaml`: `verify-cache-record` is listed with `enabled: false`.
- Every other anchor cited in either draft exists by symbol (script over 60 symbols; one miss,
  `FileDecision`, is in `plan.py`, and the drafts cite it without a path).
- `sys.monitoring` on the main checkout's CPython 3.13.9: present, all six tool ids free, `PY_THROW`
  exists, `sys._current_frames` exists (one read-only interpreter call).

**Reports.** Every figure in A7.4, A7.5 and the price table was read from its report as I wrote it:
1.03 / 1.16 / 2.42, 0 of 200, 5 of 3,696, 14 of 530 and 139 frames, 1,106 of 3,700, 5.1% / 5.2% / 3.2% /
87.9% / 17.4% / 34.3%, 0 to 7 of 200 (`observe-at-verify-pilot.md`); 60.7, 87.7, 84.5, 79.8, 83.4 and the
`orchestrator` column, the six definitions, 3.6 / 0.5 / 0.9 / 2.0 / 0.2, the depth shares, the graph's size
and cost, 31,207 of 119,347, 38.5% and 86% (`recursive-closure-pricing.md`); the five-row burn-down table,
52.0% and 59.1% to 74.5%, the site table's reach, 43.6% and 63.5% to 74.6%, 1.1%
(`fallback-burndown-pricing.md`); 1.26, 2,663 of 2,664, 6 and 19, 0.3 s (`tracing-pilot-result.md`).

**Arithmetic, mine.** 0.03 x 19 = 0.6; 0.13 x 19 x 0.6..0.8 = 1.5..2.0; 0.26 x 0.38 x 19 x 0.6..0.8 =
1.1..1.5; sum 3.2..4.1, which is 17%..22% of 19. Per day: 192 / 15 = 12.8 verifies; 3.70 x 0.63..0.88 =
2.3..3.3 CPU-hours of tests; x 0.03..0.04 x 13 = 0.9..1.7; under `log`, 3 + 13 x 0.4 + 26 x 0.38 x 0.4 =
12%, x 2.3..3.3 x 13 = 3.6..5.1. 47,449 tests x 150 bytes = 7 MB. Trip count 6 at 0.5 is the fourth
revision's check, not redone.

**By script, on the two new drafts.** The mode table is byte-identical (10 lines; S14's copy is pasted from
A7 by the script). No home, scratch or fleet path. Every A7 section and S14 rule cited exists. A7 rows 26
to 81 and S14 rows 49 to 60 are contiguous, and every A7 row is carried by a leaf other than η. Invariants
I11 to I28, decisions 20 to 33, open questions 9 to 15 are contiguous and match the top comment. 55 leaf
rows, no duplicate label, no label used that has no row. All 37 task ids exist in the task store. Every hit
for "recording pass", "recorder run", "recording's age", "age limit", "daily budget", "reversed",
`sitecustomize`, `skipped`, `incomplete` and "one process per" sits in a sentence that says the thing is
retired, or describes the alternative in A7.10 and A7.11. No "weekly", "κ0", "0.25", "1.25", "61%", "73%".

## 4. Claims carried over unchecked

- All of A7.3 and its counts; A7.1's saving table and its arithmetic (the delta critic re-derived it);
  37% and 21%; 8% and 38%; the 385 `sampler` tests and "about 90 test files".
- A7.4's phase H figures (297, 434, 455, 566) and the start-route list; 99 s per provisioned tree.
- A7.7 apart from the table and the remote paragraph; "a task verify runs changed test files and guard
  files"; task 12825's 38 to 47 s.
- A7.8's store, return rules and classification path; A7.14's bounds other than the 7 MB.
- A7.10's 87.6% (marked not reproducible there) and the strict-rule prices 32% / 49% / 60% / 68%, which I
  also used in the derivation of item 8 above.
- The fall-back rows' site counts (`soundness.json`), quoted from draft 5 and the closure report.
- S14 rules 1 to 4, 6 to 9, 11 and 13 and its rows, unchanged; `state.py::record_move`'s behaviour.
- That phase H frees `fused-memory` (the library's read then lands in the empty home): expected, not
  measured, and said so.
- My static count of conftest imports: ad hoc, no script kept, said so in A7.4.
- I did not re-read the finished A7 end to end; sections A7.0 to A7.3, A7.7 and A7.8 were edited from draft
  5 rather than re-derived.

## 5. Placeholders left

None. No `[BURNDOWN]`, `[PILOT]` or `PENDING`.

## 6. What changed, section by section

**A7, against draft 5.**

- *Top comment.* Dates; the header line names observing at the gate and the closure; decision 15's
  recording lane command and open question 2 join the superseded list; numbering 20 to 33, I11 to I28, rows
  26 to 81, questions 9 to 15.
- *A7.0.* "Recorder" out; observer, function set, observed in full, recording, needs a recording, load
  record, daily report in.
- *A7.1.* Findings shortened and labelled "the recorder as built"; Leo's two questions of 2026-12-08; a new
  bullet for the price of recording; the key's rate rewritten to 47% to 68%, 76% to 80%, 83%.
- *A7.2.* The report is a daily lane command that reads what verifies observed; four tables (the third is
  "fails only under observation", the fourth "on the widest key"); the `incomplete` and `skipped` outcomes
  are gone; primary tags renamed.
- *A7.3.* The log-directory row; the `OLDPWD` probe moves into the table; otherwise draft 5's text.
- *A7.4.* New except the child-tracing bullets, phase W and phase H. Order: what is retired; what is
  observed and when; whose work it is (test, fixture, module load record, before the observer); children;
  every run checks the recording; observation never turns a verdict red; remote hosts; what it costs.
- *A7.5.* New: the seven key items; the closure rule; the graph; the measured table; the definitions that
  move keys; readings adopted with prices; the fall-backs that remain (four rows leave, two are renamed);
  the widest key redefined; the burn-down table; the ratchet (prevention, removal by this plan with the
  site table, removal by the report, alarm at 10%, the offered tool rule); the residual.
- *A7.6.* Retitled. "A pass is never stored under a stale list" and "What that removes" replace the stale
  recording bullets and the age rule. Admission gains the stale-list clause.
- *A7.7.* The mode table's cells; "ruled" on the three verifies; the remote paragraph reordered with
  observation first; leaf labels.
- *A7.8.* Rate 0.5, sixth, total 1.5; the probe as its own lane command; step 3 and the cause table.
- *A7.9.* What a verify leaves behind; the event's observation counts; the daily report's new figures (the
  price of item 5, the marks, the measured cost of observing); marks 2 and 5 reworded, mark 6 gone, two
  paragraphs saying why.
- *A7.10.* Decisions 23, 24, 26, 27 reworded; 32 replaced; 33 new. The changed-text table gains decision
  5's audit-lane sentence, decision 15's lane command and open question 2. "Considered and priced"
  rewritten.
- *A7.11.* "Ruled on 2026-12-08" gains D4's two items, the closure and the 10%; seven written-in items in
  place of four; two "Still his" rows and the price table.
- *A7.12.* Task 13119 in, 12728 out; `sys.monitoring` verified; a list of what is not verified and which
  leaf probes it.
- *A7.13.* Leaf labels; the contract row's status.
- *A7.14.* `source_model` and `definition_graph`; `RecordedInputs` holds only what was observed;
  `LoadRecord`; `needs_recording`; the entry a session is handed; `NoSchedule` now observes; the tally's
  observation counts; cause classes; stop rule defaults; bounds; I11, I20, I22, I25 rewritten, I27 and I28
  new.
- *A7.15.* Rows renumbered 26 to 81. New or rewritten: 31 to 33, 38 to 47, 49, 51, 55, 62, 67, 78 to 81.
- *A7.16.* Rebuilt: phase 1 (κ1 to κ16, β0 to β7, π4, θ1, ν1, σ1, ρ1, π0, μ1), phases W and H (ω1 to ω7,
  θW), phase 3 (κ17 to κ19, π19, C4, η, θ2, ν2, σ2, ρ2, π1, λ, σ3, ρ3, μ2, τ); same-file order redone.
- *A7.17, A7.18.* One out-of-scope line added; open questions replaced (9 to 15).
- *A7.19.* Rewritten against the new leaves; G2, G3 and G6 list what is not met.

**S14, against draft 6.**

- *Header and intro.* Dates; the anchor commit; the two rulings of 2026-12-08.
- *Terms.* The recorder sentence is replaced by "observes tests at the merge verifies the dispatcher runs".
- *Rule 2.* "(ruled 2026-12-08)" on the three verifies. *Rule 5.* The new table; one sentence that `log`
  observes whether or not the schedule is on. *Rule 7.* "and so observes its tests". *Rule 10.* The rate,
  the sixth, the total 1.5. *Rule 11.* "daily report".
- *Rule 12.* "A recording cannot be stale there" replaces "What limits a stale recording there"; "Two known
  costs" (the second is that only dispatcher-run verifies record); a marked test makes a file not
  unchanged.
- *Rule 13.* The per-test setting may be `off` or `log` at the schedule's turn-on.
- *Rough size.* Four bullets: the dispatcher share, the files it acts on, the corrected key rates, the
  price of observing.
- *Seam owners, Work, "Why task 12446 needs no edge", C4.* Leaf labels κ12, κ11, κ17, κ18; the recorder
  sentence rewritten.
- *Gates.* G1 and G3 updated (what I re-verified and what is carried); G6 says rule 12 rests on Leo's open
  decision.
- Rules 1, 3, 4, 6, 8, 9, the rows and S13 are draft 6's text.
