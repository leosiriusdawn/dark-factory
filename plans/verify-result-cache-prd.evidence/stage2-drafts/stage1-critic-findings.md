<!-- Critic of the stage-1 drafts, 2026-12-08. The seat could not write files; the lead saved this from its reply. 11 findings to fix before commit, 16 that can be fixed at decompose. "Mine" marks a figure the critic computed itself; none is reviewed. -->

# Critic findings on the stage-1 drafts (A7 stage 1, S14, the design record)

Code read at main `cd0b610fb3`. "Mine" marks a figure I computed from the lane's run records (`data/orchestrator/offline-lane/verify-cache-audit/*/record.json`, 49 detects with a readable record, 2026-12-01 to 12-08); none is reviewed.

## Must fix before commit

**1. The report files rows it should not, far more often than the text says, and can refile for ever.**
- Where: A7.4, "Rows become tasks, capped … one task per site, at most ten new tasks a run"; A7.11 item 3, "Price: rows are filed once a day"; row 45, "the tables hold 40 sites"; πR, "between one and ten tasks carry `x_finding_key`".
- Evidence:
  - `offline_lane.py::OfflineLaneWorker._run_legs` runs every enabled command on every pass. The audit ran 49 times in eight days (mine), so "ten a run" is about sixty a day. πR's upper bound of ten is passed after the second pass and can then never hold.
  - No table is excluded. Table 4 holds about 790 fall-back places (record §3). The largest is `config.py::OrchestratorConfig._validate_models_in_allowlist`, which record position 22 says cannot be fixed as described. An unattended agent would get that task. This is drafts6 finding 3 again, and it pre-empts the 2026-12-07 ruling 4 ("decide on which … patches to build (if any)").
  - `docs/quality-findings-contract.md` §6: a structural finding "files nothing". Tables 2 and 4 are structural. A7.4 cites §2, §3 and §8 only.
  - §8 step 1b: a cancelled task without `x_acceptance_reason` is "treated as absent". A report task closed as won't-fix is refiled at the next pass, every pass.
  - Table 3 is fed by ordinary flakes: 77 detected failures were cleared by the confirm against 24 reproduced (mine). See finding 2.
  - "Largest first" files the home and git-configuration rows first (220 of the pilot's 656 tests read the git configuration). H2 removes them, but "a row whose site a leaf of this plan removes" is not computable from a site.
- Fix: file table 1 only; print tables 2 and 4 for the capstone; file table 3 only after k observed passes running. Hold the class "under the user's home" until H2 has landed. Limit filing per day with a stored stamp or an interval option. Add a third departure: any task carrying the key, cancelled included, is never refiled. Make πR read its bound from the run record.

**2. The unobserved re-run happens on most observed passes, re-runs the whole module, and diverts real flakes from the flake ledger.**
- Where: A7.2, "the runner runs that module's test leg again, unobserved"; "the flake ledger, flake debt and the storm counter never see it"; A7.11 item 1, "Price: that re-run".
- Evidence (mine):
  - 29 of 49 detects were red, `orchestrator` in 22 of them. The median detect took 106 minutes (37 to 237).
  - Today a cleared test is offered as flake debt (`offline_lane_episodes.py::LaneEngine._cleared_debts`; the pass of `373dcb` shows `debts_offered`). Under A7.2 a flake that fails observed and passes the re-run reaches neither the ledger nor the debt list, and lands in table 3 as a tool defect.
  - A7.2 itself says a program that uses ptrace "fails under the tracer". One such test is known (HANDOFF §7), so its module is re-run at every observed pass. This is drafts6 finding 4, third bullet, again.
  - By arithmetic the re-run adds about 0.45 × 44% × (2.3 to 3.3) ≈ 0.5 to 0.65 CPU-hours a day (44% is the last critic's unreviewed share for `orchestrator`). That roughly doubles item 2's price.
- Fix, one of:
  - Narrow the re-run to the failed tests in the form `audit_run.py::select_runs` already has, whole module only when the session did not complete. Run a test flagged in k passes running unobserved from then on. State the diverted flakes as item 1's price.
  - Take the strict form: 2.9 to 4.2 CPU-hours a day, about one more audit's test legs against six audits a day. It removes I12, I13, the residual and the re-run logic. I would put this choice to Leo with these numbers.

**3. O6's every-pass parts go live at merge with no switch, and nothing says a runner-side failure leaves the audit's verdict alone.**
- Where: A7.16, "every switch is a hot-reloaded lane-command edit"; O6, "CPU per module for every pass … the store and the log directory outside the tree".
- Evidence: the lane runs the tree's `audit_run.py`, so these parts run at the first pass after O6 lands. `offline_lane_confirm.py::confirm` reads a non-zero exit that names no test as `DETECT_RED_NAMED_NO_TEST`: suppressions, then a fix task after two passes. I12 and I13 cover test outcomes only.
- Fix: add an invariant and a row. No failure of the store, the pass record, the shim build or the observer's start changes the audit's exit status or printed report; the pass goes on unobserved and says so. Or put every new part behind the option.

**4. "No verify's verdict or cost changes" is false as written, and the gate's own plugins are edited with no inertness rule.**
- Where: status line; the main-plan header text ("it changes nothing at a verify"); S14, "changes no merge verify (A7.2)".
- Evidence:
  - A7.7 is titled "Two changes to every test run". W2 and H2 change every verify's environment and can change verdicts, which is why they have a census.
  - Every conftest arms `df_verify_cache_plugin.py` (`conftest.py::pytest_configure`). `df_pytest_interception.py` is shared with the cost-class raiser (`df_pytest_cost_class.py`) at every gate session. O1 to O5 and X2 edit both.
  - O3 starts the observer "when the plugin's module is first imported", which is in every session.
- Fix:
  - Scope the sentence to observation and name W2 and H2 as the exception.
  - Add an invariant and a row: with the observation variable unset the plugin takes no monitoring tool id, registers no listener and hooks no spawn.
  - Add the variable to `df_verify_cache_plugin.py::_SESSION_ONLY_ENV`, so a nested session does not observe.

**5. The capstone's predicate is not a valid task, its window can become unsatisfiable, and it is chained to H2 without a bound.**
- Where: A7.10, "re-checked daily"; πC, "deterministic predicate with a delayed milestone"; "at least ten observed passes from those days".
- Evidence:
  - `docs/task-authoring.md` §5: `recheck_secs` is "forbidden … with a `delayed` or absent milestone". Without it exit 75 is `milestone_check_failed`. Task 13010 (delayed) has no re-check; task 12445 (dated) has.
  - A fixed fourteen-day window holding nine passes can never reach ten.
  - πC waits on H2, behind πW, W2 and πH. Those need a census on every remote host (substrate unverified, A7.12) with no failing test. S14 says "once stage 1 has fourteen days of data".
- Fix: make πC a dated predicate with `recheck_secs`, whose script finds the anchor itself and passes on "fourteen days elapsed and ten passes since". Open it at H2 or N days after ρO, whichever is first, with the report saying which.

**6. The observation switch waits for the census.**
- Where: σO prerequisites "O6, πT, σC"; "the root yaml X1 → σC → σO → σR → σX".
- Evidence: σC needs C1, which needs H1, W1 and F1. The edge is same-file order only, and A7.16 says of other plans that such files "are ordered by the scheduler's file locks, not by an edge". If C1 stalls on the remote-host step, nothing is ever observed.
- Fix: drop σC from σO, and σR from σX. Keep X1 before σC only if the content needs it.

**7. X2 cannot be built as listed.**
- Where: A7.9, "the `record-run` command with `verify_cache/record_run.py`, and the plugin's record mode"; "Not retired and not edited: the keyer, the replay plugin".
- Evidence:
  - `orchestrator/tests/_verify_cache_gate_fixture.py` makes its recordings through `record_run.run_record` and the record mode (its `record_tests` method).
  - `test_verify_cache_integration_gate.py`, `test_verify_cache_per_test.py` and `test_verify_cache_recording.py` use that fixture. The kept code would lose its only producer of recordings.
  - The ruling was "off until the rebuild lands", and stage 2 decides the keyer.
- Fix: keep the record mode and `record_run.py` until the capstone, so that X2 retires the enforcement mode only. Or list the fixtures and tests and say how they get recordings.

**8. The price of child tracing is put on the wrong base.**
- Where: A7.1, "tracing children with `strace`, 1.26 or more" in a sentence about "the CPU of an unobserved run"; A7.2 Cost, "plus 0.26 on the 38%"; A7.11 item 2; record §3, "the same run without it".
- Evidence: `tracing-pilot-result.md` Q2: every arm ran "recording on"; 771.2 against 613.9 seconds. The recorder as built costs 2.42 times an unobserved run, so against an unobserved base the increment is somewhere from 26% to about 62%. This is drafts6 finding 1, second bullet.
- Fix: say "1.26 times a run with the old recorder on". Give 0.6 to about 1.3 CPU-hours (by arithmetic), then add finding 2's re-runs.

**9. The census has no interval, no exit rule, and counts ordinary flakes against both switches.**
- Where: A7.7, "Once a day a lane command runs every module's suite"; "one that fails only with both counts against both"; "compares with the audit's unobserved result at that head".
- Evidence:
  - The lane has no daily cadence (finding 1). A census per pass adds a full suite, the heavy entries a second time and a remote verify to every pass.
  - If it exits non-zero printing pytest-shaped failures, `offline_lane_runs.py::command_runner` parses them and the lane files fix tasks against main.
  - A flake fails the both-on run and passes both single-variable re-runs, so it "counts against both". 59% of full runs have a failing test (mine), so πW and πH pass by luck.
  - On an observed pass, modules green under observation have no unobserved audit result.
- Fix: give the census its own interval option. Exit 0 unless it could not run. Re-run a both-on failure with both on before counting it. Keep the census off observed passes. Make the remote-host verify its own leaf.

**10. A7.1 and A7.11 list as ruled two things Leo put as questions.**
- Where: A7.1 "What Leo ruled … over the full closure … recorded without a recording pass of its own"; A7.11 "Ruled, and acted on in stage 1 … no recording pass of its own and a key over the full recursive closure".
- Evidence: the record quotes both as questions (§1.3) and marks position 1 "Open" and position 2 "Proposed by Leo and adopted". `result-successor.md` says the lead already moved the closure out of "Ruled" for draft 6. A7.10 lists the recording choice as stage 2's.
- Fix: move both to a line "proposed by him, adopted for measurement, not ruled".

**11. The closure rule is not the measured one, and the evidence report does not tie stage 1's figures.**
- Where: A7.5, "It starts from the names the executed functions load and do not bind, and the top-level statement that encloses each executed function"; "with the same reading of imports and the side statements of fewer files"; row 40, "`c.T`'s body"; status line, "`REPORT.md` tying each figure to its rule".
- Evidence:
  - `recursive-closure-pricing.md` §2: the measured rule also starts from "the names bound or referred to by top-level statements that ran a line in the test, and the names the side statements of executed files refer to". A7.5 hashes side statements and does not say whether their names are followed.
  - Bodies are cut out, so an edit to a method body of `c.T` does not move the key. Row 40 reads as if it does.
  - The staged `REPORT.md` has no line for `observe-at-verify/`, `recursive-closure/`, `fallback-burndown/` or `stage2-drafts/`. Its "A7.n" numbers are draft 5's sections.
- Fix: write the start set and the side-statement rule in full, or say what was dropped. Make row 40 say which part of `c.T`. Add a stage-1 index to `REPORT.md` with a note on its section numbers.

## Can be fixed at decompose

1. **X1, σC and σX each bundle a yaml edit with a reload.** A7.16's own rule makes them two tasks.
2. **"Each leaf is one mechanism" is false** for O6 (eight), C1 (five), F1 (code and a ratified contract) and O3. Give the shim's build one home in O5 (heuristic 11); O6 and the tracer's tests call it.
3. **Every new root module** (O1, O5, W1) must be added to the following, and the Modules column lists none of them:
   - `pyproject.toml`'s include list and the yaml's `lint_command`;
   - `orchestrator/tests/_verify_config_corpus.py`;
   - the copies in `orchestrator/tests/_verify_cache_plugin_fixture.py` and `tests/scripts/nested_pytest_session.py`;
   - for W1, the ten conftests and the pins in `tests/scripts/test_basetemp_git_isolation.py`.
4. **No leaf delivers the predicates' check scripts** (πT, πO, πR, πW, πH, πC). πT must read only the entry that holds the tracer's tests, and those tests must fail, not skip, when ptrace is refused.
5. **F1's first step is not a task agent's to do.** A lane command already reaches loopback services (`qdrant-integration`), so make the proof πR. O5's tests are of class `host`, so no task or merge verify runs them; say what its blocker asks for.
6. **R2:** the verified trees are `merge_verify.data.merge_sha`. Candidates that never landed can be pruned, so count the missing ones. **R3:** decode the per-file code in the decisions' order and check `enumeration_digest`.
7. **S14:** the two extra facts are computed in `merge_test_schedule/plan.py::_decide` and carried on `FileDecision`. Task 12427's declared files hold neither `plan.py` nor `model.py`. Cover "in progress" as well as pending and landed.
8. **Task 12738 is not about the keyer.** It is the agent-CLI guard wrapping `Popen.__init__`, which makes every `orchestrator` spawn one site. Fold it into the site rule (O4, R1) and do not park it behind the capstone.
9. **"Same key, different inputs"** between daily passes samples only keys that held for a day, and 72.3% of tests are on the widest key. Add an occasional second observed run at one head.
10. **Table 3's "failed observed and unobserved"** needs unobserved failures, which the pass record does not hold. Name the lane's run records as the source.
11. **Store size.** The pilot wrote 9.5 to 11 MB of function sets for 2,785 tests, so about 0.5 GB a pass and 15 GB at thirty days (mine). Decide open question 9 with that number. Mark a pass observed when it completes.
12. **Rows 28, 29, 42 and 50** need the report but are given to O1, O3, K1 and O6.
13. **A7.8:** `fused-memory` does not "leave" the widest key; 15.7% stay on it with the ten largest fixed. B0 should keep the `seams` parameter that the functions take. `test_async_httpx_leak_isolation.py` imports `_TRACK_SENTINEL`.
14. **θ1's page for test authors lands after H2.** Branches in flight meet W2 and H2 at their merge verify with no warning. Split the page out, ahead of W2.
15. **G5 and the manifest.** There is no integration-gate task, and the new plan file has no capability manifest; A7.12's unverified items need verdicts there. A report anchor of "the program and the path" is not a contract anchor shape.
16. **μC's text** must name the remote-host and deep-form design owed under the 2026-12-08 ruling 1, and the re-pointing of 7254. Cancel 11957 only after μC exists, so 7254's delayed anchor is never stamped. The commit route needs the same-day note about a busy queue.

## The design record, checked

| Item | Verdict |
|---|---|
| Rulings of 2026-12-07 | Complete. Ruling 3 omits "not the cache's two-leaks-in-seven-days rule". |
| Rulings of 2026-12-08 | Complete: seven, and the staging ruling verbatim. |
| Quotes | Four of 2026-12-08 (0.5/100, the recording question, the 10% and ratchet, the closure) are in no file I was given. Check them against the conversation. |
| Questions shown as questions | Correct in the record. Wrong in A7 (finding 10). |
| Position markers | Correct. Position 10's "dispatcher first" is the lead's, not ruled. |
| Corrections (72.3%, 46.8% to 67.6%, 2.9 to 4.2) | Present and match. |
| Other figures | Three errors: "one-second wait" should be up to five seconds; "28 to 421" should be 28 to 348; the 1.26 base (finding 8). The rest match. |
| The 12 and 16 findings | All 28 carried. The critic's five "understated" bullets are not. |
| Cancelling a gate | πW or πH abandoned releases W2 or H2 unproven. H2 cancelled releases πC. πC releases μC. μC releases 7254, 12825 and 12707. Say so once. |
| Task 7254 | Sound as a holding pattern only: it fires fourteen days after "design" is resolved unless re-pointed. |
| Redesign from it alone | Nearly. Missing: the pass marks themselves, what "admitted per test" means, the audit's flake rate, and stage 1's seven written-in items. |

## Checked and found correct

- Cleared tests go to the flake ledger in the deployed engine (dispositions 0.1).
- `config.py::VerifyCacheConfig` forbids extras; `git.offline_lane_commands` is hot-reloaded; a new command name needs no deployed code.
- The confirm appends ids, so the option goes before `--config`.
- The interception layer installs per kind, so a new kind is inert unless listened to.
- `curator_submit.py::submit_task_batch` and `shared/project_layout.py::main_checkout_of` exist as described.
- All four cache modes are `log`; `RECORDING_MAX_AGE` is 30 days.
- S14's G3 claims hold: the order in `_decide`, nine reasons, one reason per file.
- The decomposition is acyclic, with 38 rows.
- Every cited task exists with the stated status, and the dependencies of 7254 are as the brief says.
- The 0.6 to 0.9 arithmetic is right as arithmetic.
- No home, scratch or fleet path is in the three drafts. One scratch name is left in the staged evidence, in a regex in `observe-at-verify/analysis/load_attribution.py`.

## Not checked, and why

- Ptrace in an agent sandbox or the lane's environment, and a census on a remote host: no runs allowed.
- Leo's verbatim words of 2026-12-08: not in the folder.
- Whether any test pins the audit's command string or the recorder's yaml entry.
- B4's code beyond its docstring; the sites left to stage 2.
- The main plan's superseded items (decision 15, row 17, open question 4) and its I-numbers.
- `HANDOFF-decompose.md`, which appeared while I worked.
