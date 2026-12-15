<!-- Delta-critic seat, 2026-12-07. Findings on draft 3 of A7 (cache plan) and draft 4 of section 14 (schedule plan), as revised for the second critic's 28 findings, read against main 7081ca216a. Read-only work. One figure is mine (finding 5): a read-only script fed on standard input, nothing written to the scratch data. -->

# Delta critic: findings on draft 3 of A7 and draft 4 of section 14

The revision removed most of what the second critic found. It is not ready to rule on. Four findings change a decision or falsify a price that A7.11 puts to the owner. The largest: the price given for dropping the rotation-turn rule is wrong (the rule costs about nothing), and the item sits in the "written in" list although it changes the wording of the safe form the owner ratified; and decisions 2, 6 and 7 interlock in ways the table does not say, with one combination that has no path.

Paths are under `<main-checkout>` unless absolute. VC = `orchestrator/src/orchestrator/verify_cache/`. MTS = `orchestrator/src/orchestrator/merge_test_schedule/`. "A7" = `draft3-amendment-verify-cache-prd-A7.md`, "S14" = `draft4-amendment-rotating-schedule-prd-14.md`, "the dispositions" = `revision2-dispositions.md`, all in this folder.

**Missing or under-specified, and what I did about it.**
- The evidence folder (`plans/verify-result-cache-prd.evidence/`) does not exist yet. I checked the scratch sources it is to be assembled from (finding 19).
- The tracing pilot's result file now exists (`tracing-pilot-result.md`, written 19:00). I used it for one thing only: the logic of the figure in decision 8 (finding 3). I spent no finding on a pilot value.
- Tasks 12335, 12427, 12428, 12439 and 12446 are pending, so what they will build is read from their text and their declared `files`, not from code.
- Finding 5's figure is my own and unreviewed. Its rule is stated there.

## 1. Findings

### Severity A

**1. The price given for the rotation-turn rule is wrong, and dropping the rule changes the wording of the safe form the owner ratified. It is in the "written in" list.**
- Where: S14 rule 2, "It would force one more real run in every eight dispatches, about an eighth of the safe form's replay, for protection the bound already gives"; A7.7, "about an eighth of the safe form's replay"; A7.11 written-in 2, "a file on its rotation turn may replay (priced: an eighth of the replay)".
- Evidence:
  - The rotation period is the bound: `MTS/plan.py::_decide` calls `is_rotation_turn(state.path, snapshot.cursor, params.bound_main_moves)`; the schedule plan's config block says `bound_main_moves: 8  # ... also the rotation period`. The cursor moves once per dispatch (`MTS/state.py::advance_cursor`, "the first dispatch's cursor is 1").
  - A file that really runs on its rotation turn and is green is credited (schedule plan 6.3, the table). A credited run resets the count the bound reads (`MTS/plan.py::uncovered_moves`).
  - So with the rule a `VALUE` file really runs on one dispatch in eight and is never bound-due. Without it the file really runs when seven moves have passed uncredited, which is again one in eight. The rotation-turn run takes the place of the bound's forced run. It is not "one more".
  - Arithmetic, rule: share of dispatches on which the file may replay. With the rule: 7 of 8 dispatches. Without: the dispatches of 7 moves in 8. Both are 7/8. The dispositions say the same thing without noticing: "the 7/8 factor is the bound's; figures unchanged" (table row 27b). If dropping the rule changed nothing in A7.1's figures, the rule cost nothing.
  - `HANDOFF.md` section 2, ruling 2, records the safe form as "a replayed test never counts as a run; the cache never excuses a file from its rotation or bound turn". Section 6 step 2 of the same file made "replay must be off whenever the file's bound is due or it is its rotation turn" a severity-A requirement of the first revision.
- Why it matters: the owner is told that an item buys an eighth of the replay. It buys about nothing, and it is the one "written in" item that relaxes words he ratified.
- Fix: either keep the rotation-turn condition (free, and the safe form then reads as ratified), or move the item to the decisions table with the true price ("about nothing either way; the bound alone is enough for the guarantee; the rotation-turn condition spreads the real runs of a file over dispatches by its hash instead of bunching them at the bound"). Correct the three sentences.

**2. Decisions 2, 6 and 7 interlock, the table does not say so, and one combination has no path. The new gate δ3 asks for a ruling before the evidence the drafts say it needs.**
- Where: A7.11 decisions 2, 6 and 7; A7.16, rows δ3 and τ; A7.1, "Phase 2 observes at real verifies in `log`, which is the only count of wrong replays that no off-line report can give".
- Evidence:
  - Decision 2 ruled otherwise ("Leave both to the two milestones (μ1 and μ2)") with decision 7 as recommended ("when the next amendment is ruled, its decompose files these leaves"): there is no next amendment, so phase 3 is never decomposed, and μ2, a phase 3 leaf, never exists. The "otherwise" sentence "The safe form then switches on for local verifies alone" is true only if decision 7 is also ruled otherwise. δ3 ("carries the draft") then has no subject, and τ waits on it.
  - Decision 7 ruled otherwise with decision 2 as recommended: δ3 is "Filed only under the recommendation of Leo's decision 7", so no gate carries the next amendment to the owner.
  - δ3 "fires seven days after this decompose". The first priced report (μ1) fires fourteen days after ρ1 and π0, which sit behind seven serial code leaves, a redeploy and task 12433's chain. The `log` window (ρ2) is later still. So the ruling on the remote and deep designs is asked for before the fall-back table, the local share, the deep form's reach or any would-replay count exists.
  - `HANDOFF.md` section 2, ruling 2: the deep form is "decided by Leo once the schedule's observe-only data has priced it". Decision 2's row does not mention that ruling. Its recommendation moves the deep form's design ahead of the data; its "otherwise" is close to what he already ruled.
  - Decision 6's stated benefit is an earlier `log` window. Under the recommendations of decisions 2 and 7 nothing reads that window before μ1: δ3 comes first, and the fourteen days that count for the switch-on (π1) are "with κ15's probe live", which is after phase 3 is built. So "at once" brings forward what μ1 can show and nothing else. The row does not say that.
  - Decision 6 ruled otherwise: κ11 depends on μ1, yet μ1's text has the owner read "would-leaks", which then cannot exist.
- Fix:
  - State the dependencies between the three rows in one sentence each ("if 2 is ruled otherwise, 7 must be 'now'"; "if 7 is ruled 'now', the gate for the next amendment is filed alone and τ waits on μ2").
  - Say in decision 2 what he ruled on 2026-12-07 and what the recommendation changes: the design is brought forward, the switch-on decision still waits for the data.
  - Put δ3 behind what it waits for. Either behind μ1 (the ruling then has the report), or behind a task that produces the draft. A seven-day timer with "or says that there is none yet" is a reminder, not a gate behind its premise.
  - Say in decision 6 who reads the early window and when.

**3. Decision 8's figure does not measure what phase H buys.**
- Where: A7.11 decision 8, "Without it 'refuse until fixed' refuses nearly every test that runs `git`: in the pilot, 1 of 656 tests that start a child was recordable [PILOT]".
- Evidence, from A7.4's own breakdown: "Of the 456 between, 296 only probed paths that do not exist (ignored under A7.3) and 160 read a real file". A7.3 ignores "a probe that finds nothing, outside the repository" and the recorder clears `OLDPWD`, whatever is ruled on phase H. So without phase H 1 + 296 = 297 of the 656 are recordable, not 1. Phase H can add at most the 160 that read a real file, less those that read the account file, the orchestrator config or uv's directory. The pilot's own table gives 137 tests whose only real user file is git's (`tracing-pilot-result.md`, "Only-class-2 tests").
- This holds whatever the pilot's final values are: the "1" counts a class that another rule of the same draft already ignores.
- Fix: "Without it about 45% of the sampled tests that start a child are recordable; with it up to about 66% [PILOT]". Keep "refuses nearly every test that runs `git`" (about a third of the sample), which is true.

**4. The price of the split in decision 1 is 16, not 15, and it is not a bound.**
- Where: A7.11 decision 1, "a window can then hold up to 15 leaks before the schedule stops, against 8"; S14 rule 10, "seven replay leaks trip the per-test level at the eighth leak; the schedule then runs on to its own eighth".
- Evidence, by the rule as S14 words it ("`SCHEDULE` and `CACHE_REPLAY` leaks together ... reach `trip_count`. If the `SCHEDULE` leaks alone are fewer than `trip_count`, the trip returns only the cache's per-test level"):
  - Eight replay leaks and no schedule leak: the eighth trips the per-test level. The schedule then runs to its own eighth. Sixteen in the window, counted the way "8 without it" is counted.
  - A wrong replay made before the trip is found after it: on its file's bound turn up to seven moves later, or by the audit. Each is a new `CACHE_REPLAY` episode in the same window. So replay leaks are not capped at eight.
  - "A defect in a cache key cannot switch off the schedule" has an exception the row omits: an episode with a left-out file and a replayed test is `SCHEDULE` (S14 rule 9), and so is a no-cause search whose candidates mix the two.
- "If ruled otherwise" is incomplete. "Section 14 rule 10 loses three clauses" leaves out: S14 rows 52, 55 and 56; the mode table's sixth row; `Allowance.per_test_tripped` and S13's last clause; the re-arm paragraph; `mode_state`'s new fields.
- Fix: "the schedule's own leaks stay capped at 8; replay leaks come on top: 8 to trip the per-test level, plus any whose wrong replay was made before the trip and is found after it". Name the exception. List what else goes.

### Severity B

**5. Only three of the eleven fall-backs are priced, A7.5 says the fall-backs are priced, and the stated residual leaves out one route.**
- Where: A7.5, "Where the written rule differs from the measured row. Each difference can only lower the rate. The first is priced above"; the table row "once leaf κ0 ... 77.0% to 82.2%"; "Leaf κ0 removes the one site that widens a whole module"; "Residual, stated".
- Evidence on the price:
  - The priced rows apply "process wide" only (`fallback/fb.py::_reasons`: `computed_attribute`, `dynamic_namespace`, `computed_import`). The eight other rows are not in the price. The measured base follows one step and stops: `fn/fn.py::_add_followed` counts `followed_name_is_reexport` and keys the re-exporting import statement, nothing behind it.
  - I priced two of the eight, `re_export` and `unresolved_name`, on the same sample and pooling (addendum below). By the table's own definition they cost 0.2 to 0.3 points: 87.7% becomes 87.4%, and 77.0% to 82.2% becomes 76.8% to 82.0%. So the headline survives these two rows. The other six are still unpriced.
  - The count rule is a lower bound in two more ways than the draft says: it sees only calls by bare name (`getattr(...)`), not `monkeypatch.setattr(obj, name, ...)` with a computed name; and a lookup that a library makes from a string the test gives it (`mock.patch('pkg.mod.attr')`) is in no row of the fall-back table.
  - The high end of each range is not an upper bound: the static closure misses computed imports and plugins pytest loads by name.
  - "The one site that widens a whole module": after κ0 38% of `orchestrator` tests still fall back process wide (three validators in `orchestrator/src/orchestrator/config.py`, 63 or 64 tests each; `merge_lane/__init__.py`'s `__getattr__`, 30).
- Evidence on the residual:
  - Rule (d) is one import step. A followed defining statement that itself refers to a name its file imports is keyed by that import statement and no further. Example: the test runs `a.f`, which uses `b.K`; `b.py` has `from c import BASE` and `K = BASE * 2`; the test runs no function of `b` or `c`. Changing `BASE` in `c.py` changes what the test computes and moves no key. `re_export` does not cover it (`K` is defined in `b`), and `base_beyond_one_step` covers class bases only.
  - It is the miss for which A7.10 rejects another design ("misses definitions two imports away"), and "Residual, stated" does not list it.
  - Its price, if closed at the table's "file whole" grain (addendum): 87.7% becomes 84.6% pooled and `orchestrator` goes from 78.7% to 71.8%; after κ0, 74.8% to 80.0% pooled and 55.2% to 65.3% for `orchestrator`. I expect many of those references to be type annotations, which a narrower grain would not need to key; I did not check that or measure such a grain.
- Fix: write "the three process-wide fall-backs are priced above; `re_export` and `unresolved_name` cost a further 0.2 to 0.3 points; the other six are priced by the weekly report". Name the second-step route in "Residual, stated" with its price, and add it to μ1's candidates beside the side-statement patch (or add a fall-back row for a followed assignment or class body that refers to an imported name).

**6. A verdict that keyed no test has no marker, so the search answers "missing" for most landings.**
- Where: A7.8, "every merge verdict that keyed at least one test writes one marker row ... A verdict with no marker answers 'missing', and the search classifies unsettled"; I18; A7.14 `replayed_at`; S14 rule 9.
- Evidence: a remote merge verify keys no test at the verdict (mode table, eighth row; κ16 keys "afterwards, off the merge path", so it cannot write the marker "before the verdict returns"). `verify_host_policy: prefer_remote` makes remote the common case. A verdict under the per-test setting `off`, or one whose files hold no recorded test, also keys nothing. For each, `replayed_at` returns `None`, and a cause the search has found, whose verify really ran the test, becomes `UNSETTLED` instead of `RAN_AND_PASSED`. "An unsettled search records no cause" (schedule plan 6.8), so the fix task loses the landing the search had just found.
- Fix: the marker is written for every merge verdict while the per-test setting is not `off`, by the dispatcher, with the fact it records ("no test could replay here" for a remote, a `KeyOnly` or a `NoSchedule` verdict). A verdict under `off` answers "did not replay" from the setting on its event. Add a row: the cause landing was verified on a remote host.

**7. `by_reason` contradicts the one definition of a would-replay, and the deep form's reach has no producer at a real verify.**
- Where: A7.0, "A *would-replay* is a key match ... in a file that would allow replay"; A7.14, "`by_reason` ... nine reasons"; row 53, "would-replays in two files of different run reasons"; ρ2's signal; S14 rule 12, "give, from real data, the share of rotation-turn and bound-turn test-seconds in unchanged files".
- Evidence: a file allows replay only when its run reason is `VALUE` (S14 rule 2; `MTS/model.py::RunReason` has nine values). By the definition a would-replay exists under one reason. Row 53 cannot be made green. Key matches in `ROTATION` and `BOUND` files, which are what the deep form would act on, are counted by no producer; the weekly report can only simulate them from recordings, as `fn.py` did.
- Fix: the event tallies key matches by run reason (all nine); a would-replay is the subset in a file that would allow replay. Reword row 53, ρ2 and A7.9's first producer.

**8. Leaf κ16 as written may store nothing once the schedule is on, has no redeploy, and is more than observation.**
- Where: A7.7, "it stores a pass for each passing test of a module leg the remote admitted"; A7.16 κ16, "leaf, after the next redeploy: a `merge_verify` event whose runner is a remote host carries would-replay counts"; A7.11 written-in 8.
- Evidence:
  - "Admitted" is the remote's module-level admission (`VC/recorder.py::ReportedUnit.admission`, used as given by `::_admission`). S14 rule 4 makes a merge-role module test unit "a cache miss with reason `scheduled`" that is "not recorded" while the schedule is `on`, and task 12446's text does it through the never-cache argument. The dispatcher refuses a never-cache unit "whatever the runner admitted" (`VC/recorder.py::CacheReport.record`). So if κ16 reads the settled record, no remote leg is admitted from the schedule's turn-on and κ16 stores no pass: it works only in record-only. If it reads the remote's raw report, the answer depends on where task 12446 puts the refusal (it declares both `verify_cache/policy.py` and `verify_runner.py`), which is not built. The draft does not say which.
  - A7.16's own delivery form is "code the orchestrator imports gets one deliberate redeploy ... with a confirmation". κ16 edits `verify_runner.py` and has no ν leaf. Its signal waits for whatever redeploy comes next.
  - The counts are made after the verdict has returned, so they cannot be on that verdict's `merge_verify` event.
  - The passes are real entries in the one pool (the plan's decision 18). After σ3 a pass earned on a remote host replays in a local verify whose toolchain identity is equal. That follows the 2026-11-14 ruling for module units; for test units it is new and "observed in `log`" does not say it.
- Feasibility otherwise holds: the remote's toolchain inputs do arrive in the unit keys (`VC/toolchain.py::ToolchainFingerprint.as_inputs`, `verify_runner.py::RemoteRunner._settled`), the remote plans against a clean working copy (`VC/replay.py::_decide_all`), and a flake-rescued test sits in a red leg the remote did not admit.
- Fix: define κ16's admission without the module unit's cache admission (a per-leg "ran to completion" fact, which is already listed as a requirement of the remote amendment; until it exists say plainly that κ16 stores passes only while the schedule is record-only). Give κ16 a redeploy leaf or put it in ν2's bundle (task 12332 is on σ2's path already; only 12335 is added). Name the event that carries the counts. Split written-in 8 in two and say that the stored passes will replay locally.

**9. "The last completed run" is not defined for an `incomplete` run, and three rules read it.**
- Where: A7.2, "`skipped` (the last completed run is less than a day old)"; A7.6, "While the recorder's last completed run is more than two days old"; A7.9 mark 5; A7.4, "two to three hours of wall time when each gets a core. Wall limit: four hours, then `incomplete`".
- Evidence:
  - If `incomplete` is not "completed": a recorder that keeps hitting the wall limit is never skipped, so it runs in every lane pass for up to four hours, which is what task 13119 switched off; replay never starts; mark 5 answers "not yet" until the runner's stall cap.
  - If it is: files not reached can be more than two days stale while the rule reports the recorder live.
  - The wall estimate is optimistic by the recorder's own history: as built, about 4.7 to 6.5 CPU-hours took 1.5 to 4.7 hours of wall time (second critic, finding 14). 7 to 12 CPU-hours at four processes is 1.75 to 3 hours only when each has a core, on a host whose verifies queue.
  - The rule is per run, not per test. A test that today's run reached and did not record (now refused, or red under recording) is exactly a test whose dependencies changed. Nothing says its old recording is dropped; `VC/recording.py::liveness` keeps it for 30 days.
- Fix: one definition ("a run that ended `complete` or `incomplete`" for the once-a-day rule; "no recorded file's recording is older than two days" for replay and mark 5). One sentence and a row: a run that reaches a test file replaces every recording of that file, so a test it did not record has none.

**10. Phase H is under-specified in five ways a builder would hit.**
- Where: A7.4 last bullet; A7.16 ω1, ω5, ω6; decision 8, "delivered like the working-directory change".
- (a) Scope. ω1 calls it a fixture. A function-scoped fixture does not reach work done while a file loads or in the setup of a session fixture, and A7.4 charges exactly that work to every test of the process (the shared parse joins 26 files). The home and git masking have to be set for the session, before collection. "A test's home is not empty" then needs a meaning for the second test of a session.
- (b) The existing guard works against it. `df_pytest_isolation.py::_df_git_env_hermetic` deletes `GIT_CONFIG_GLOBAL` and `GIT_CONFIG_SYSTEM` at every test's setup and again at teardown. No ω leaf lists `df_pytest_isolation.py` or that fixture's tests. `XDG_CONFIG_HOME` and `/etc/gitconfig` also carry git configuration and are not named.
- (c) What breaks, not named: commits in tests that rely on the user's identity; `init.defaultBranch`; the user's global ignore file changing `git status` output; uv's managed interpreters and its config file (only "caches" are named); npm and pyright caches; ssh; the agent CLI's settings (decision 3 says 7% of `shared` tests read them).
- (d) What the census sees. It runs "every module's full suite ... compared with the audit's run", which is the gate's selection on the dispatcher. It does not run the `large or host` lane commands (`dark-factory-orchestrator.yaml`, the seven `cost-class-off-gate-*` entries), a remote verify host (most merge verifies) or a task agent's sandbox. The switch is their first test.
- (e) The comparison. A test that fails only with both variables on is in neither variable's list, so ω3 and ω5 both pass and both switches land. A module with no completed audit run at that head (task 11848: `shared` times out) has no baseline and passes vacuously. A flake is filed as a site.
- Fix: say "set for the session"; add `df_pytest_isolation.py` to ω1 or ω6 with the rule for `GIT_CONFIG_GLOBAL`; name the list in (c) as the census's expected classes; run the census's variables through the lane's `large or host` commands and through one remote verify before ω4 and ω6; a both-on failure counts against both predicates, and a module without a baseline answers "not yet"; the second switch's predicate reads a census taken after the first switch landed.

**11. The leak probe needs trees the lane does not have, and three cause classes have no test.**
- Where: A7.8, "It records the test at the first red commit ... And it records the test the same way at the commit of the dropped recording"; "a lane step re-runs the probe at a commit containing the fix"; A7.4, "leak probes and the weekly report are minutes"; A7.9 mark 3.
- Evidence: the lane has one persistent worktree, reset to main's head at each pass (`offline_lane.py::OfflineLaneWorker._run_once`, `git_ops.reset_persistent_offline_deep_worktree`). A probe needs two or three other commits, each with an environment that matches its lock file, and records the test's whole process (26 files for a test of the shared parse). That is the second worktree A7.18 question 13 prices for the recorder and declines.
- The probe's process is not the gate's shared worker, so a `shared_state` cause does not reproduce in it. The draft gives the test for `stale_recording` and the tool classes, and none that separates `shared_state`, `not_code` and `unexplained`. Mark 3 fails on `unexplained` and passes on `not_code`, so whichever the builder chooses decides whether the switch-on check passes.
- A would-leak is not a demotion, and the store's rows are per demoted test. Where a would-leak's probe result lives is not said.
- Fix: say how the probe gets its trees and environments and price it; write the rule that separates the three classes (or merge `not_code` into `unexplained` for mark 3); name the table for would-leak probe results.

**12. The return rules do not prove what they say, and the limit on repeats is not a limit.**
- Where: A7.8, "the key from that recording differs between the leak's last green and first red commits, which is the mechanical proof that the fix covers it"; "the test file or a conftest of its chain differs"; "A test demoted a third time returns only by the test rule".
- Evidence:
  - Last green to first red is a range of up to eight moves. At the measured rate (12% of keys move per merge verify, A7.5) some keyed input changes across eight landings with probability 1 - 0.88^8, about 64%, for any recording, fixed or not. The proof needs the two trees of the wrong replay itself: the tree the replayed pass was earned at and the verdict it replayed at. The demotion row holds the second; the consumed row's entry holds the first.
  - The test rule is met by any edit to the test's file or to any conftest of its chain, the root one included, once the cause task is closed. For a cause fixed elsewhere (a helper, product code, lane hygiene for `listing_residual`) the only way back is such an unrelated edit.
  - After the third demotion nothing counts further ones. The fourth and fifth return by the same weak rule. INV-4's "alarm" (A7.19 G7) is the seven-day escalation, whose receiver can do nothing: no function writes the store on a person's behalf.
- Fix: compare the key at the replayed pass's tree and at the replay's verdict; make the test rule read the test's own function and fixtures (`source_model` can); at the third demotion give the test the owned opt-out and one level-1 escalation naming it.

**13. δ3 can fire empty, and τ's protection rests on a step nobody is bound to take.**
- Where: A7.16 δ3, "carries the draft, or says that there is none yet"; τ, "δ3, whose decompose adds μ2 before δ3 closes".
- Evidence: a pure gate is done when it is resumed (`docs/task-authoring.md` section 5, the "pure gate" row). The usual order is rule, commit, decompose. If δ3 is resumed at the ruling, τ has no open dependency and fires; task 7254 has already fired once on a false premise (its details, 2026-12-06). Nothing mechanical holds δ3 open through the decompose.
- Fix: τ depends on a predicate with a re-check ("a task tagged as the leak review exists and is done"), not on δ3. See finding 2 for δ3 itself.

**14. μ1 lists evidence it has no edge to, and prices the recorder before phase H.**
- Where: A7.16 μ1, "He reads ... the safe and deep forms' reach, and would-leaks"; prerequisites "ρ1, π0".
- Evidence: would-leaks need ρ2. σ1 and ρ1 do not wait for ω6, so the first reports are made while every test whose child reads the user's git configuration is refused.
- Fix: under decision 6's recommendation μ1 depends on ρ2 as well (or its text drops would-leaks); the report states whether phase H was live for each run.

**15. Two protective restrictions are written in without a price.**
- Where: A7.11 written-in 3 and 4.
- Evidence: the standing ruling is that a protective restriction is priced before it is adopted. Item 3 has no figure for replay lost while the recorder is late (and finding 9 shows it could be most days). Item 4 has no figure for the share of merge verifies that pass no book or have no plan. The schedule's readout prints the second ("the share of plans that were unavailable"); nothing prints the first.
- Fix: one line each, or "not measured; the weekly report prints it".

**16. The mode table has a cell the contract cannot express, and rows that overlap.**
- Where: A7.7 table, fifth row ("`log`, because the stop rule tripped the schedule ... As the record-only row: nothing replays"); seventh to ninth rows ("Any mode"); A7.14 `Allowance`; S14 rule 2 third bullet and S13.
- Evidence: `Allowance` carries `per_test_tripped` only. When the schedule is tripped the per-test level is not, the shadow plan still marks `VALUE` files as allowing replay, and the setting is `on`. Nothing tells the cache not to replay. "Any mode" in the seventh row contradicts the first row for a train's verify while the schedule is off (keyed, or not keyed). S14 rule 2 and S13 fold "tripped", "plan unavailable" and "no book" into the per-file predicate, while rule 10's re-arm needs "would allow replay" to stay true while tripped.
- Fix: `Allowance.may_replay: bool` with a reason, set by the dispatch; one line of precedence over the rows; S13 keeps the file's two conditions and names the three dispatch conditions apart.

**17. Leaf κ5 lands without its tests having run anywhere.**
- Where: A7.12, "every test that needs the tracer is of cost class `host` and runs on the offline lane, never at a gate"; A7.16 κ5, "intermediate → κ6; rows 34 to 38, 65".
- Evidence: a `host` test is deselected at task and merge verify (`docs/test-cost-classes.md`, "Keeping large and host off the gate"). Whether ptrace works in a task agent's sandbox is "not verified" (A7.19 G3). So the agent that writes the tracer may be unable to run it, the gate does not, and κ6 and κ7 build on it before the lane's first pass reports.
- Fix: κ5's first step probes ptrace in its own sandbox and stops with a blocker if it is refused; a predicate between κ5 and κ6 waits for a green pass of the lane's `cost-class-off-gate` entry at a head containing κ5. The same for the probe in κ15.

**18. Three pass marks can fail, or pass, for the wrong reason.**
- Where: A7.9 marks 2, 5 and 6.
- Mark 6: the baseline is "the fourteen days before the recorder was switched back on". Lane run records are pruned after 60 days (`offline_lane_records.py::RECORD_RETENTION`), and phase 3 is later than that. If σ1 lands within fourteen days of 2026-12-07 the baseline includes days on which the old recorder ran in every pass. Passes per day also follow the landing rate, so a quiet fortnight fails the mark.
- Mark 5: "no row ... lacks an owner task" fails while a row waits behind the cap of ten new tasks a run. That is "not yet", and it would escalate.
- Mark 2 counts settled would-leaks only, so it passes while red would-replays of the window are unsettled.
- Fix: ρ1 stores the baseline; state mark 6 as the audit's lag behind landings, not passes per day; "not yet" for a row not yet filed and for an unsettled red would-replay.

**19. The evidence folder: what the lead would have nothing to put in, and what it must not put in as it stands.**
- Where: A7 status block, "the scripts that define the key rule and its prices are in that folder"; A7.5, "Its definition is the code that was measured: ... `fn.py` ... and `srcmodel.py`".
- Evidence:
  - Ten of the thirteen scripts under `fn/`, `fallback/` and `strict/` hold a home path (`fn/fn.py`: `FN = Path('<scratch>/fn')`). Committed as they are they break the ruling on instance paths; edited, they are no longer "the code that was measured".
  - They need 190 MB of scratch data and the scratch clone, which the folder will not hold. They are a record, not a runnable definition.
  - The rule's import resolution ("the file the import names") is in `fn/closure.py::ImportGraph`, which A7.5 does not cite. An import it cannot place is treated as third-party, with no fall-back reason and no count.
  - Figures with no script or file behind them: 87.6% and 16% in A7.10 (computed ad hoc from `fn/inv.npz`, first revision); 39 of 96 (the design memo says "about 57 of 96" and names no source); 78 files and 26 files (greps); 4.3 KB (a read of the live registry).
- Fix: commit the scripts with the path lines changed and say so in the report; cite `closure.py`; add a fall-back reason for an import that resolves to nothing known; write the five figures' rules into the report or mark them "not reproducible".

**20. The same-file paragraph's count is wrong.**
- Where: A7.16, "One pair has no edge by decision: κ8 and the schedule's task 12446 both touch `config.py`"; S14, "Why task 12446 needs no edge".
- Evidence, from the tasks' declared `files` (task store, read-only): task 12435 also declares `config.py`; `verify_runner.py` is declared by 12335, 12439 and 12446 and edited by κ14 and κ16; `verify.py` by 12439 and κ14; `harness.py` by 12427, 12435 and 12446 and edited by κ10; `cli.py` by 12428 and 12435 and edited by κ2; 12446 declares `verify_cache/policy.py`, `OPERATIONS.md` and `plans/verify-result-cache-prd.md`. Inside the plan: σ1, ω2, σ2 and ω7 all edit the same list in the root yaml and only σ1 and σ2 are ordered; ω4 and ω6 edit one root module; every code leaf edits `OPERATIONS.md`.
- Leaving κ8 and 12446 without an edge is right: the other direction would hold the recorder behind the schedule's whole phase B. But the rule should be stated once for every cross-plan pair ("ordered by the scheduler's file locks"), and the pairs inside the plan need real edges (`.claude/skills/prd/project.md`, "must be serialized by real `add_dependency` edges").

### Severity C

**21. Smaller points.**
- κ0 is feasible without weakening the guard: each seam carries a read and a write that name the attribute (`import orchestrator.verify as v; v._run_cmd`), which looks the module up at each call as `importlib.import_module` does. A `from ... import` would freeze the value and defeat the guard; say so in the leaf. `SpawnSeam`'s shape changes, and `orchestrator/tests/test_spawn_seam_guard.py` builds seams by module name for a throwaway module. After κ0 every `orchestrator` test's key holds `orchestrator/verify.py`'s side statements and `_run_cmd`'s defining statement; "seam-guard file out" prices that at nothing.
- A7.4 says a shared worker imported 1,141 repository modules; A7.5 says 2,318 files. The second is the shard's 2,263 imported files (test files included) plus 54 Python files read as data.
- 39/96 of 1.09 to 3.28 is 0.44 to 1.33; "0.4 to 1.2" comes from the rounded 1 and 3.
- In record-only a `VALUE` file is credited at every move, so it is never bound-due: the `log` window counts would-replays on 8 moves in 8, and mark 4 reads about a seventh high. Mark 4's seconds are the recorder's (alone, observed, traced), not the gate's.
- Nothing forces `RULE_VERSION` to change when the rule changes. A test that pins it to the model's output on a small corpus would.
- The demotions store is read at every verify; an unreadable store is not among I12's "no replay" cases.
- "What gives way is the audit": so do the lane's other nine commands, the red path's rechecks, and the tracer's own tests, which run nowhere else.
- ρ2's signal needs a weekly report that exists only every seventh day; ω6's needs a record run and has no edge to ρ1; ν1's waits for a local merge verify under `prefer_remote`.
- The first phase's sentence "One leaf changes what a verify does: κ8": κ1 changes how a recorded listing is keyed, which the deployed keyer applies to the 385 old recordings after ν1. In `log`, so harmless.
- A7.19 META, "each of the eight decisions changes named leaves only": the table names no leaf for decisions 1, 3, 5 and 8.
- A7.13 keeps tasks 12710 and 13026 "parallel". Both edit `df_verify_cache_plugin.py`, which κ1, κ4, κ5 and κ6 rewrite.
- The decline paragraph names σ3, ρ3 and μ2; after the later decompose τ hangs on μ2, so cancelling μ2 fires τ. τ's text handles 7254, but say it there.
- The false-alarm rate of the two-orders check compares two runs "in the same order" on different days, so it also counts real changes.
- Decision 3's closed list is narrower than the list the pilot's 457 was counted under (`/etc/passwd` 55 tests, `/etc/ssl` 114, `/etc/hosts` and `/etc/resolv.conf` 30 each in `tracing-pilot-result.md`).
- "Whose caller passes no known-red book": before task 12439 no caller passes one. The named callers make the row buildable; say "the train, the solo re-verify and the gate re-verify, which take no selection".

### Addendum to finding 5 (my measurement)

Scripts: read-only, fed on standard input, built on `fallback/fb.py` as `fb2.py` is; they read `fallback/flags.npz` and wrote nothing. Sample, pooling and base as A7.5's table (2,096 tests, 238 merge verifies, base 87.7%). A file in the set below is keyed by object id: the test's key also moves when the file changed at that merge verify.

- **Strict reading (the table's `re_export` and `unresolved_name`).** For every name the key follows into another file (the union of what `fn/fn.py::follow` returns for the test): if that file itself imports the name, the chain is chased to the defining file and every file past the first step joins the set; if the name is not a top-level name of the file, the file joins the set.
- **Wide reading (the second-step route of finding 5).** The same chase for every name in a followed file's closure that the file imports, not only the followed name.

| Tests whose key does not move | Pooled | `orchestrator` |
|---|---|---|
| base, no fall-backs | 87.7% | 78.7% |
| strict reading added | 87.4% | 78.5% |
| wide reading added | 84.6% | 71.8% |
| after κ0 (A7.5's row), worker to closure | 77.0% to 82.2% | 59.8% to 70.0% |
| after κ0, strict reading added | 76.8% to 82.0% | 59.7% to 69.9% |
| after κ0, wide reading added | 74.8% to 80.0% | 55.2% to 65.3% |

Share of tests with at least one file in the set: strict, 69% pooled (every `orchestrator` and `fused-memory` test, through one conftest import each: `orchestrator/tests/_tree_scan.py` and `shared/src/shared/project_layout.py`); wide, 90% pooled, with a median of 32 files for an `orchestrator` test (`orchestrator/src/orchestrator/config.py` and `verify_evidence.py` are in every one). Unreviewed. The wide figure is a lower bound on its set: a followed file that the test also executes was skipped as a starting point.

## 2. The second critic's findings, re-judged

| # | Finding | Verdict | Why |
|---|---|---|---|
| 1a | Price the fall-backs | Partly removed | The three process-wide rows are priced and my check of `fallback/results.json` and `results2.json` reproduces every figure. Eight rows are not, and the text says "priced" (finding 5) |
| 1b | A leaf for the widest sites | Removed | κ0 is feasible (finding 21). It covers one file; 38% of `orchestrator` tests still fall back |
| 1c | A narrower grain | Removed | Import surface instead of object id gains 0.3 to 0.7 points, as stated. The soundness argument is right against `VC/keys.py::_ImportSurface` (it cuts `FunctionDef` and `AsyncFunctionDef` bodies to a docstring or `pass`, nothing else), with the stated residual |
| 1d | "Half can replay" for `orchestrator` | Partly removed | A7.1 says so "until leaf κ0 lands". After κ0 it is still 59.8% to 70.0% by count before the unpriced rows |
| 2 | Imports missing from the rule | Removed | "or an import statement, each for the names it binds"; row 41 |
| 3a | The local share | Removed | A7.1 second bullet; S14 "Rough size". 1.2 is 1.3 unrounded |
| 3b | Local first is a precondition | Removed, new defect | Decisions 2 and 7 interlock and δ3 is early (finding 2) |
| 3c | Report the local share | Removed | A7.9, μ1 |
| 4a | The window chained behind 12446 | Removed | Graph below. κ12 has no edge to 12446 |
| 4b | Turn or drop the edge | Removed, new defect | Dropped, rightly. The count of un-edged pairs is wrong (finding 20) |
| 4c | Split ν2 | Removed | ν2 (κ11 to κ14), ν3 (κ15, C4) |
| 4d | Decision 6 with real dates | Partly removed | The chains are right (eleven leaves; 12433 waits on six tasks, a redeploy and its confirmation). The benefit is overstated (finding 2) |
| 5a | One unit | Removed | The episode, in A7.8, I23, S14 rule 10, rows 55 and 51 |
| 5b | The split's price | Partly removed | Stated, as 15. It is 16 and not a bound (finding 4) |
| 5c | The episode's class | Removed | S14 rule 9. The mixed case counts as `SCHEDULE`, which decision 1 should say |
| 6 | Replay tied to a live recorder | Removed, new defect | A7.6, I12, row 52, table row 6. "Completed" is undefined and the rule is per run (finding 9) |
| 7 | The strict rule's reason | Removed | The sentence is gone from A7.10; A7.6 and S14 rule 12 say "not decided" |
| 8 | Evidence under a home path | Partly removed | No home or scratch path in either draft (by script). The scripts themselves hold them, and five figures have no file (finding 19) |
| 9a | ν1 before κ7 | Removed | ν1 depends on κ7, κ8, κ10 |
| 9b | A new table with a format number | Removed | A7.14, I21, row 43 |
| 9c | The phase 1 sentence | Removed | One small inaccuracy (finding 21) |
| 10 | Two demotions for one failure | Removed | "Idempotent on state"; I19; row 56 |
| 11 | A task cannot write the registry | Removed, new defect | Mechanical now. The escalation that replaces the person has no action (finding 12) |
| 12a | Stuck after a fix in the test | Removed, new defect | The "returns when" column. The test rule is met by any edit (finding 12) |
| 12b | No reader after μ2 | Partly removed | The seven-day escalation exists and can do nothing |
| 12c | The probe's test for `stale_recording` | Removed, new defect | Written. It needs trees the lane lacks, and three classes still have no test (finding 11) |
| 13 | A replay inside a batch | Removed, new defect | Mapped through `main_move`; row 57. A verdict that keyed nothing is "missing" (finding 6) |
| 14a | A budget | Partly removed | Stated, and implementable: `LaneCommand` has no interval, so the command skips itself; the lane's run limit is 8 hours (`config.py`, `offline_lane_run_timeout_secs`), above the four. The wall estimate is optimistic and "completed" is undefined (finding 9) |
| 14b | Census once a day | Removed | ω1 |
| 14c | Audit passes per day | Removed, new defect | The baseline (finding 18) |
| 14d | A worker of its own | Removed | Priced as question 13 |
| 15a | Start routes | Removed | Checked on CPython 3.13.9: `multiprocessing.util.spawnv_passfds` calls `_posixsubprocess.fork_exec`; `subprocess` binds it as `_fork_exec`; the fork method calls `os.fork`. Three uses of fork or a process pool in the repository, so refusing is cheap |
| 15b | The exit line | Removed | The lock; row 36 |
| 15c | The child's view | Removed | I24; row 37 |
| 15d | The user's git configuration | Removed, new defects | Phase H (finding 10); its price (finding 3) |
| 15e | Where the tracer's tests run | Removed, new defect | `host` class. κ5 then lands untested (finding 17) |
| 15f | Programs that fail when traced | Removed | A7.4; row 38 |
| 16 | `declare_read` | Removed | Gone from A7.4, A7.14, A7.15, A7.19; named as dropped |
| 17 | The union lasts a day | Removed | The mark persists; I22; row 40 |
| 18a | No figure by reason; the cap | Removed, new defect | `by_reason` contradicts the definition (finding 7). Rows from settled units: removed |
| 18b | "The only producer" | Removed | Three producers, one figure each |
| 18c | Seconds for mark 4 | Removed | The recording's duration (biased high, finding 21) |
| 19 | Marks tied to the key | Removed | The rule version, on the recording and the event; mark 1; row 44 |
| 20a | Table against contract | Removed | Three types |
| 20b | Missing rows | Removed, new defect | Rows 4 and 7. Row 5 has no carrier and rows overlap (finding 16) |
| 20c | `per_test_spec` | Removed | Scheduled runs only; row 51 |
| 21 | κ12 needs the book | Removed | The armed set is a parameter, empty until C4 |
| 22a | 7254 on a false premise | Partly removed | τ's text is right. τ's own prerequisite is fragile (finding 13) |
| 22b | The decline path | Partly removed | Names σ3, ρ3, μ2 |
| 23 | μ1 with no producer | Removed | π0. μ1 still lacks ρ2 (finding 14) |
| 24 | Catches without exposure | Removed | "Counts neither" |
| 25 | The contract | Removed | Steps 1 and 3; two departures as one amendment in κ10; written-in 6 tells him |
| 26 | "The whole file" in a shared process | Removed | "Every test of the process"; row 39 |
| 27a | "Within the bound" | Removed | |
| 27b | The rotation-turn rule unpriced | Removed, new defect | Dropped on a price that is wrong (finding 1) |
| 27c | λ on "not yet" | Removed | A daily re-check; the runner's stall cap (30) bounds it. It needs a `dated` milestone to re-arm (`docs/task-authoring.md` section 6); say so at decompose |
| 27d | ρ1's signal | Removed | |
| 27e | The `PYTHONPATH` entry | Removed | |
| 27f | Demotions lost with the registry | Removed | Their own store; row 57 |
| 27g | Rows kept 32 moves | Removed | |
| 27h | The task role's cost | Removed | Rests on "a task verify runs changed test files ... and guard files", which I did not check |
| 27i | θ2 | Removed | |
| 27j | Mark 2's denominator | Removed | |
| 27k | The marker's owner | Removed | Row 66 |
| 27l | Length | Removed | 1,073 lines |
| 28 | Language | Removed | Labels are glossed where first met |

**The graph** (an arrow reads "must be done before"). κ7 → ν1, κ11. κ8 → ν1, κ11. κ11 → κ12 → κ13 → κ14. 12427, 12428 → κ14. κ14 → ν2 → σ2 → ρ2. ν1 → σ1 → ρ1. ρ1 → σ2, μ1. 12433 → π0. 12427 → π0. π0 → σ2, μ1. δ3 → τ. Task 12446 has no edge to or from a cache leaf. It is acyclic. Gates that can fire on a false premise: δ3 (empty), τ (if δ3 is resumed before the later decompose), μ1 (would-leaks with no ρ2). The other new edges are sound, and none of the dropped ones was needed.

## 3. The decisions put to Leo, checked

**Written in unless he objects.**

| # | Item | Can a reader rule on it | Price and benefit | Hidden change of a ruling |
|---|---|---|---|---|
| 1 | One leak is one episode | Yes | Not said: thirty wrong replays from one landing count once, so the per-test level trips later than a per-test count would | No. It fixes the unit of his ruling 3 |
| 2 | A file on its rotation turn may replay | No | Wrong: it buys about nothing (finding 1) | Yes. It relaxes "never excuses a file from its rotation or bound turn". Make it a decision, or keep the rule |
| 3 | Replay stops when the recorder is two days late | Yes | None given; "completed" undefined (findings 9, 15) | No |
| 4 | No replay without a book or a plan | Yes | None given (finding 15) | No |
| 5 | The guard is rewritten | Yes | Right for the file; say that 38% of `orchestrator` tests still fall back | No |
| 6 | The recorder joins the contract | Yes | Right | It amends a contract he ratified; it is said plainly, which is enough |
| 7 | The marker names an owner | Yes | Right | No |
| 8 | Demotions in their own store; remote verifies observed | Two items in one | The second stores passes that later replay locally, and may store none once the schedule is on (finding 8) | No, but "observed" undersells it |
| 9 | Its own file; evidence committed | Yes | Finding 19 | No |
| 10 | Task 12446 gains no dependency | Yes | Right | Already ruled in effect ("the schedule's turn-on is not held"). It could move to "Ruled" |

**Still his.**

| # | Stated so that he can rule | Recommendation's benefit and price | "If ruled otherwise" complete | Already ruled |
|---|---|---|---|---|
| 1 | Yes | Price wrong: 16, and not a bound; "cannot" has an exception (finding 4) | No: three clauses named; rows 52, 55, 56, table row 6, `per_test_tripped`, the re-arm paragraph also go | No |
| 2 | Not without knowing decision 7 | 0.4 to 1.2 is right (1.3 unrounded). The row omits that the ruling is asked for at day seven, before any data | No: "μ2" does not exist unless decision 7 is also ruled otherwise | Partly: he ruled that the deep form is decided once observe-only data has priced it |
| 3 | Yes | 17% and 7% are carried from the brief, unchecked. The closed list is narrower than the pilot's (finding 21) | No leaf or sentence named (A7.3's rows, A7.2's first table, phase H's ground) | No |
| 4 | Yes | Right. Moot until phase 3 is filed; the marks have defects (finding 18) | Yes | No |
| 5 | Yes | Right; "amends decision 15" is right | Yes | No |
| 6 | Yes | Counts right: κ1 to κ7 and κ11 to κ14 are eleven; 12433 waits on 12427, 12428, 12332, 12429, 12430, 12432, the redeploy 13006 and its confirmation 12431; no timer in the chain. The benefit is overstated: nothing reads the early window before μ1 | No: under "wait", μ1's text still lists would-leaks | No |
| 7 | Yes | Right, and A7.19 G1 states its cost | No: δ3 is then not filed and τ waits on μ2; said in A7.16 only | No |
| 8 | Yes | Wrong figure (finding 3). "Delivered like the working-directory change" understates it (finding 10) | No leaf named | No |

**Numbers re-derived.** A7.1: 2.5 x 1/2 x 7/8 = 1.09; 7.5 x 1/2 x 7/8 = 3.28; 19 - 1.1 = 17.9 and 19 - 3.3 = 15.7; 19 - (2.5 + 12)/2 = 11.75; 23 x 1/2 x 7/8 = 10.06 and 28 x 1/2 x 7/8 = 12.25, so 27.9 and 25.7; 38 - (23 + 10)/2 = 21.5; 39/96 = 0.406. All as written, with 1.2 for 1.33. A7.4: 3.70 x 0.63 x 1.5 = 3.5 and 3.70 x 0.88 x 2.4 = 7.8; x (1 + 0.26 x 0.38) = 3.8 and 8.6; x 15/14 = 4.1 and 9.2; + 3 = 7.1 and 12.2. As written. Four hours plus 82 minutes is 5.4 hours. A7.5: every figure in the table and the three bullets matches `fallback/results.json` and `results2.json` (63.7, 75.2, 77.0, 82.2, 44.1, 21.7, 37.8, 18.9, 78.7, 22.9, 50.5, 59.8, 70.0).

## 4. What the owner should be told

- **The key's rate is still not known.** 77% to 82% after the guard is rewritten is before six of the eleven fall-backs, and for `orchestrator`, which is 44% of test time, it is 60% to 70% by count on the same optimistic assumptions. One route to a wrong replay is not in the stated residual (a constant built from another module's constant); closing it the blunt way costs about three points, seven for `orchestrator`.
- **Nothing replays in the phases to be built now, and the date of the first saving is not in the drafts.** It needs the next amendment drafted, ruled, decomposed and built, the schedule on, and fourteen days after that.
- **Building phase 2 at once brings the switch-on no nearer.** The fourteen days that count restart when phase 3's probe is live. What it buys is would-replay counts in the first report.
- **He is asked to rule on the remote and deep designs seven days after decompose,** before the report that prices them exists, although he ruled that the deep form waits for that pricing.
- **The rotation-turn rule he ratified has been dropped for a saving that does not exist.**
- **Phase H is a second change to every test run,** and its census sees the gate's tests on one host. Remote hosts, which run most merge verifies, and the lane's heavy tests meet it at the switch.
- **The recorder will probably not finish inside its four hours.** As built it took 1.5 to 4.7 hours for about half the CPU. What then happens to the daily rule and to replay is undefined.
- **His attention, counted.** Now: eight decisions and ten written-in items. Filed now: δ3 (possibly empty), μ1, τ. Able to reach him: two census predicates after thirty days each, every stall cap, π0. Later: λ on any failed mark, μ2, and the seven-day escalations, which nobody can act on.
- **Two restrictions are adopted unpriced** (no replay without a book or plan; no replay when the recorder is late).

## 5. Checked and found correct; not checked

**Checked and found correct.**
- The mode table: identical in A7.7 and S14 rule 5, eleven lines, by script.
- No home or scratch path in either draft, by script. Boundary rows 26 to 66 and 49 to 58 contiguous; invariants I11 to I24; decisions 20 to 32 continue the plan's 19; open questions 9 to 14 continue its 8; every A7 section S14 cites and every S14 rule A7 cites exists.
- Every task id in both drafts exists, with the status and dependencies the drafts give (task store, read-only). 12433's chain and 12446's chain as stated. 7254 depends on 5653, 5657 and 11957 today.
- The schedule plan's anchors: K11, L5 and L7 as quoted; D7, D11, D12, D13; S1, S2, S9, S12; scenario 16; last row 48; `leak(episode_id PRIMARY KEY ...)`; the advances of one walk share a run key; `LeakClass` already has `CACHE_REPLAY`.
- `MTS/plan.py::_decide` decides `VALUE` before the bound; `::is_bound_due` is `uncovered is None or uncovered >= bound - 1`, so seven moves in eight; nine run reasons.
- `offline_lane.py`: one worker, one lock, every enabled command in config order on one head, coalescing. "Once a day, after the audit, wall limit four hours" is implementable: the command skips itself, `verify-cache-record` is listed after `verify-cache-audit`, and the lane's own limit is eight hours. While the recorder runs no other lane command does.
- `df_pytest_isolation.py::_GIT_REDIRECT_ENV` holds `GIT_CONFIG_GLOBAL` and the fixture deletes it.
- `VC/keys.py::_ImportSurface`; the fall-back count rule and price rule as the dispositions state them, against `fallback/fb.py` and `fb2.py`; the pooling weights.
- κ0 against `orchestrator/tests/_spawn_seam_guard.py`: two functions hold computed lookups and every test runs both.
- κ16's inputs: `VC/recorder.py::ReportedUnit`, `::CacheReport.record`, `verify_runner.py::RemoteRunner._settled`; `remote_merge_mode: log`.
- Predicates with a re-check and their stall cap (`docs/task-authoring.md` section 6); a delayed milestone with no dependency fires `after_secs` after filing.
- "Allows replay" without the rotation-turn clause: the bound, A7.1's arithmetic, S13 and rows 49 and 50 of both drafts still hold.

**Not checked, and why.**
- The pilot's values, by the brief.
- What tasks 12335, 12427, 12428 and 12446 will build: pending.
- Whether ptrace works in a task agent's sandbox: no test run allowed.
- That a task verify runs only changed test files and guard files (A7.7): not read.
- The strict-rule prices, 87.6% and 16%: no script to read (finding 19).
- 17% and 7% in decision 3; 39 of 96: carried figures with no file I could find.
- The share of merge verifies whose caller passes no book: not measured by anyone.
- `verify.py` beyond the functions named; the cache plan end to end.
- No test, recorder, tracer or census was run.
