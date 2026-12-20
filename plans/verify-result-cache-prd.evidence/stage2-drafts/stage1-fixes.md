<!-- Revision seat, 2026-12-08. Where each finding of stage1-critic-findings.md was answered. "A7" is stage1-amendment-verify-cache-prd-A7.md, "S14" is stage1-amendment-rotating-schedule-prd-14.md, "the record" is stage2-design-record.md. -->

# Stage 1: fixes applied after the critic

## Must-fix findings

1. **Filing.** A7.4: table 1 filed; tables 2 and 4 printed for the capstone (contract §6); table 3 filed after three observed passes running; rows under the user's home held until H2; at most ten new tasks per `--file-every-hours`, by a stamp in the run record; a task with the key never refiled, cancelled or not, as a third departure. πR reads the run record. Row 45, `file_rows` in A7.14, written-in items 3 and 5.
2. **The unobserved re-run.** A7.2: only the failed tests, alone, in `select_runs`' form; the whole module only when its session did not complete; a test flagged three passes running is no longer observed. Written-in item 1 has both prices, the strict form in plain words and the critic's counts marked as unreviewed. I12, rows 35 to 37.
3. **Runner-side failures.** A7.2 "A failure of the machinery leaves the audit alone"; I20; row 50; A7.16 says O6's every-pass parts go live at merge and that I20 covers it.
4. **"No verify changes".** Status line, the main-plan header text, S14 and META are scoped to observing and name A7.7's changes as the exception. A7.2 "Inert unless asked"; I21; row 51; the variable joins `_SESSION_ONLY_ENV`.
5. **The capstone's predicate.** A7.10 and πC: dated, re-checking daily (task 12445's form); the script finds its anchor, H2 or 21 days after ρO, whichever is first; passes on fourteen days elapsed and ten observed passes since; the report says which anchor. πC depends on πR only.
6. **The observation switch does not wait for the census.** σO's prerequisites are O6 and πT; σX's is H2. The yaml's switches are ordered by file locks, said in A7.16.
7. **The retirement leaf.** X2 retires the enforcement mode only. The lane entry stays switched off, and the record mode and `record_run.py` stay until the capstone, with the reason (A7.9, row 49). X1 is gone; O5 no longer removes `classify_subprocess` and `_runs_python`.
8. **Child tracing's base.** A7.1 and A7.2 say 1.26 times a run with the old recorder on; the cost is 0.6 to about 1.3 CPU-hours; item 2; the record, section 3 and position 1.
9. **The census.** A7.7: its own `--every-hours`; exits 0 unless it could not run and prints nothing the lane reads as a failure; a both-on failure is run again before it counts; it compares with an unobserved audit result only; the remote-host verify is leaf C2. Row 46.
10. **Questions shown as rulings.** A7.1 and A7.11 carry the line "proposed by him, adopted for measurement, not ruled" for the closure and for recording without a pass of its own.
11. **The closure rule and the evidence.** A7.5: the start set and the side-statement rule in full, with a paragraph on the two respects in which it is not the measured rule. Row 40 names the part of `c.T`. `evidence-staging/verify-result-cache-prd.evidence/REPORT.md` has a new section 0, a stage-1 index, with the note that sections 2 to 5 use draft 5's numbers.

## Design record

- Ruling 3 has its missing sentence. Position 10 marks "dispatcher first" as the lead's.
- Figures: the final-trace wait is "up to five seconds"; the 1.26 base is stated; "28 to 421" is kept with a note.
- New section 6: the pass marks as put to him and how the sixth draft changed them; what "admitted per test" means; the audit's flake rate; the five understated points; stage 1's written-in items; what cancelling each gate releases.
- Section 7 (was 6) lists what `stage2-drafts/` now holds.

## Decompose items applied (plain text)

- **1.** σC and σX are each followed by their own reload step (ρC, ρX). X1 no longer exists.
- **7.** S14: the two extra facts are computed in `plan.py::_decide` and carried on `FileDecision`; task 12427's declared files gain `plan.py`; "in progress" is covered.
- **8.** Task 12738 is the agent-CLI guard's wrapper. A7.4's site rule excludes a test guard's own wrapper; A7.13 folds the task into O4 and R1 and does not park it.
- **12.** Rows 28, 33, 43 and 48 belong to R1; 29, 42 and 44 to R2; 50 (now about the runner) to O6.
- **13.** A7.8: "most of `fused-memory`", with the 15.7% that stay; B0 keeps the `seams` parameter; B1 keeps `_TRACK_SENTINEL` importable.
- **14.** θW, the page for test authors, depends on H1 and is a prerequisite of W2.
- **16.** A7.10: the milestone's text names the remote-host and deep-form designs owed with it and the re-pointing of 7254. A7.9 and A7.16: 11957 is cancelled only once μC exists. A7.11 notes the merge-queue commit route.

## Decompose items left for the session that decomposes

- **2. Leaves that are several mechanisms.** Split O6 (option, re-run, CPU record, store, fallback-on-failure), C1, F1 (code and the contract amendment) and O3. Give the shim's build one home in O5; O6 and the tracer's tests call it.
- **3. New root modules** (O1, the observer's module, O5, W1) must be added to `pyproject.toml`'s include list, the yaml's `lint_command`, `orchestrator/tests/_verify_config_corpus.py`, the copies in `orchestrator/tests/_verify_cache_plugin_fixture.py` and `tests/scripts/nested_pytest_session.py`; W1 also to the ten conftests and the pins in `tests/scripts/test_basetemp_git_isolation.py`. No Modules cell lists these.
- **4. No leaf delivers the predicates' check scripts** (πT, πO, πR, πW, πH, πC). πT must read only the lane entry that holds the tracer's tests, and those tests must fail, not skip, when ptrace is refused.
- **5. First steps a task agent cannot take.** O5's tests are of class `host`, so no task or merge verify runs them: say what its blocker asks for. F1's reachability check was removed from the leaf; πR is the proof (A7.12 says so).
- **6. R2 and R3 detail.** The verified trees are `merge_verify.data.merge_sha`; candidates that never landed can be pruned, so count the missing ones. R3 decodes the per-file code in the decisions' order and checks `enumeration_digest`.
- **9. Same key, different inputs** is sampled only for keys that held a whole day, and 72.3% of tests are on the widest key. Add an occasional second observed run at one head.
- **10. Table 3's "failed observed and unobserved"** needs unobserved failures; name the lane's run records as the source.
- **11. Store size.** About 0.5 GB an observed pass and 15 GB at thirty days by the critic's own count; decide open question 9 with it. Mark a pass observed only when it completes.
- **15. Gate G5 and the manifest.** There is no integration-gate task, and the new plan file has no capability manifest; A7.12's unverified items need verdicts there. "The program and the path" is not one of the contract's anchor shapes.

## For the lead

- The stage-1 review's findings are cited by the new REPORT index as the source of two figures; copy `stage1-critic-findings.md` into `stage2-drafts/` or beside it.
- The critic found one scratch name left in the staged evidence, in a regex in `observe-at-verify/analysis/load_attribution.py`. I was allowed to edit only `REPORT.md` there, so it is still there.
- Four of Leo's quotes of 2026-12-08 in the record (0.5/100, the recording question, the 10% and ratchet, the closure) are from your briefs; the critic could not check them against a file.
