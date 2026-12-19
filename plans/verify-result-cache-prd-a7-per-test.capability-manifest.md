# Capability manifest: verify-result cache, amendment A7, stage 1

PRD: `plans/verify-result-cache-prd-a7-per-test.md`. Sidecar twin: `plans/verify-result-cache-prd-a7-per-test.capability-manifest.yaml` (every `task_id: null` until `commit_planning` stamps it; signal leaves πR, H2 and μC).

Date: 2026-12-08. As of main `cd0b610fb3`.

Every `grep:` pointer was resolved against `main` as written (path present; dotted name defined at module level or as `Class.method`). Rows that say `built here` are checked by their delivered check instead; each mechanical check was measured not to hold on main today, so it gates the leaf that builds it. Rows binding `producer:... upstream` carry no check of their own: the upstream task's check gates them. No binding is FAIL. 5 bindings are OPEN: each is something section A7.12 of the PRD lists as not verified, owed by the leaf that meets it first, and each carries a check.

The labels are the PRD's own (section A7.16), Greek letters included: σ is a setting switch, ρ the reload step after it, π a predicate that waits on evidence, θ a docs leaf, μ the milestone.

## Gates walked at decompose

- **G1.** Every mechanism has a consumer in the batch or at the capstone: observation files and pass records feed the report; the source model and graph feed the reporting key, the report and leaf B's test; tables 1 and 3 feed the filing helper; tables 2 and 4 and every figure feed the capstone; the census feeds πW and πH. The reporting key's consumer at a verify is stage 2, which is not designed: the PRD says so (A7.19).
- **G2.** Production signals as PRD A7.19 lists them (πO, πR, ρC, πW, W2, πH, H2, ρX, X2, μC), and five the decompose added or split out, each a signal in its own right: O6a (its pass record appears at the next lane pass), πT, C2, θW and θ1. Leaf B's signal is a test in the leaf. Every other task is an intermediate with a named consumer.
- **G3.** One gap found and closed: the reload step as landed cannot confirm one entry of the lane-command list, so leaf E1 was added upstream of every reload step. The predicates' check commands did not exist and had no producer; each now has one (PRD A7.20).
- **G4.** Seams as PRD A7.13. Task 12427 (the schedule's recorder) had its text amended for the per-file run-reason code; the report reads "no producer has written here" until it lands.
- **G5.** Contract and boundary rows are in the PRD (A7.14, A7.15); every row is assigned to a leaf. There is no integration-gate task: nothing here keys or skips a test, and πR is the end-to-end proof in production.
- **G6.** No leaf signal asserts a number. The figures the PRD quotes are provenance, not acceptance, and no test may assert a time budget.
- **G7.** Walked for every task against `docs/legibility/design-invariants.md`. No hit, no waiver. Where an invariant binds, the task text names it: INV-1 (format number; rule version pinned), INV-2 (the census record, not printed output), INV-3 (a census failure is run again before it counts), INV-4 (the filing cap with a counted remainder; predicates stall-escalate after thirty answers), INV-8 (the graph and the report run in a lane command's own process), INV-10 (guards and the fall-back pin exercise behaviour), INV-11 (a pass that gave up says why), INV-12 (the platform list), INV-13 ("no producer has written here").

## O1. Verify cache stage 1: the access classification table as its own root module, with the ratified platform list

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| interception-layer-and-plugin-on-main | `grep:df_pytest_interception.py` `grep:df_verify_cache_plugin.py::_SESSION_ONLY_ENV` the interception layer and the plugin whose root-module enrolment the new module copies are on main | PASS | none (binding only) |
| ratification-file-on-main | `grep:docs/legibility/exception-ratifications.yaml` the file that takes one ratification row per platform entry | PASS | none (binding only) |
| classification-table-module | built here: df_access_classes.py, the closed enum of A7.3 and the pure classifying function | PASS | path present, `df_access_classes.py` |

## O2. Verify cache stage 1: the function tracer, executed functions per test and per wider fixture on the interpreter's monitoring hook, inert unless asked

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| classification-table-upstream | producer:O1 upstream: the classification module the observer imports | PASS | none (binding only) |
| plugin-arming-sites-on-main | `grep:df_verify_cache_plugin.py::_SESSION_ONLY_ENV` `grep:df_verify_cache_plugin.py::_FixtureBucket` the set of variables hidden from a test's children, which the observation variable joins, and the existing per-fixture bucket whose setup half the tracer reuses | PASS | none (binding only) |
| monitoring-hook-on-other-interpreters | built here: the observer fails to "not observing, and said so" on an interpreter where the monitoring hook is missing or differs; CPython 3.13.9 was verified, 3.14 was not (A7.12) | OPEN | manual: A reviewer confirms the PR states what the leaf's tests did under CPython 3.14, or that no 3.14 interpreter was available, and that an unusable monitoring hook leaves the session running unobserved. |
| function-tracer-module | built here: df_test_observer.py, the monitoring tool with a set per test and per wider fixture, armed by df_verify_cache_plugin.py only when DF_VERIFY_CACHE_OBSERVE is set | PASS | grep `DF_VERIFY_CACHE_OBSERVE` present, `df_verify_cache_plugin.py`, `df_test_observer.py` |

## O3. Verify cache stage 1: load-time records, work done while a module is imported is recorded under the module or package that did it

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| function-tracer-upstream | producer:O2 upstream: the observer module and its arming, which this leaf starts earlier, at the plugin's import | PASS | none (binding only) |
| load-time-records | built here: load-time records in df_test_observer.py under their owning module or package, the "loaded before the observer" list, and what dynamic imports returned | PASS | path present, `tests/scripts/test_df_test_observer_load.py` |

## O4. Verify cache stage 1: per-test accesses with their site, and the observation file written after each test

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| load-records-upstream | producer:O3 upstream: the observer with function sets and load-time records, which this leaf adds accesses to | PASS | none (binding only) |
| interception-layer-and-guard-on-main | `grep:df_pytest_interception.py` `grep:orchestrator/tests/_agent_cli_guard.py::install_agent_cli_guard` the layer the accesses come through and the guard whose wrapper the site rule steps past | PASS | none (binding only) |
| observation-file | built here: the per-worker observation file with a format number, appended after each test, and its reader | PASS | path present, `tests/scripts/test_df_test_observer_accesses.py` |

## O5. Verify cache stage 1: trace every child process a test starts with strace, behind a small compiled shim, and deliver the check that the tracer's host tests ran

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| observation-file-upstream | producer:O4 upstream: the observation file that child records are written into, and the classification module from O1 | PASS | none (binding only) |
| host-cost-class-and-lane-entry-on-main | `grep:docs/test-cost-classes.md` `grep:dark-factory-orchestrator.yaml` the cost class `host`, and the `cost-class-off-gate-scripts` entry of `git.offline_lane_commands` that runs tests/scripts and scripts/tests with -m "large or host" | PASS | none (binding only) |
| predicate-exit-code-on-main | `grep:scripts/_predicate_exit.py::EXIT_NOT_YET` the "not yet" exit code the new check answers with | PASS | none (binding only) |
| ptrace-in-the-agent-sandbox | built here: the leaf's first step probes ptrace in the agent's sandbox; whether it is permitted there was not verified (A7.12) | OPEN | manual: A reviewer confirms the PR records the probe's result and, if ptrace was refused, that the host tests' result came from an unsandboxed run on the dispatcher before the merge. |
| strace-in-the-lane-environment | built here: the host tests run a real strace in the offline lane's command environment; that it works there was not verified (A7.12), and predicate πT proves it after this leaf lands | OPEN | manual: Proven by predicate πT passing: the lane's run record must show the tracer's host tests as passed. A reviewer of this leaf confirms only that those tests fail, and do not skip, where ptrace is refused. |
| child-tracer-module | built here: df_child_trace.py with the strace wrapper, the routes it wraps and those it records as not wrappable, the final-record fact, and the one build entry for df_child_trace_shim.c | PASS | path present, `df_child_trace.py` |
| tracer-host-tests | built here: tests/scripts/test_df_child_trace_host.py, rows 32 and 34 against a real strace, failing where ptrace is refused | PASS | path present, `tests/scripts/test_df_child_trace_host.py` |
| lane-entry-green-check | built here: scripts/check_lane_entry_green.py, which answers 0, 75 or 1 from the lane's run records for one command at heads holding one path | PASS | path present, `scripts/check_lane_entry_green.py` |

## πT. Check: the child tracer's host tests have run green on the offline lane (re-checks daily)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| lane-entry-green-check-upstream | producer:O5 upstream: scripts/check_lane_entry_green.py and the host tests it looks for | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` the generic gate runner, which passes a sub-check's exit 75 through | PASS | none (binding only) |

## O6a. Verify cache stage 1: the audit runner's every-pass parts, a pass record with CPU per module and the store and log directory outside the tree

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| audit-runner-sites-on-main | `grep:orchestrator/src/orchestrator/verify_cache/audit_run.py::run_audit` `grep:orchestrator/src/orchestrator/verify_cache/audit_run.py::DEFAULT_LOG_DIR` `grep:orchestrator/src/orchestrator/verify_cache/audit_run.py::gate_path` `grep:orchestrator/src/orchestrator/cli.py::verify_cache_audit_run_cmd` the runner that gains the pass record, the in-tree log directory that moves, the path by which the lane tree's own code runs, and the command that applies the log directory's default | PASS | none (binding only) |
| main-checkout-lookup-on-main | `grep:shared/src/shared/project_layout.py::main_checkout_of` `grep:orchestrator/src/orchestrator/cli.py::verify_cache_record_run_cmd` how a lane command finds the main checkout's data directory today | PASS | none (binding only) |
| observation-store-and-pass-record | built here: orchestrator/src/orchestrator/verify_cache/observation_store.py, the store under the main checkout's data directory and the PassRecord with CPU per module, written at every detect | PASS | path present, `orchestrator/src/orchestrator/verify_cache/observation_store.py` |

## O6b. Verify cache stage 1: the observed audit pass, one a day, with an unobserved re-run of whatever failed under observation

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| store-and-pass-record-upstream | producer:O6a upstream: the observation store and the PassRecord this leaf marks observed | PASS | none (binding only) |
| observer-and-tracer-upstream | producer:O4 upstream: the observer and its observation file; producer:O5 upstream: the child tracer and the one build entry of its shim | PASS | none (binding only) |
| lane-confirm-and-config-facts-on-main | `grep:orchestrator/src/orchestrator/offline_lane_confirm.py::appended_ids_argv` `grep:orchestrator/src/orchestrator/verify_cache/audit_run.py::select_runs` `grep:orchestrator/src/orchestrator/config.py::VerifyCacheConfig` `grep:orchestrator/src/orchestrator/offline_lane_episodes.py::LaneEngine._cleared_debts` the lane appends ids as arguments, the runner already narrows to ids in an isolated serial form, the cache config forbids unknown keys, and a test the lane's confirm clears is offered to the flake ledger | PASS | none (binding only) |
| observe-every-hours-option | built here: the --observe-every-hours option of the audit-run command and the observed pass in orchestrator/src/orchestrator/verify_cache/observed_pass.py | PASS | grep `observe-every-hours` present, `orchestrator/src/orchestrator/cli.py` |
| observed-pass-check-command | built here: the orchestrator verify-cache observed-pass-check command, answering 0, 75 or 1 from the store | PASS | grep `observed-pass-check` present, `orchestrator/src/orchestrator/cli.py` |

## E1. Config reload step: confirm one entry of a list, such as one offline-lane command, and expect an entry to be absent

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| reload-step-on-main | `grep:scripts/reload_orchestrator_config.py::Expectation.parse` `grep:scripts/reload_orchestrator_config.py::value_at` `grep:scripts/reload_orchestrator_config.py::outcome_in` the key parser that splits at the first "=", the walker that descends mappings only, and the disposition lookup by dotted path | PASS | none (binding only) |
| lane-command-list-is-hot-reloaded | `grep:orchestrator/src/orchestrator/config.py::LaneCommand` `orchestrator describe-config-key git.offline_lane_commands` answers "list[LaneCommand], reload tier green" (run 2026-12-08) | PASS | none (binding only) |
| list-entry-expectation | built here: key-match path segments and --expect-absent in scripts/reload_orchestrator_config.py | PASS | grep `expect-absent` present, `scripts/reload_orchestrator_config.py` |

## σO. Verify cache stage 1: switch observation on, add --observe-every-hours 24 to the verify-cache-audit lane command

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| observe-option-upstream | producer:O6b upstream: the --observe-every-hours option the line uses; producer:πT upstream: the tracer's host tests ran on the lane | PASS | none (binding only) |
| audit-lane-entry-on-main | `grep:dark-factory-orchestrator.yaml` the `verify-cache-audit` entry of `git.offline_lane_commands`, whose command line gains the option before --config | PASS | none (binding only) |
| observation-switched-on | built here: the verify-cache-audit command line with --observe-every-hours 24 | PASS | grep `audit-run --observe-every-hours 24` present, `dark-factory-orchestrator.yaml` |

## ρO. Verify cache stage 1: hot-apply the observation switch (the audit lane command with --observe-every-hours 24) to the running orchestrator, after leaf σO

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| switch-and-reload-syntax-upstream | producer:σO upstream: the yaml edit; producer:E1 upstream: the reload step's key-match expectation | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` `grep:scripts/reload_orchestrator_config.py` the runner and the reload step it calls | PASS | none (binding only) |

## πO. Check: an observed audit pass exists, with observations for every module that reached a verdict (re-checks daily)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| observed-pass-check-upstream | producer:O6b upstream: the observed-pass-check command; producer:ρO upstream: observation live in the running orchestrator | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` the generic gate runner | PASS | none (binding only) |

## K1. Verify cache stage 1: the source model and the whole-code-base definition graph, with the closure rule and the list of fall-back places

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| main-checkout-lookup-on-main | `grep:shared/src/shared/project_layout.py::main_checkout_of` the lookup by which a lane command finds a place outside every tree for the graph's per-file parts | PASS | none (binding only) |
| source-model-module | built here: orchestrator/src/orchestrator/verify_cache/source_model.py with RULE_VERSION, model and fallback_places | PASS | grep `def fallback_places` present, `orchestrator/src/orchestrator/verify_cache/source_model.py` |
| definition-graph-module | built here: orchestrator/src/orchestrator/verify_cache/definition_graph.py, the whole-code-base graph with per-file parts cached by object id and the closure rule of A7.5 | PASS | path present, `orchestrator/src/orchestrator/verify_cache/definition_graph.py` |

## K2. Verify cache stage 1: the reporting key, computed for measurement only, and the two tree readers it needs

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| source-model-and-graph-upstream | producer:K1 upstream: the source model, the definition graph and the closure | PASS | none (binding only) |
| tree-objects-module-on-main | `grep:orchestrator/src/orchestrator/verify_cache/tree_objects.py` the module that gains the two readers | PASS | none (binding only) |
| reporting-key-module | built here: orchestrator/src/orchestrator/verify_cache/report_key.py reporting_key, priced without fall-backs and with the widest key two ways | PASS | path present, `orchestrator/src/orchestrator/verify_cache/report_key.py` |

## F1. Verify cache stage 1: the filing helper for defect rows (finding key, never file a site twice, a cap, a hold) and the amendment to the quality-findings contract

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| finding-key-and-batch-submit-on-main | `grep:shared/src/shared/finding_key.py` `grep:orchestrator/src/orchestrator/curator_submit.py::submit_task_batch` the one implementation that mints a finding key, and the batch submit that needs only the fused-memory server's address | PASS | none (binding only) |
| contract-and-its-pins-on-main | `grep:docs/quality-findings-contract.md` `grep:tests/scripts/test_findings_defect_pointer_mirror.py` the contract that takes the amendment and the test that pins passages of it | PASS | none (binding only) |
| lane-command-reaches-the-task-server | built here: the helper posts to the fused-memory server from a lane command; that a lane command reaches it was not verified (A7.12), and predicate πR proves it in production | OPEN | manual: Proven by predicate πR passing: its check requires a filing attempt whose lookup of existing keys was answered by the task server from the lane. A reviewer of this leaf confirms that every attempt makes that lookup, even with nothing to file, and that an unreachable server is recorded as unanswered, never as zero rows. |
| defect-filing-helper | built here: orchestrator/src/orchestrator/verify_cache/defect_filing.py file_rows, with the key lookup that also finds cancelled tasks, the cap and the hold | PASS | path present, `orchestrator/src/orchestrator/verify_cache/defect_filing.py` |

## R1. Verify cache stage 1: the report command with its four defect tables, filing the first and the third

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| observed-passes-and-filing-upstream | producer:O6b upstream: observed passes with their flags in the store (the observation reader is O4's, the store O6a's); producer:F1 upstream: the filing helper | PASS | none (binding only) |
| verify-cache-command-group-on-main | `grep:orchestrator/src/orchestrator/cli.py::verify_cache_group` the command group the report joins | PASS | none (binding only) |
| report-command | built here: orchestrator/src/orchestrator/verify_cache/stage1_report.py and the orchestrator verify-cache report command with its four tables and the filing of tables 1 and 3 | PASS | path present, `orchestrator/src/orchestrator/verify_cache/stage1_report.py` |

## R2. Verify cache stage 1: the report's key figures, how often a narrow key would have held, what differs between runs, and the fall-back places

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| report-and-key-upstream | producer:R1 upstream: the report module and its store reading; producer:K2 upstream: the reporting key (the source model and fall-back places are K1's) | PASS | none (binding only) |
| merge-verify-events-on-main | `grep:orchestrator/src/orchestrator/event_store.py::EventType` `grep:orchestrator/src/orchestrator/verify_runner.py::VerifyRunnerPool` the event vocabulary that holds merge_verify and the dispatch that emits it with the verified commit | PASS | none (binding only) |
| key-figures | built here: orchestrator/src/orchestrator/verify_cache/stage1_figures.py, the figures of A7.6 that come from observations and the source model | PASS | path present, `orchestrator/src/orchestrator/verify_cache/stage1_figures.py` |

## R3. Verify cache stage 1: the report's figures from other stores (cost of observing, split by the schedule's run reason) and its two check modes

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| figures-and-pass-records-upstream | producer:R2 upstream: the report with its key figures (the pass records with CPU per module are O6a's, reached through O6b and R1) | PASS | none (binding only) |
| run-reason-vocabulary-on-main | `grep:orchestrator/src/orchestrator/merge_test_schedule/model.py::RunReason` `grep:orchestrator/src/orchestrator/merge_test_schedule/plan.py::FileDecision` the nine run reasons and the per-file decision; the schedule block and its per-file code are task 12427's and are read as "no producer has written here" until they exist | PASS | none (binding only) |
| report-check-modes | built here: the --check and --capstone-check modes of the orchestrator verify-cache report command, with the anchor line of A7.10 | PASS | grep `capstone-check` present, `orchestrator/src/orchestrator/cli.py` |

## σR. Verify cache stage 1: add the offline-lane command verify-cache-report after the audit

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| report-command-upstream | producer:R3 upstream: the report command with all its sections; producer:σO upstream: the audit line this entry follows | PASS | none (binding only) |
| lane-command-list-on-main | `grep:dark-factory-orchestrator.yaml` `grep:orchestrator/src/orchestrator/config.py::LaneCommand` the list the entry joins and the shape of an entry | PASS | none (binding only) |
| report-lane-entry | built here: the verify-cache-report entry of git.offline_lane_commands | PASS | grep `name: verify-cache-report` present, `dark-factory-orchestrator.yaml` |

## ρR. Verify cache stage 1: hot-apply the report lane command (verify-cache-report) to the running orchestrator, after leaf σR

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| switch-and-reload-syntax-upstream | producer:σR upstream: the yaml entry; producer:E1 upstream: the reload step's key-match expectation | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` `grep:scripts/reload_orchestrator_config.py` the runner and the reload step it calls | PASS | none (binding only) |

## πR. Check: a stage-1 report exists with its sections measured, and its filing reached the task server within its cap (re-checks daily)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| report-check-and-live-inputs-upstream | producer:R3 upstream: the report's --check mode; producer:ρR upstream: the report running on the lane; producer:πO upstream: an observed pass exists | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` the generic gate runner | PASS | none (binding only) |

## W1. Test environment: each test's working directory is its own temp directory, built dormant behind a variable

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| isolation-plugin-and-its-pins-on-main | `grep:df_pytest_isolation.py::_df_git_env_hermetic` `grep:tests/scripts/test_basetemp_git_isolation.py` `grep:tests/scripts/nested_pytest_session.py` the isolation plugin whose arming sites the new module joins, the test that pins those sites, and the nested-session helper the tests use | PASS | none (binding only) |
| test-environment-module | built here: df_test_environment.py, armed beside df_pytest_isolation.py, with the per-test temp working directory behind DF_TEST_TEMP_WORKDIR | PASS | path present, `df_test_environment.py` |

## H1. Test environment: an empty home directory and a masked git configuration for every test session, built dormant behind a variable

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| test-environment-module-upstream | producer:W1 upstream: df_test_environment.py and its arming in every conftest | PASS | none (binding only) |
| git-env-fixture-on-main | `grep:df_pytest_isolation.py::_df_git_env_hermetic` the fixture that deletes git's configuration variables at each test boundary and must restore the masked values instead | PASS | none (binding only) |
| empty-home-and-masked-git | built here: the session-wide empty home and masked git configuration in df_test_environment.py behind DF_TEST_EMPTY_HOME | PASS | grep `DF_TEST_EMPTY_HOME` present, `df_test_environment.py` |

## C1. Test environment: the census, a lane command that runs every suite with both changes on and lists the tests that fail only then

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| variables-filing-and-pass-record-upstream | producer:H1 upstream: both variables (the first is W1's); producer:F1 upstream: the filing helper; producer:O6a upstream: the pass record that says whether an audit result was observed | PASS | none (binding only) |
| audit-enumeration-and-lane-reader-on-main | `grep:orchestrator/src/orchestrator/verify_cache/audit_run.py::run_audit` `grep:orchestrator/src/orchestrator/offline_lane_runs.py::command_runner` `grep:dark-factory-orchestrator.yaml` how the audit enumerates modules and runs each one's suite, what the lane parses out of a command's output as test failures, and the cost-class-off-gate entries of git.offline_lane_commands | PASS | none (binding only) |
| census-script | built here: scripts/verify_cache_env_census.py with its --every-hours interval, the census record and the two --check modes | PASS | path present, `scripts/verify_cache_env_census.py` |

## C2. Test environment: one full verify on each remote verify host with both changes on, its result added to the census record

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| census-upstream | producer:C1 upstream: the census script and its record with room for one result per remote host | PASS | none (binding only) |
| remote-dispatch-on-main | `grep:orchestrator/src/orchestrator/verify_runner.py::VerifyRunnerPool` `grep:orchestrator/src/orchestrator/verify_runner.py::run_merge_verify_on_worktree` the pool that dispatches a verify to a remote host and the entry that runs it there | PASS | none (binding only) |
| full-verify-on-a-remote-host-with-variables | built here: one full verify per remote verify host with both variables on, started by the census; how that is run from a lane command was not verified (A7.12) and is this leaf's first step | OPEN | manual: A reviewer confirms the PR states how a full verify with the two variables is started on a remote host from a lane command, and that the first census record after landing holds one result per remote verify host. Predicate πW cannot pass without those results. |

## σC. Test environment: add the offline-lane command verify-cache-env-census

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| census-script-upstream | producer:C1 upstream: the census script and the lane command line its docstring states | PASS | none (binding only) |
| lane-command-list-on-main | `grep:dark-factory-orchestrator.yaml` `grep:orchestrator/src/orchestrator/config.py::LaneCommand` the list the entry joins and the shape of an entry | PASS | none (binding only) |
| census-lane-entry | built here: the verify-cache-env-census entry of git.offline_lane_commands | PASS | grep `name: verify-cache-env-census` present, `dark-factory-orchestrator.yaml` |

## ρC. Test environment: hot-apply the census lane command (verify-cache-env-census) to the running orchestrator, after leaf σC

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| switch-and-reload-syntax-upstream | producer:σC upstream: the yaml entry; producer:E1 upstream: the reload step's key-match expectation | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` `grep:scripts/reload_orchestrator_config.py` the runner and the reload step it calls | PASS | none (binding only) |

## θW. Docs: a page for test authors on what a test's working directory, home directory and git configuration are, before the switches land

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| both-variables-upstream | producer:H1 upstream: both variables exist, so the page can name them (the first is W1's) | PASS | none (binding only) |
| contributing-on-main | `grep:CONTRIBUTING.md` the guide that links to the new page | PASS | none (binding only) |
| test-author-page | built here: docs/test-environment.md | PASS | path present, `docs/test-environment.md` |

## πW. Check: the newest test-environment census lists no test that fails with a temp working directory (re-checks daily)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| census-check-and-live-census-upstream | producer:C2 upstream: the census with a result per remote host (the --check mode is C1's); producer:ρC upstream: the census running on the lane | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` the generic gate runner | PASS | none (binding only) |

## W2. Test environment: switch on the temp working directory for every test run, with a guard test

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| census-clean-and-page-upstream | producer:πW upstream: the census lists no failing test for the working directory; producer:θW upstream: the page for test authors is on main | PASS | none (binding only) |
| whole-tree-guard-module-on-main | `grep:tests/repo_guards/orchestrator.yaml` the module the guard test joins | PASS | none (binding only) |
| working-directory-switch-and-guard | built here: the temp working directory on for every run in df_test_environment.py, and its guard test tests/repo_guards/test_test_working_directory_is_temp.py | PASS | path present, `tests/repo_guards/test_test_working_directory_is_temp.py` |

## πH. Check: a test-environment census taken after the working-directory switch lists no test that fails with an empty home and masked git configuration (re-checks daily)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| census-check-and-first-switch-upstream | producer:W2 upstream: the working-directory switch and its guard test, whose landing day the check reads (the census and its --check mode are C1's and C2's, upstream of W2) | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` the generic gate runner | PASS | none (binding only) |

## H2. Test environment: switch on the empty home directory and masked git configuration for every test session, with a guard test

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| census-clean-upstream | producer:πH upstream: a census taken after the working-directory switch lists no failing test for the home and git change | PASS | none (binding only) |
| whole-tree-guard-module-on-main | `grep:tests/repo_guards/orchestrator.yaml` the module the guard test joins | PASS | none (binding only) |
| home-switch-and-guard | built here: the empty home and masked git configuration on for every session in df_test_environment.py, and its guard test tests/repo_guards/test_session_home_is_masked.py | PASS | path present, `tests/repo_guards/test_session_home_is_masked.py` |

## σX. Test environment: take the census lane command (verify-cache-env-census) out of the yaml once both switches are on

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| both-switches-upstream | producer:H2 upstream: the second switch has landed (the first, W2, is upstream of it) | PASS | none (binding only) |
| lane-command-list-on-main | `grep:dark-factory-orchestrator.yaml` the list the entry leaves | PASS | none (binding only) |
| census-lane-entry-removed | built here: git.offline_lane_commands without the verify-cache-env-census entry | PASS | manual: A grep for the entry's absence already holds on main today, before leaf σC adds the entry, so it would gate nothing. The reload step ρX checks the absence mechanically with --expect-absent. |

## ρX. Test environment: hot-apply the removal of the census lane command to the running orchestrator, after leaf σX

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| switch-and-reload-syntax-upstream | producer:σX upstream: the yaml edit; producer:E1 upstream: the reload step's --expect-absent | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` `grep:scripts/reload_orchestrator_config.py` the runner and the reload step it calls | PASS | none (binding only) |

## B. Verify cache stage 1: fix the five fall-back places that are plainly fixable in code, and pin them through the source model

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| source-model-upstream | producer:K1 upstream: source_model.fallback_places, through which the pin module checks each fix | PASS | none (binding only) |
| the-five-places-on-main | `grep:orchestrator/tests/_spawn_seam_guard.py` `grep:fused-memory/tests/_fm_httpx_leaks.py::track_async_httpx_clients` `grep:orchestrator/src/orchestrator/config.py::MergeDeepConfig._validate_depth_table` `grep:fused-memory/src/fused_memory/services/mem0_write_retry.py::Mem0RetryPolicy.__post_init__` `grep:orchestrator/tests/_orch_helpers.py::pydantic_spec` the five functions of A7.8 exist at these paths | PASS | none (binding only) |
| fallback-places-pinned-fixed | built here: orchestrator/tests/test_verify_cache_fallback_places_fixed.py, asserting through the source model that none of the five functions is a fall-back place | PASS | path present, `orchestrator/tests/test_verify_cache_fallback_places_fixed.py` |

## X2. Verify cache stage 1: retire the enforcement mode of the per-test plugin; the recorder as built stays, switched off

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| observer-arming-upstream | producer:O5 upstream: the last leaf of the observer chain (O2 to O5), each of which may edit the plugin's arming; this leaf edits the same file after them | PASS | none (binding only) |
| enforcement-and-recorder-sites-on-main | `grep:df_verify_cache_plugin.py::ENFORCE_ENV` `grep:orchestrator/tests/_verify_cache_gate_fixture.py` `grep:orchestrator/src/orchestrator/verify_cache/record_run.py` `grep:orchestrator/src/orchestrator/verify_cache/recording.py::RECORDING_MAX_AGE` the enforcement variable that goes; the fixture that makes recordings through the record mode, and record_run, which stay; the 30-day age after which the last recordings lapse | PASS | none (binding only) |
| enforcement-mode-removed | built here: df_verify_cache_plugin.py without the enforcement mode | PASS | grep `ENFORCE_ENV` absent, `df_verify_cache_plugin.py` |

## θ1. Docs: rewrite the OPERATIONS.md section "Per-test recordings" for stage 1 of the per-test redesign

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| landed-behaviour-upstream | producer:X2 upstream: the enforcement mode is gone; producer:σR upstream: the report is complete and its lane entry exists (the observed pass is upstream of it); producer:σC upstream: the census and its lane entry exist | PASS | none (binding only) |
| operations-section-on-main | `grep:OPERATIONS.md` the section "Per-test recordings" and the offline-lane command table | PASS | none (binding only) |
| operations-section-rewritten | built here: the section "Per-test recordings" of OPERATIONS.md, describing the observed pass, the report, the census and their switches | PASS | grep `observation store` present, `OPERATIONS.md` |

## πC. Check: stage 1 of the per-test redesign has fourteen days of data, so the stage-2 design milestone can go to Leo (re-checks every two days)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| capstone-check-and-report-upstream | producer:πR upstream: a stage-1 report exists in production (the --capstone-check mode is R3's, upstream of πR) | PASS | none (binding only) |
| generic-gate-runner-on-main | `grep:scripts/check_write_triage_readiness_gate.py` the generic gate runner | PASS | none (binding only) |

## μC. Milestone, to Leo: design stage 2 of the per-test level of the verify-result cache, from stage 1's data and the committed design record

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| capstone-predicate-upstream | producer:πC upstream: fourteen days of stage-1 data exist | PASS | none (binding only) |
| design-record-on-main-with-this-plan | built here: nothing is built; the milestone carries plans/verify-result-cache-prd-a7-stage2-design-record.md, committed in the same change as this manifest, and the newest stage-1 report | PASS | manual: A pure human gate: nothing mechanical is delivered. The resolver confirms the escalation carried the newest report and the design record, and that task 7254 was re-pointed or cancelled with a disposition when the milestone was resolved. |
