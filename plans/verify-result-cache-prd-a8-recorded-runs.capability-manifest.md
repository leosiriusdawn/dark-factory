# Capability manifest: verify-result cache, amendment A8, recorded runs

PRD: `plans/verify-result-cache-prd-a8-recorded-runs.md`. Machine-readable twin: `plans/verify-result-cache-prd-a8-recorded-runs.capability-manifest.yaml`. Signal leaf: I. The production signal is reify's (leaf λ of `docs/prds/v0_6/skip-unchanged-tests.md` there).

Date: 2026-12-25, against dark-factory main `0e7a9bb6b6`. Every `grep:` pointer was resolved against that commit as written. A row that says `built here` is checked by its delivered check, which was measured not to hold there, so it gates the leaf that builds it. A `producer:... upstream` row carries no check: the producer's own gates it. No row is FAIL.

The gates walked are in the PRD, section A8.13.

## A. Test-unit cache: registry tables, typed documents and the status command (A8 leaf A)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| registry-on-main | `grep:orchestrator/src/orchestrator/verify_cache/registry.py::Registry` `grep:orchestrator/src/orchestrator/verify_cache/registry.py::Registry.prune` the one registry file and its uncalled pruner | PASS | none (binding only) |
| status-command-on-main | `grep:orchestrator/src/orchestrator/cli.py::verify_cache_status_cmd` `grep:orchestrator/src/orchestrator/verify_cache/status.py::render_status` the command group and renderer the new subcommand joins | PASS | none (binding only) |
| expiry-constant-on-main | `grep:orchestrator/src/orchestrator/verify_cache/recording.py::RECORDING_MAX_AGE` the thirty days R6 names | PASS | none (binding only) |
| units-store | built here: the tables, expiry, eviction and pruning | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/store.py` |
| units-documents | built here: the typed loaders of A8.4 | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/documents.py` |

## B. Test-unit cache: observed execution of one test process, writes included (A8 leaf B)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| tracer-on-main | `grep:df_child_trace.py::wrapped_spawn` `grep:df_child_trace.py::parse_trace` `grep:df_child_trace.py::resolve` the strace options, the parser and the probe a start outside pytest reuses | PASS | none (binding only) |
| access-classes-on-main | `grep:df_access_classes.py::classify` the table of path kinds | PASS | none (binding only) |
| documents-upstream | producer:A upstream: session and policy loaders, and the store for `session --store` | PASS | none (binding only) |
| run-entry | built here: the root entry of the executable | PASS | path present, `df_verify_units.py` |
| write-parsing | built here: writes, renames, removals and metadata changes from a trace | PASS | path present, `df_child_trace_writes.py` |
| observation-table | built here: A8.4's table and the change-time rule | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/observations.py` |

## P. Test-unit cache: harness comparing traced with untraced runs and two builds of one tree (A8 leaf P)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| observed-run-upstream | producer:B upstream: `run` with production tracing options | PASS | none (binding only) |
| trace-cost-harness | built here: the harness | PASS | path present, `scripts/verify_units_trace_cost.py` |
| content-identity | built here: the ELF section hash | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/content_identity.py` |
| fixture-project | built here: the fixture workspace | PASS | path present, `orchestrator/tests/_verify_units_fixture/Cargo.toml` |

## C2. Test-unit cache: open, the decision per unit, close and the session report (A8 leaf C2)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| run-upstream | producer:B upstream: `run`, its observations and the collector | PASS | none (binding only) |
| identity-upstream | producer:P upstream: the content identity of a program | PASS | none (binding only) |
| decision-shape-on-main | `grep:orchestrator/src/orchestrator/verify_cache/decisions.py::UnitDecision` how the module tier states a decision and its reason | PASS | none (binding only) |
| unit-decision | built here: one decision per unit, with its reason | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/decide.py` |
| session-report | built here: the session and its report | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/session.py` |

## C1. Test-unit cache: begin, which programs a pass has to build (A8 leaf C1)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| build-recordings-upstream | producer:C2 upstream: build recordings made after a build, and unit decisions | PASS | none (binding only) |
| begin-call | built here: the call | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/begin.py` |

## D1. Test-unit cache: use it in local verifies and count it on the events (A8 leaf D1)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| begin-open-upstream | producer:C1 upstream: the four calls and the report | PASS | none (binding only) |
| verify-environment-on-main | `grep:orchestrator/src/orchestrator/verify.py::_resolve_verify_env` where a local verify command gets its environment | PASS | none (binding only) |
| events-on-main | `grep:orchestrator/src/orchestrator/verify_evidence.py::verify_event_fields` `grep:orchestrator/src/orchestrator/workflow.py::TaskWorkflow._emit_workflow_verify` the slice both events share, and one of its two emitters | PASS | none (binding only) |
| tree-admission-on-main | `grep:orchestrator/src/orchestrator/verify_cache/recorder.py::_tree_admission` the rule R7 tightens | PASS | none (binding only) |
| flake-debt-on-main | `grep:orchestrator/src/orchestrator/flake_ledger.py::read_open_debt` the reader that tells unreadable from empty | PASS | none (binding only) |
| config-model-on-main | `grep:orchestrator/src/orchestrator/config.py::VerifyCacheConfig` `grep:orchestrator/src/orchestrator/config.py::RELOADABLE_FIELDS` the model the keys join, which refuses unknown ones, and the reload table | PASS | none (binding only) |
| class-switch-keys | built here: the per-class keys | PASS | grep `^\s+units_rust\s*:` present, `orchestrator/src/orchestrator/config.py` |
| local-dispatch | built here: session preparation, admission and backing | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/dispatch.py` |

## D2. Test-unit cache: use it in remote verifies, over a file channel (A8 leaf D2)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| local-dispatch-upstream | producer:D1 upstream: session preparation, admission and event fields | PASS | none (binding only) |
| remote-runner-on-main | `grep:orchestrator/src/orchestrator/verify_runner.py::RemoteRunner._run_gate_verify` `grep:orchestrator/src/orchestrator/verify_runner.py::RemoteRunner.ensure_gate` the one remote command, and where a gate checkout is prepared | PASS | none (binding only) |
| spec-environment-on-main | `grep:orchestrator/src/orchestrator/verify_spec_shared.py::apply_spec_to_host_config` how a shipped environment is applied on the host | PASS | none (binding only) |
| file-channel | built here: the channel both ways | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/remote_channel.py` |

## E1. Test-unit cache: classify divergences, run a failure again, evict and pin (A8 leaf E1)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| report-and-admission-upstream | producer:D1 upstream: reports admitted into the registry | PASS | none (binding only) |
| leak-rule-on-main | `grep:orchestrator/src/orchestrator/verify_cache/audit.py::apply` how the module tier evicts and records a leak | PASS | none (binding only) |
| divergence-classes | built here: the classifier | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/divergence.py` |
| later-runs | built here: the later runs | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/later_runs.py` |
| pins | built here: pins and their lifting | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/pins.py` |

## E2. Test-unit cache: file a task per divergence, in the right project, with a storm cap (A8 leaf E2)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| pins-upstream | producer:E1 upstream: classified divergences and pins | PASS | none (binding only) |
| filing-on-main | `grep:orchestrator/src/orchestrator/verify_cache/defect_filing.py::file_rows` `grep:orchestrator/src/orchestrator/curator_submit.py::submit_task_batch` `grep:shared/src/shared/project_layout.py::known_project_roots` filing with a cap, submitting per project, and finding another project's root | PASS | none (binding only) |
| units-filing | built here: routing, cap, summary and retry | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/filing.py` |

## E3. Test-unit cache: the switch from log to on and back, and the daily canary (A8 leaf E3)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| storm-state-upstream | producer:E2 upstream: the filing cap and its history | PASS | none (binding only) |
| level-two-filing-on-main | `grep:escalation/src/escalation/filing.py::FilingPolicy.born_at_l2` `grep:escalation/src/escalation/categories.py::EscalationCategory` the one level that reaches Leo, and the closed list of categories | PASS | none (binding only) |
| state-function | built here: the one state function | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/state.py` |
| canary | built here: the canary | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/canary.py` |

## G. Test-unit cache: leave programs out of the build, and check the ones that were built anyway (A8 leaf G)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| switch-upstream | producer:E3 upstream: a class that can be on | PASS | none (binding only) |
| begin-upstream | producer:C1 upstream: `begin` and its prediction | PASS | none (binding only) |
| leave-out | built here: acting on the prediction, and the wrong-build check | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/leave_out.py` |

## F. Test-unit cache: the permanent spot check and its guard (A8 leaf F)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| leave-out-upstream | producer:G upstream: programs left out, and the comparison of contents | PASS | none (binding only) |
| guard-test-on-main | `grep:orchestrator/tests/test_verify_cache_audit_run.py::TestCommittedLaneEntry.test_no_cache_mode_is_on_while_the_audit_entry_is_disabled_or_absent` the guard that gains the rule | PASS | none (binding only) |
| spot-check | built here: the draw | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/spot_check.py` |
| spot-check-guard | built here: the guard names the share | PASS | grep `units_spot_check_share` present, `orchestrator/tests/test_verify_cache_audit_run.py` |

## H1. Test-unit cache: a class must save more than it costs (A8 leaf H1)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| state-upstream | producer:E3 upstream: inhibitions of a class | PASS | none (binding only) |
| report-fields-upstream | producer:C2 upstream: CPU of tests and tracer in the session report | PASS | none (binding only) |
| economics | built here: the rule | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/economics.py` |

## H2. Test-unit cache: record outside the verify, for a class that is expensive to trace (A8 leaf H2)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| economics-upstream | producer:H1 upstream: the cost figures that say a class needs this | PASS | none (binding only) |
| lane-command-on-main | `grep:orchestrator/src/orchestrator/config.py::LaneCommand` `grep:orchestrator/src/orchestrator/cli.py::verify_cache_observe_run_cmd` the lane's command entry and a command that never turns the lane red | PASS | none (binding only) |
| offline-record | built here: the command | PASS | path present, `orchestrator/src/orchestrator/verify_cache/units/offline_record.py` |

## I. Test-unit cache: integration gate, the boundary rows of A8.8 on the fixture project (A8 leaf I)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| remote-upstream | producer:D2 upstream: remote verifies | PASS | none (binding only) |
| spot-check-upstream | producer:F upstream: the spot check | PASS | none (binding only) |
| offline-upstream | producer:H2 upstream: recording outside the verify | PASS | none (binding only) |
| gate-pattern-on-main | `grep:orchestrator/tests/test_verify_cache_integration_gate.py` `grep:orchestrator/tests/_verify_cache_remote_host.py` how the module tier's gate drives the real entry and a simulated host | PASS | none (binding only) |
| units-gate | built here: the rows | PASS | path present, `orchestrator/tests/test_verify_units_gate.py` |

## J. Test-unit cache: operator documentation and the base plan's pointer (A8 leaf J)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| states-upstream | producer:F upstream: every state and condition an operator can see | PASS | none (binding only) |
| offline-upstream | producer:H2 upstream: the offline command | PASS | none (binding only) |
| operations-page | built here: the operator's page | PASS | grep `units_offline_recording` present, `OPERATIONS.md` |

## K. Close amendment A8: status header and manifest (A8 leaf K)

| Capability | Evidence | Verdict | Delivered check |
|---|---|---|---|
| gate-upstream | producer:I upstream: all rows pass | PASS | none (binding only) |
| docs-upstream | producer:J upstream: the documentation | PASS | none (binding only) |
| closed-header | built here: the status line | PASS | grep `^\*\*Status:\*\* built` present, `plans/verify-result-cache-prd-a8-recorded-runs.md` |
