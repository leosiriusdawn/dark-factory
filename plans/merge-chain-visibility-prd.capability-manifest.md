# Capability manifest: merge-chain visibility

**PRD:** `plans/merge-chain-visibility-prd.md` · **Sidecar:** `plans/merge-chain-visibility-prd.capability-manifest.yaml`
**Code anchors:** α's bindings were verified against main `fd3f84d7ed` (2026-11-18). β, γ and ε's were re-resolved
against main `84b4e51535` (2026-12-14) for the PRD's revision 5 (gate task 11059; Leo's rulings on esc-11059-1).
ζ, η and ι's, and β's exit-sites and lifetime-budget-sources rows, were resolved against main `33bc1815a1`
(2026-12-31) for revision 6 (gate task 15777). Cited by symbol.

Every binding below is PASS. For revision 5 each `grep:` pointer of β, γ and ε was looked up on main as a module-level
or class-level definition (`git grep -n -E 'def|class <name>'` in the named file), and each built-here `grep` check
was run with `git grep -E` on main and is absent today, so it fails now and passes when its producer lands. β's
`chain-event-types` check keeps a path that does not exist yet (`shared/src/shared/run_events.py`, which S22 α may
create) beside one that does: a grep check passes on a match in any of its paths.

**Signal leaves: γ and ι.** The PRD's goal (§1) has two parts. "Now" is delivered in its final form by γ, the live-seam
integration gate (L1, L5–L8); α is an interim copy that γ retires (D18). "Recently" is delivered by ε, the history-seam
integration gate (H22–H24), which reads the records β writes. ε depends on γ, so ε done means the whole goal; γ
done alone means the live half, which the dashboard shows as partial. Revision 6 adds a third part, "after a red
round", delivered by ι, the follow-up-seam integration gate (F22, F23), which depends on ε; so ι replaces ε as the
signal leaf.

**G5 (B + H).** The §9 rows are carried by the leaves that build each side: H1–H21 and H23's audit refusal by β; H22,
H23's panel reading and H24 by ε; L2–L4 and L8 by α; L1 and L5–L8 by γ; F1–F21 by η; F22 and F23 by ι.

**Fixes made at decompose (2026-11-18), and what revision 5 did to them:**

1. Withdrawn 2026-12-14. `ChainDepthBasis` was to move from `orchestrator/src/orchestrator/merge_verify_facts.py`
   into `shared/src/shared/merge_chain.py` for `ChainRoundStarted.basis`. Revision 5 drops the basis field (PRD D32),
   so the shared module needs no orchestrator type and the enum stays where it is. Its mechanical check is gone.
2. Stands. The live probe drops all but six keys per entry, and no `request_id`
   (`dashboard/src/dashboard/data/merge_queue.py::_normalize_entry`). γ's "Currently queued" columns join by request
   id, so `data/merge_queue.py` is in γ's files, and its brief chooses one path: widening the normalizer or carrying
   the keys (`request_id`, `chain`, `alone`, `alone_reason`, `in_scan`, `cleared_at`) in the `merge_chains`
   projection.
3. Moot since 2026-11-18 (δ withdrawn; γ's edge on it removed).
4. Moot since 2026-11-18 (δ withdrawn).

**Changed in revision 5 (2026-12-14).** The four bindings that named the un-chained mark or the chain policy are
replaced: β's `unchained-mark` by `verdict-evidence-and-observation-id` and `follow-up-owned-by-batch-state`; β's
`red-tip-and-finally-sites-settled-first` (producer task 10624, cancelled) by the re-resolved `exit-sites`; γ's
`unchained-mark-on-the-wire` by `alone-reason-on-the-wire` and `round-view-on-the-wire`; γ's
`dashboard-reads-round-view` now greps `alone_reason`; γ's `controller-line-on-the-wire` regains a check (`batching`
in `worker.py`), after its grep on the deleted `chain_policy.py` was dropped on 2026-12-13. β's `depth-policy` is
`batch-plan`; β gains `settled-record-carries-observation-id`; β's `merge-verify-carries-chain-ids` is
`merge-verify-carries-chain-id`. The task records of 10759, 10761 and 10762 carry the same checks.

**Producers outside this batch (read 2026-12-14).** Done: 8528, 10721, 8222, 10619, 10620, and the merge-batches
tasks 11049, 11051, 11052, 11053, 11055. Pending and not cancelled: 10621, 9852 (with 9800 upstream), 8547.
Cancelled and no longer a producer: 10624.

**G7.** All four live tasks were walked against `docs/legibility/design-invariants.md` for revision 5. No waivers.

- α: INV-13: the reader prints "orchestrator predates task 5371" when `restart_drain` is absent and an unknown with
  the probe error on a failed probe. INV-9: "is X verifying" has one home, `restart_drain.verifies_in_flight[]` (D21).
  INV-10: the fixture skeleton test executes the projector. INV-6: the panel claims no liveness beyond one reply.
- β: INV-1: constructor-checked typed records, I1–I5. INV-2: settles carry outcome, stop, cause and fault; rejected
  records name field and value. INV-5: one wire module. INV-7: open rounds are bounded by verifies in flight plus
  builds; a restart leaves unsettled records that panels label. INV-9: D15; what follows a red round has one home,
  `BatchState`, and β records none of it (D30); the tip's outcome is read from the `VerdictFacts` the lane routes on.
  INV-10: lane-scene behaviour tests and an executable audit. INV-11: D16, a fail-safe ledger whose failures are
  recorded as events. INV-12: any ratchet raise names this task. INV-13: the audit refuses an unrecorded window.
  INV-15: the ledger changes no pick, batch, hold or verify, so it is declared "not scheduling state" in task 11062's
  register when that exists.
- γ: INV-9: it extends the one `_verifies_in_flight` derivation and does not add a second; the round view has one
  list, `rounds[]`; `chain_reservations[]` becomes tests-only (D22). INV-10: the fixture regenerator. INV-5: the
  fixture is the one pin of the live wire (D23). INV-6: "cleared at" states the tip the wire gives, not a present
  state. INV-13: the keys it reads (`cleared_at`, `alone`, `in_scan`, `evidence`, `rates`) are served on main and
  their producers have written in production (PRD §3).
- δ: withdrawn 2026-11-18 (esc-8528-11 ruling).
- ε: INV-13: "β not deployed" (D26). INV-11: undecodable rows are counted and shown (I5, H24). INV-1: totality test
  for `CHAIN_OUTCOME_FAMILY`.
- INV-3, INV-4, INV-8 and INV-14 have no hit in any task.


## α — "Verifying now" from the live reply

_Interim live panel before 8528; its task-id decided-link flag is retired by γ (PRD D18, D24)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| verifies-in-flight-on-the-reply | `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.snapshot` `grep:orchestrator/src/orchestrator/merge_lane/types.py::VerifyInFlight.to_wire` wired: snapshot serves restart_drain.verifies_in_flight from _verifies_in_flight (task 5371, done) | PASS | — |
| chain-reservations-on-the-reply | `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.snapshot` `grep:orchestrator/src/orchestrator/merge_lane/chain_reservation.py::ChainReservations.snapshot` wired: snapshot serves chain_reservations[] (task 7720, done) and entries[].verify_base (task 5447) | PASS | — |
| probe-site-sees-the-raw-reply | `grep:dashboard/src/dashboard/data/merge_queue.py::_probe_live_one` holds the raw reply before `grep:dashboard/src/dashboard/data/merge_queue.py::_normalize_entry` drops all but six keys | PASS | — |
| live-freshness-bound | `grep:dashboard/src/dashboard/data/merge_queue.py::LIVE_QUEUE_FRESHNESS_BOUND_SECONDS` | PASS | — |
| jsdom-harness-and-wire-fixtures | `grep:dashboard/tests/js/dom_harness.mjs` `grep:dashboard/tests/js/wire_fixtures.mjs` | PASS | — |
| merge-tab-mount-point | `grep:dashboard/src/dashboard/static/redux/tabs.jsx` (MergeTab, a JSX component) | PASS | — |
| projector-module | built here: dashboard/src/dashboard/data/merge_chains.py, a pure projection serving the verifying_now Datum | PASS | grep `verifying_now` in dashboard/src/dashboard/data/merge_chains.py, present |
| verifying-now-panel | built here: dashboard/src/dashboard/static/redux/merge_chains.jsx | PASS | grep `verifying_now` in dashboard/src/dashboard/static/redux/merge_chains.jsx, present |
| live-wire-fixture | built here: shared/tests/fixtures/merge_queue_snapshot_chain.json, captured once from df's real get_merge_queue reply (D23) | PASS | grep `verifies_in_flight` in shared/tests/fixtures/merge_queue_snapshot_chain.json, present |
| decided-link-flag-and-unknowns | built here: the task-id flag (D18) and the two unknown readings (L3, L4) | PASS | manual: Rendering states pinned by L3, L4 and the jsdom states; the flag text is interim (γ replaces it), so a text grep would pin a copy γ retires. |

## β — the merge lane records chain rounds

_Revision 5 (2026-12-14): rounds only. What follows a red round is BatchState's record (PRD D30); the ChainDepthBasis move of the first decompose is withdrawn (D32)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| batch-plan | `grep:orchestrator/src/orchestrator/merge_lane/batch_rule.py::plan_members` `grep:orchestrator/src/orchestrator/merge_lane/batch_rule.py::RulePlan` `grep:orchestrator/src/orchestrator/merge_lane/types.py::InflightEntry` wired: a dispatch's planned members and their kinds ride on the in-flight entry as rule_plan and chain_plan (tasks 11053 and 11055, done) | PASS | — |
| verdict-evidence-and-observation-id | `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._take_verdict` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._record_verdict` `grep:orchestrator/src/orchestrator/merge_lane/observation.py::write_merge_observation` `grep:shared/src/shared/merge_evidence.py::VerdictFacts` wired: every verdict of a dispatched entry mints an observation id and carries its evidence class (task 11049, done) | PASS | — |
| follow-up-owned-by-batch-state | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::red_batch_route` wired: a red batch begins a scan or takes the fallback under the observation id (tasks 11051 and 11052, done); β records none of it | PASS | — |
| exit-sites | `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._build_planned_chain` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._tear_down_inflight_entry` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._land_chain_prefix` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._void_and_remerge` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._land_rebased_or_park_gate` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._finalize_landed_by_successor` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._finalize_inflight` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._end_chain_reservation` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._expire_chain_reservations` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.stop` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._end_inflight_verifies` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._advance_candidate` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._land_advanced_candidate` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._candidate_after_gate` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._block_exhausted_landing` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._settle_advance` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._retire_if_cancelled_during_gate` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._requeue_voided_known_red_pass` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._dispatch_rebased_head` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._cancel_adopted_verify` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::_HALT_ADVANCE_RESULTS` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._take_verdict` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._settle_chain` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._abort_abandoned` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._abort_operator_halt` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._abort_no_progress` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._on_verify_error` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._on_runner_unavailable` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._on_lane_unavailable` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._cap_out_contended_lane` `grep:orchestrator/src/orchestrator/merge_lane/verify_dispatch.py::VerifyDispatcher._start_verify` | PASS | — |
| abort-causes | `grep:orchestrator/src/orchestrator/merge_lane/verify_cancellation.py::VerifyCancelCause` `grep:orchestrator/src/orchestrator/verify_runner.py::RunnerUnavailable` `grep:orchestrator/src/orchestrator/git_ops.py::MergeVerifyLeaseContended` | PASS | — |
| emit-seams | `grep:orchestrator/src/orchestrator/merge_verify_facts.py::MergeVerifyDispatchFacts` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._emit_verdict_voided` `grep:orchestrator/src/orchestrator/merge_lane/dead_base_ledger.py::DeadBaseKiller` `grep:orchestrator/src/orchestrator/merge_lane/types.py::ChainResult` | PASS | — |
| event-store-reads-and-emit | `grep:orchestrator/src/orchestrator/event_store.py::EventStore.fetch_events_by_type_all_runs` `grep:orchestrator/src/orchestrator/event_store.py::EventStore.emit` `grep:orchestrator/src/orchestrator/event_store.py::EventStore.__init__` (emit never raises; the constructor creates a missing store) | PASS | — |
| lifetime-budget-sources | `grep:orchestrator/src/orchestrator/verify.py::merge_verify_command_budget_secs` `grep:orchestrator/src/orchestrator/config.py::MergeDeepConfig.chain_build_timeout_secs` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.MAX_CAS_RETRIES` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.MAX_POST_MERGE_VERIFY_TIMEOUTS` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES` | PASS | — |
| public-fault-seams-for-lane-scenes | `grep:orchestrator/tests/_merge_lane_fakes.py::make_lane` `grep:orchestrator/tests/_merge_lane_fakes.py::pinned_batch_size` `grep:orchestrator/tests/_merge_lane_fakes.py::TreeScanRunner` `grep:orchestrator/tests/test_merge_speculation.py::_AdvanceFailingGitOps` | PASS | — |
| ratchet-raise-home | `grep:orchestrator/tests/merge_lane_ratchet_raises` | PASS | — |
| round-records | built here: shared/src/shared/merge_chain.py frozen records with to_event_data/from_event_data | PASS | grep `^class (ChainRoundStarted\|ChainRoundSettled\|ChainRecordRejected)\b` in shared/src/shared/merge_chain.py, present |
| settled-record-carries-observation-id | built here: ChainRoundSettled.observation_id, the join key to the lane's own rows (PRD D7) | PASS | grep `observation_id` in shared/src/shared/merge_chain.py, present |
| ledger | built here: orchestrator/src/orchestrator/merge_lane/chain_rounds.py::ChainRounds | PASS | grep `^class ChainRounds\b` in orchestrator/src/orchestrator/merge_lane/chain_rounds.py, present |
| chain-event-types | built here: merge_chain_round_started, merge_chain_round_settled, merge_chain_record_rejected in EventType wherever it lives at dispatch | PASS | grep `merge_chain_record_rejected` in orchestrator/src/orchestrator/event_store.py, shared/src/shared/run_events.py, present |
| merge-verify-carries-chain-id | built here: MergeVerifyDispatchFacts gains chain_id | PASS | grep `chain_id` in orchestrator/src/orchestrator/merge_verify_facts.py, present |
| audit-script | built here: scripts/check_chain_round_records.py | PASS | grep `runs-db` in scripts/check_chain_round_records.py, present |
| ledger-fails-safe | built here: no ChainRounds method raises into the lane; a bad record becomes merge_chain_record_rejected (D16, H20) | PASS | manual: A behavioural property; H20 asserts it through a lane scene and a raising sink. |
| audit-refuses-vacuous-windows | built here: the audit refuses a missing path and a window with deep verifies and no round records (H21, H23) | PASS | manual: Behaviour of the script over fixture stores; H21 and H23 run it. |

## γ — snapshot round view; round, queue and controller lines

_Revision 5 (2026-12-14): no unchained_mark and no chain_policy block; the queue labels read the lane's batch state and the round view is a top-level rounds[] (PRD D31, D21)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| ledger-round-lookup | producer:task-β upstream (ChainRounds.round_of, chain_id on InflightEntry) | PASS | — |
| live-panel-and-fixture | producer:task-α upstream (data/merge_chains.py, merge_chains.jsx, shared/tests/fixtures/merge_queue_snapshot_chain.json) | PASS | — |
| batch-state-and-rates-on-the-snapshot | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState.alone_reason` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState.in_scan` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState.cleared_at` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState.rebuilt_ok` `grep:orchestrator/src/orchestrator/merge_evidence_config.py::MergeEvidenceConfig` wired: snapshot serves entries[].cleared_at, .alone, .in_scan and top-level evidence and rates (tasks 11051, 11052 and 11053, done) | PASS | — |
| snapshot-and-in-flight-derivation | `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.snapshot` `grep:orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._verifies_in_flight` `grep:orchestrator/src/orchestrator/merge_lane/types.py::VerifyInFlight` `grep:orchestrator/src/orchestrator/merge_lane/chain_reservation.py::ChainReservations.holds` | PASS | — |
| entry-normalizer-drops-new-keys | `grep:dashboard/src/dashboard/data/merge_queue.py::_normalize_entry` keeps six keys and no request_id today; γ widens it or carries the keys in the projection | PASS | — |
| alone-reason-on-the-wire | built here: entries[].alone_reason and entries[].chain | PASS | grep `alone_reason` in orchestrator/src/orchestrator/merge_lane/worker.py, present |
| round-view-on-the-wire | built here: top-level rounds[] with members, kinds, decided, phase and build_deadline_ts | PASS | grep `build_deadline_ts` in orchestrator/src/orchestrator/merge_lane/worker.py, orchestrator/src/orchestrator/merge_lane/types.py, present |
| controller-line-on-the-wire | built here: top-level batching with enabled, max_fresh and max_total | PASS | grep `batching` in orchestrator/src/orchestrator/merge_lane/worker.py, present |
| fixture-regenerator | built here: orchestrator/tests/test_merge_queue_snapshot_chain_fixture.py | PASS | grep `merge_queue_snapshot_chain\.json` in orchestrator/tests/test_merge_queue_snapshot_chain_fixture.py, present |
| dashboard-reads-round-view | built here: the projection reads rounds[], alone_reason, in_scan, cleared_at and batching | PASS | grep `alone_reason` in dashboard/src/dashboard/data/, present |
| task-id-flag-retired | built here: per-member decided replaces α's task-id flag (D18) | PASS | manual: L5 asserts the decided member renders; the retired flag's wording is α's choice, so an absent-grep would pin unknown text. |

## δ — withdrawn 2026-11-18

Leo's ruling on esc-8528-11 removed 8528's bisect rounds, so there is nothing to count apart. Task 10760 is
cancelled and its three delivered checks (`bisect_rounds` ×2, `bisect`) retired with it; the sidecar carries no δ
block.

## ε — "Chain rounds" history panel

_Revision 5 (2026-12-14): rounds only; what follows a red round is not read (PRD D30)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| runs-read-model | producer:task-9852 upstream (shared/src/shared/runs_read/merge_lane.py, OUTCOME_FAMILY, OutcomeFamily, contract rows); producer:task-9800 upstream (shared.runs_read RunsQuery, orchestrator/tests/test_runs_read_contract.py) | PASS | — |
| round-records-and-events | producer:task-β upstream (shared/src/shared/merge_chain.py from_event_data, the three event types) | PASS | — |
| live-panel-current-shape | producer:task-γ upstream (data/merge_chains.py, merge_chains.jsx) | PASS | — |
| recent-deep-verify-list | producer:task-8547 upstream (the one list of recent deep verifies, A-8547) | PASS | — |
| outcome-colours-module | `grep:dashboard/src/dashboard/data/outcome_colors.py` `grep:dashboard/tests/test_outcome_colors.py` | PASS | — |
| chain-rounds-query | built here: chain_rounds, a RunsQuery in runs_read/merge_lane.py | PASS | grep `def chain_rounds\(` in shared/src/shared/runs_read/merge_lane.py, present |
| chain-outcome-family | built here: CHAIN_OUTCOME_FAMILY beside OUTCOME_FAMILY | PASS | grep `^CHAIN_OUTCOME_FAMILY` in dashboard/src/dashboard/data/outcome_colors.py, present |
| chain-rounds-datum | built here: the chain_rounds Datum in the /merge-queue payload | PASS | grep `chain_rounds` in dashboard/src/dashboard/data/merge_chains.py, present |
| pre-beta-store-and-undecodable-rows | built here: 'β not deployed' reading and undecodable count (H23, H24) | PASS | manual: Behaviour over fixture stores; H23 and H24 assert it. |

## ζ — One wire home for the lane's follow-up rows

_Revision 6 (2026-12-31): a move; no row changes shape and no decision changes (PRD D34)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| rows-and-decoders-to-move | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::read_change_row` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::RebuildReport` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::AloneReason` `grep:orchestrator/src/orchestrator/merge_lane/scan_lane.py::read_merge_scan` `grep:orchestrator/src/orchestrator/merge_lane/scan_lane.py::merge_scan_data` `grep:orchestrator/src/orchestrator/merge_lane/culprit_scan.py::ScanInput` `grep:orchestrator/src/orchestrator/merge_lane/culprit_scan.py::ScanVerdict` `grep:orchestrator/src/orchestrator/merge_lane/wire.py::field` wired: the rebuild, the rate window and the readout read rows through them | PASS | — |
| check-already-shared | `grep:shared/src/shared/merge_evidence.py::Check` `grep:shared/src/shared/merge_evidence.py::MergeEvidenceDecodeError` wired: every row decoder raises it | PASS | — |
| row-readers | `grep:orchestrator/src/orchestrator/merge_lane/rule_rates.py::rate_row` `grep:scripts/merge_evidence_readout.py::load_rows` wired: the two readers of ChangeRow that move to the typed rows | PASS | — |
| member-kind | producer:task-β upstream, transitively through ε (shared/src/shared/merge_chain.py MemberKind) | PASS | — |
| decode-error-helpers | producer:task-14036 upstream (one home for the decode-error helpers in merge_lane/wire.py) | PASS | — |
| shared-row-module | built here: shared/src/shared/merge_batch_rows.py, the typed rows with their encoders and decoders | PASS | grep `^class ScanApplied\b` in shared/src/shared/merge_batch_rows.py, present |
| lane-decoder-retired | built here: batch_state.py keeps no second read form of a row | PASS | grep `^class ChangeRow\b` in orchestrator/src/orchestrator/merge_lane/batch_state.py, absent |
| second-kind-retired | built here: batch_rule.py's Kind gives way to MemberKind | PASS | grep `^class Kind\b` in orchestrator/src/orchestrator/merge_lane/batch_rule.py, absent |
| nothing-else-changes | built here: a process importing only shared decodes every existing follow-up row of a copy of df's store, and the readout over a fixed window prints the same text | PASS | manual: A before-and-after comparison over a live store; the moved encoder, decoder and rebuild tests pin it in CI. |

## η — The follow-up rows say what happened; one reader; the audit checks it

_Revision 6 (2026-12-31): keys and one change are added; no lane decision changes (PRD P4)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| one-transition | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState._commit` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::_replay` wired: live changes and the restart replay apply the same decoded row | PASS | — |
| fallback-decision | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::_split_fallback` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::_release` wired: who verifies alone after a scan is decided here, and no row says so | PASS | — |
| every-red-batch-is-routed | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::red_batch_route` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._take_verdict` `grep:orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._settle_release` wired: a settled red batch gets a scan or a fallback; only the release because main is red skips it | PASS | — |
| restart-drops | `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::_drop_unrecovered` `grep:orchestrator/src/orchestrator/merge_lane/batch_state.py::BatchState.rebuild` wired: the rebuild writes one merge_batch_state_rebuild row per start | PASS | — |
| finalized-is-final | `grep:orchestrator/src/orchestrator/merge_lane/queue_store.py::survives_restart` `grep:orchestrator/src/orchestrator/merge_lane/suspension.py::resolved_with_shutdown` wired: a kept request writes merge_suspended, so merge_finalized comes once (task 6310, done) | PASS | — |
| decode-before-write | producer:task-13743 upstream (BatchState._commit decodes a row before it writes it) | PASS | — |
| typed-rows | producer:task-ζ upstream (shared/src/shared/merge_batch_rows.py) | PASS | — |
| round-audit-script | producer:task-β upstream (scripts/check_chain_round_records.py, transitively through ζ) | PASS | — |
| scan-and-restart-scenes | `grep:orchestrator/tests/_batch_state_scene.py::deep_scene` `grep:orchestrator/tests/_merge_lane_fakes.py::TreeScanRunner` | PASS | — |
| placements-on-the-row | built here: placements on scan_applied and scan_abandoned | PASS | grep `^class Placement\b` in shared/src/shared/merge_batch_rows.py, present |
| main-red-route | built here: the main_red change, naming the members of a batch released because main is red | PASS | grep `^class MainRed\b` in shared/src/shared/merge_batch_rows.py, present |
| restart-names-its-drops | built here: dropped_scans and dropped_requests on the rebuild row | PASS | grep `dropped_scans` in shared/src/shared/merge_batch_rows.py, present |
| follow-up-reader | built here: shared/src/shared/merge_follow_up.py follow_ups | PASS | grep `^def follow_ups\(` in shared/src/shared/merge_follow_up.py, present |
| follow-up-audit | built here: the audit script reports and checks the follow-up of each red round | PASS | grep `audit_follow_ups` in scripts/check_chain_round_records.py, present |
| no-decision-changes | built here: F17 and F18, the rebuild and the fitted rates with and without the new keys | PASS | manual: A behavioural equality over scene stores; F17 and F18 assert it. |

## ι — "What followed" in the "Chain rounds" panel

_Revision 6 (2026-12-31): Leo's ruling on gate 11058, question 7 (PRD D33)._

| Capability | Binding | Verdict | Delivered check |
|---|---|---|---|
| chain-rounds-panel | producer:task-ε upstream, transitively through ζ and η (chain_rounds query, Datum and panel) | PASS | — |
| follow-up-reader | producer:task-η upstream (shared/src/shared/merge_follow_up.py follow_ups) | PASS | — |
| row-query-builder | `grep:shared/src/shared/runs_read/events.py::events_of_types` wired: every runs_read/merge_lane.py query composes over it | PASS | — |
| query-contract-test | `grep:orchestrator/tests/test_runs_read_contract.py::test_every_exported_query_constructor_has_a_row` | PASS | — |
| datum-leg | `grep:dashboard/src/dashboard/data/merge_queue.py::_read_leg` wired: a leg that cannot be read is served unknown with its reason | PASS | — |
| jsdom-harness-and-wire-fixtures | `grep:dashboard/tests/js/dom_harness.mjs` `grep:dashboard/tests/js/wire_fixtures.mjs` | PASS | — |
| follow-up-query | built here: follow_up_rows, a RunsQuery in runs_read/merge_lane.py | PASS | grep `def follow_up_rows\(` in shared/src/shared/runs_read/merge_lane.py, present |
| follow-up-on-the-datum | built here: follow_up on each red or no-evidence round of the chain_rounds Datum | PASS | grep `follow_ups` in dashboard/src/dashboard/data/, present |
| follow-up-rendered | built here: the summary and member lines under a red round | PASS | grep `follow_up` in dashboard/src/dashboard/static/redux/merge_chains.jsx, present |
| states-worded-apart | built here: not recorded, written before η, open and unknown each have a wording (F22, F23) | PASS | manual: Rendering states; the jsdom states and F22, F23 assert them. |
