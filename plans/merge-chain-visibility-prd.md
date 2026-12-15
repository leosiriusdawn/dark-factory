# Merge-chain visibility: a live "Verifying now" view, chain rounds recorded by the merge lane, and a "Chain rounds" history panel

**Status:** revision 5 (2026-12-14), decomposed (tasks 10758, 10759, 10761, 10762; δ's 10760 cancelled). Revision 5
is the outcome of gate task 11059 (design gate θ of `plans/merge-pool-batches-prd.md`; Leo's rulings on
esc-11059-1): the un-chained mark and the depth table that revisions 2 to 4 recorded and showed no longer exist.
Earlier history: revision 2 folds in PRD critic pass 1, revision 3 pass 2, revision 4 Leo's ruling on esc-8528-11
(tables at the end). Authored 2026-11-18 from the ruled design note
`plans/merge-chain-dashboard-design-2026-11-17/DESIGN.md` (revision 3, untracked) and Leo's rulings of 2026-11-18.
**Code anchors** in the words list, §2 and §§4 to 10 were re-verified against main `84b4e51535` (2026-12-14) for
revision 5. §3's measured evidence and the Revision 2 to 4 tables are dated history and keep the anchors they were
written with (main `8874271539`, 2026-11-18). Main moves fast: cite by symbol; re-locate at implementation.
**Evidence:** the design note's `seats/` (2026-11-17/18). For revision 5: four scout reports, a critic pass and the
lead's draft, kept outside the repository at `~/.cache/df-11059-visibility/` (workstation), with every count's window
and commit stated where it is used here.

Words used throughout:

- **Round.** One batch verify: the batch rule (`merge_lane/batch_rule.py::plan_members`) chose two or more members
  for a dispatch, the lane reserved the others (*links*) behind the dispatching *owner*, built the cumulative *tip*
  inside the owner's verify task and verified it. Its *members* are the owner and the links. Each member is `new` or
  `cleared`, the kind the rule planned it as. (Revision 5: there is one way of sizing a batch, so a round has no
  basis.)
- **Follow-up.** What the lane does with the members of a red round: a culprit *scan*, or the *fallback* in which
  its new members verify alone. `merge_lane/batch_state.py::BatchState` owns it and records it
  (`plans/merge-pool-batches-prd.md` 6.4). This PRD records nothing about it. It shows it live, from the keys the
  snapshot already serves per request (`in_scan`, `alone`, `cleared_at`), and not in history (D30). (Replaces
  *Isolation*, withdrawn 2026-12-14; *Isolation* had replaced *Search* on 2026-11-18.)
- **Hold.** A `ChainReservation` (`merge_lane/chain_reservation.py`). Expiry ends a hold while its round continues.

## 1. Goal

An operator on the dashboard's Merge Queue section sees, per project:

1. **now:** every merge verify in flight, and for a round its members with their kinds, host, phase, age, and any
   member whose request is already decided; per waiting request, whether it is in a scan, verifies alone and why,
   or was cleared; and whether batching and scanning are on;
2. **recently:** how each round ended (landed whole, a prefix, nothing, tip red, no evidence, voided, cancelled,
   aborted) and why.

The merge lane records rounds as a unit (Leo, Q2), so (2) is read from records, not inferred. What followed a red
round is the lane's own record and is not part of (2) (D30).

## 2. Consumer and user-observable surface (G1)

| Mechanism | Consumer |
|---|---|
| α's `verifying_now` Datum, projected from the one `get_merge_queue` reply | "Verifying now" (new `static/redux/merge_chains.jsx`, mounted from `tabs.jsx::MergeTab`); "Currently queued"'s "in flight ↑" |
| β's round and rejected-record events | ε's `chain_rounds` read; β's audit script (§10) |
| β's `chain_id` on `merge_verify` and on `verdict_voided` | 8547's verify list (A-8547) |
| β's `observation_id` on the settled record | ε's panel prints it on a red round; the operator passes it to `python -m orchestrator.merge_lane.culprit_scan <observation id>` (merge-batches σ1) and reads the lane's rows by it; the phase-2 gate (task 11058) if it adds the follow-up to the panel |
| γ's `rounds[]`, `entries[].chain`, `entries[].alone_reason`, `batching`, `restart_drain.verifies_in_flight[].request_id` | "Verifying now" (round view), "Currently queued" columns, the project head's controller line |
| The snapshot's `entries[].in_scan`, `.alone`, `.cleared_at`, `evidence`, `rates` (merge-batches ρ, σ2, β1; on main) | γ's queue columns and controller line |
| (δ withdrawn 2026-11-18, esc-8528-11 ruling: no bisect rounds to count apart) | — |
| ε's `runs_read/merge_lane.py::chain_rounds`, `CHAIN_OUTCOME_FAMILY` | "Chain rounds" panel |

Recent deep verifies with members are 8547's list (A-8547); this PRD adds no second list.

## 3. Background

**The design note** settles the facts table (F1–F11), the rendering and the round model (its §3–§5). This PRD turns
it into leaves and changes it where code moved (decisions marked *Departs*).

**Measured evidence (2026-11-18; dated history).**

- df `runs.db`, 2026-11-10T16:37Z → 11-17T16:37Z (read at `f7ebb6b0c3`): 138 deep verifies, 86 failed (62.3%);
  singles 237/304 passed; 153 landings carry `landed_via_chain`; reify 22 deep, 0 failed.
- Outcome cannot be joined from events: of 54 deep verifies with member ids, 30 were unattributable; 10 of 234
  `verdict_voided` rows join their verify by sha; a cancelled chain verify records no members (160 cancels,
  ~41.6 h).
- Same window plus to 11-18 (critic, ~16:10Z): 38 pairs of deep verifies overlapped in time; in 13 both were red.
- 2026-11-17 07:00–16:00Z: 11 deep verifies, all red; 8826, cancelled 13:42Z, stayed chained.
- Since 10617 deployed (2026-11-17T20:49Z → 11-18T15:49Z, one run, recount at `d74194d263`): 20 deep verifies,
  5 red; 42 landings via chain.
- Tasks 10721 (four of five rebased heads lost their landing in 6-chains), 10723 (5715 chained twice after voided
  red verdicts; fixed `328a238fbb`), 6267 (six cancelled requests resurrected by the 20:49Z restart).

The dashboard saw none of it: the probe keeps six keys per entry plus `metrics`
(`dashboard/src/dashboard/data/merge_queue.py::_normalize_entry`, `::_probe_live_one`) and reads no `merge_verify`.

**What changed between the note and revision 4** (main `8874271539`, 8528 branch `1a28529270`; dated history):
10617 and 10723 landed (the mark lasted until the task's verdict); a decided link stayed reachable
(`cancel_request` refuses only finalize-window states and the link being landed); Leo's ruling on esc-8528-11
removed 8528's suspect search; `_land_rebased_or_park_gate` can finish the owner through
`_finalize_landed_by_successor`, which runs no walk.

**What changed between revision 4 and revision 5** (main `84b4e51535`, 2026-12-14):

1. `plans/merge-pool-batches-prd.md` landed through its β2 (tasks 11047 to 11055; β2 is merge `a8f997d51c`). The
   un-chained mark is gone: a request's batch state lives in `merge_lane/batch_state.py::BatchState` (`alone` with
   an `AloneReason`, `in_scan`, cleared at a tip). A red batch of two or more members begins a culprit scan, or takes
   the fallback (`batch_state.py::red_batch_route`). `merge_lane/chain_policy.py`, `choose_depth`, `depth_table`
   and `_is_code_verdict` are deleted; the batch rule sizes a batch, and
   `orchestrator/src/orchestrator/merge_verify_facts.py::ChainDepthBasis` has the single member `cost_rule`.
2. The lane still mints no id for a batch. It mints an `observation_id` at each verdict
   (`merge_lane/observation.py::write_merge_observation`, called from
   `merge_lane/inflight_verify.py::InflightVerifyRun._take_verdict`) and writes one `merge_observation` row per
   verdict of a dispatched entry, singles included, with the tested tree's members, the verdict's facts and the
   rule's plan. No row is written when the verify is cancelled, raises, loses its runner or defers on a contended
   lease, and nothing records how a landing walk ended. Those are the gaps the round records fill.
3. The lane records the follow-up itself: a `merge_batch_state` row per change and a `merge_scan` row per scan
   end. df `runs.db`, read-only at 2026-12-14 09:00Z: 288 `merge_observation` rows since 12-07, of which 63 are
   batches (20 red); 138 `merge_batch_state` rows since 12-12 (10 `scan_begun`, 10 `scan_applied`, 3
   `scan_abandoned`, 3 `alone`, 6 `blocked`, 4 `convicted`, 81 `landed`, 21 `forgotten`); 7 `merge_scan` rows.
4. The snapshot (`merge_lane/worker.py::SpeculativeMergeWorker.snapshot`) serves, per entry, `cleared_at`, `alone`
   and `in_scan`, and for an in-flight entry its `tree`; at the top level `evidence: {rebuilt_ok, scanning,
   scan_queue}` and `rates`. It serves no reason for `alone`, no batching switch and no caps.
5. The verify path left `worker.py` (16,508 lines at `84b4e51535`): a dispatch is
   `merge_lane/verify_dispatch.py::VerifyDispatcher`, a verify is `inflight_verify.py::InflightVerifyRun`, and the
   chain is built inside the owner's verify task (task 7824). Of §8.1's 21 end-per-exit rows as revision 4 had
   them, 20 still have a site; the eight walk stops are unchanged.
6. Tasks: 8528, 10721, 5245, 8532 and 8222 are done; 10624, 8932 and 10760 are cancelled; S22's read model (9800,
   9852), 8547, 10621 and this PRD's α (10758) are pending; the merge-batches readout (task 11056,
   `scripts/merge_evidence_readout.py`) is pending.
7. Read as history, the lane's follow-up rows mislead in four ways (critic pass, 2026-12-14; sites in §12). That is
   why D30 leaves the follow-up out of the history panel.

## 4. Sketch of approach

- **α, dashboard only.** Project `restart_drain.verifies_in_flight[]` (task 5371) and `chain_reservations[]`
  (task 7720) from the existing reply into one server-side Datum; render "Verifying now".
- **β.** A fail-safe `ChainRounds` ledger mints a round id, and records how each round started and ended; wire
  records in a new `shared/src/shared/merge_chain.py`; an audit script.
- **γ (after β).** The snapshot exposes the round view, the reason a request is alone and the batching switch; the
  dashboard switches to it and labels each waiting request from the lane's batch state.
- **δ: withdrawn 2026-11-18** (esc-8528-11 ruling; there are no bisect rounds). **ε (after θ, 8547, γ).** "Chain
  rounds", rounds only (D30).
- **Companion corrections** to 8547, 8329, 9852, 9802 and 11058, each order-independent (§11).

## 5. Resolved design decisions

**Leo's rulings, 2026-11-18**

- **D1 (Q1 a).** Retire the speculative hit-rate figures inside 10621. Applied (10621 `updatedAt` 15:40Z).
- **D2 (Q2 a).** The lane records rounds as a unit: an id, a started record, at most one settled record.
- **D3 (Q3 a).** File the pre-8528 live view (α).
- **D4 (Q4).** Moot: 10617 fixed it; follow-ups sequenced in §7.

**Leo's rulings, 2026-12-14 (esc-11059-1, gate task 11059)**

- **D30.** The history panel shows rounds only. What followed a red round (the scan's verdict per member, who was
  sent to verify alone, who was blocked and whom that released) is not recorded by this PRD and not shown by ε. The
  settled record of a round carries the lane's `observation_id` for it (D7), so a reader can join later. Whether
  the panel should show the follow-up is decided at the merge-batches phase-2 gate (task 11058) with the readout's
  output (A-11058, §11). Rejected: a second recorder beside `BatchState` (one fact, two homes: INV-9), and reading
  the lane's rows from the dashboard now (§12).
- **D31.** The live view uses the lane's own words, with reasons. "Currently queued" labels a request "in scan",
  "verifies alone (‹reason›)" or "cleared at ‹sha7›"; the project head carries one controller line (batching
  on or off, scan on or off, the defect rate with its n, the caps). γ adds two keys for it: the reason a request
  is alone, and the batching switch with its caps (§8.2). `entries[].unchained_mark` and the `chain_policy` block
  are withdrawn.
- **D32.** No basis field. The round records and the round view carry no `basis`; the round view shows the
  batch's make-up instead ("5 members: 4 new, 1 cleared"). `ChainDepthBasis` stays in
  `orchestrator/src/orchestrator/merge_verify_facts.py`, and `merge_verify.chain_depth_reason` is untouched.

**Round model**

- **D5.** A round is k ≥ 2 planned members. A request that verifies alone (`BatchState.alone`) is not a round: its
  verify is an ordinary single and carries no chain id (revision 5: `origin_chain_id` is withdrawn with the mark).
- **D6.** The ledger is `merge_lane/chain_rounds.py::ChainRounds` (heuristic 6, one purpose; heuristic 9, deep
  module). It records rounds. `chain_reservation.py` keeps the hold; `BatchState` owns what follows a red round;
  the ledger holds no copy of either and decides nothing.
- **D7 (revision 5).** A round's settled record carries `observation_id`: the id the lane minted for the
  `merge_observation` row of the round's tip verdict, which is also the red set of `BatchState`'s rows and the
  scan's id. The ledger is told it at the verdict and only when the dispatch covered two or more own members, so the
  solo verdict of an owner whose build declined is never attached. It is a join key, not a claim that a row exists:
  a verdict whose facts never reached the lane mints none (null), and a failed write leaves an id with no row.
- **D8 (*Departs*).** Settles are keyed by `chain_id`, minted as the in-flight entry of a planned batch is built
  (`merge_lane/verify_dispatch.py::VerifyDispatcher._start_verify`) and carried on
  `merge_lane/types.py::InflightEntry`, never by owner request id (one request can own several rounds in turn, e.g.
  a voided round and then a fresh one). A dispatch that fails before its entry exists never had a round. Every exit
  has a named end (§8.1 table). `_end_chain_reservation` takes `chain_id` and an end, and settles as the fallback,
  so callers added later are covered; specific sites settle first and the latch keeps the first. A fallback settle
  is recorded as `aborted`/`unattributed`, which the audit counts and the H-rows keep at 0.
- **D9 (*Departs*).** Outcomes add `head_not_landed` (tip green, owner not on main), `tip_no_evidence` (revision 5:
  the tip's verdict carried no evidence) and a typed `fault` for `head_not_landed` and `aborted`. The
  landed-by-successor exit is `landed_prefix`, `landed 1`, `stop head_landed_by_successor`.
- **D10.** `ChainStop` has eight arms: the six exits of `_land_chain_prefix`'s five `break`s (the halt and CAS
  cases share one, split by `_HALT_ADVANCE_RESULTS`), plus `head_landed_by_successor` and `walk_interrupted` (the
  owner advanced, then the walk was cut off, e.g. cancelled after `stop()`). They are log lines today
  (INV-11). `lease_contended` is the walk's own `except` arm for `MergeVerifyLeaseContended` and
  `MergeVerifyLeaseHeld`; whether `advance_main` can still raise either was last checked on 2026-11-18 (it could
  not), so the arm may be defensive.
- **D11 (*Departs*).** `started` carries `tip_budget_deadline_ts` (build deadline + merge-verify command budget) and
  `lifetime_deadline_ts` = tip budget + `MAX_CAS_RETRIES` × (1 + `MAX_POST_MERGE_VERIFY_TIMEOUTS` +
  `MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES` + `MAX_POST_MERGE_VERIFY_NARROWED_RETRIES`) × budget. The lifetime is
  advisory: a full gate re-verify leaves the round (task 8525: it becomes a dispatch of the rebased head,
  `_dispatch_rebased_head`), so only a parked gate keeps one open. Panels claim no liveness.
- **D12 (revision 5).** β emits round records only. ε reads only round records, never `merge_verify`, and nothing
  of the follow-up (D30). No "back to lane" figure.
- **D13.** Withdrawn 2026-11-18 (esc-8528-11 ruling).
- **D14.** Withdrawn 2026-12-14 (D32): there is no basis to type.
- **D15 (*Departs*).** No R2: `merge_verify`'s members are one verify's built set; `started`'s are a round's planned
  set; `merge_observation`'s tree is what one verdict tested. Three facts, one home each (INV-9).
  `merge_verify_cancelled` gains no chain fields here.
- **D16 (new, blocker 1).** The ledger is optional observability and fails safe: no `ChainRounds` method raises into
  the lane. A record that fails construction or emission becomes a `merge_chain_record_rejected` event naming
  record type, `chain_id`, field and value (INV-2), and a WARNING log. That event is the single home of the fact: ε
  and the audit count it; no in-memory counter (`EventStore.emit` never raises, so a store failure is not a ledger
  branch). Lease, permit and chain-lane releases never depend on the ledger.

**Live view**

- **D17 (*Departs*).** α touches no orchestrator file and adds no orchestrator test. Request ids, per-member
  `decided` and the round id come in γ from the ledger. (Its first reason, staying out of task 8528's plan, is
  history: 8528 landed.)
- **D18.** α's decided-link flag is keyed by task id within one reply: a reserved link task with no `entries[]` row
  reads "⚠ no live request (cancelled while chained)", or "landing" when its owner's kind is `finalizing`. Its
  limit (a duplicate live request for the task hides it) is in the title. γ's `decided` replaces it. It does not
  show 6267's case: a resurrected request is live and listed (*Departs* from the note's §9).
- **D19.** Replaced 2026-12-14 by D31 (the mark it served is gone).
- **D20.** The projector is a pure function in `data/merge_chains.py`, called on the one probe reply (one-datum
  PRD, sketch item 1 and decision 11): a server-side Datum with `LIVE_QUEUE_FRESHNESS_BOUND_SECONDS`; a failed
  probe is `unknown` with its reason (no persisted chain history exists). γ2's `project` callable calls it (A-9802).
- **D21.** "Is X verifying" has one owner, `restart_drain.verifies_in_flight[]`. "Currently queued" shows
  "in flight ↑" from it, by task id under α and request id under γ. Those rows are copied into the fleet heartbeat
  and kept in `fleet_drain` events (`orchestrator/src/orchestrator/fleet_drain.py`), so γ adds only `request_id` to
  them; the round view lives in its own list (§8.2).
- **D22.** `chain_reservations[]` stays on the wire for the lane's tests only; no dashboard reader uses it after γ.
- **D23.** The live wire is pinned by one committed fixture, `shared/tests/fixtures/merge_queue_snapshot_chain.json`.
  α captures it once from df's real `get_merge_queue` reply, taken while a chain is reserved, and the dashboard
  tests check its type skeleton against the keys the projector reads; γ adds the orchestrator test that regenerates
  it from a live lane scene and fails on skeleton drift.
- **D24 (*Departs*, critic 7).** α is the live panel only. "Recent deep verifies" is dropped: 8547's list carries
  members (A-8547). This removes α's runs.db decode, its `chain_telemetry` edit and θ's extra port.
- **D25.** P2 and P3 of the note are one leaf (γ).

**History view**

- **D26.** `chain_rounds` is a `RunsQuery` in θ's `runs_read/merge_lane.py`; no raw SQL outside the read model
  (S22 ω). The only join is round ↔ settle, on the minted id. A store with no round record reads "no chain-round
  record in this runs.db (β not deployed)", not "no rounds" (INV-13).
- **D27.** Badges come from `CHAIN_OUTCOME_FAMILY: Mapping[ChainOutcome, OutcomeFamily]` in
  `data/outcome_colors.py`, beside θ's `OUTCOME_FAMILY`, with a totality test.
- **D28.** Withdrawn 2026-11-18 (esc-8528-11 ruling).
- **D29.** The lane gains calls, not logic: about 25 sites in β across `worker.py`, `inflight_verify.py` and
  `verify_dispatch.py`, about 6 in γ. The merge-lane ratchet bounds cognitive complexity per function; β and γ
  plan an authorised-raise entry under `orchestrator/tests/merge_lane_ratchet_raises/` if a function moves. If task
  11062's register guard has landed, the ledger is declared there as "not scheduling state" (INV-15: it changes no
  pick, batch, hold or verify).

## 6. Pre-conditions (G3)

Verified on main `84b4e51535` unless a task is named.

| Assumed capability | Evidence or prerequisite |
|---|---|
| `restart_drain.verifies_in_flight[]` | `worker.py::SpeculativeMergeWorker._verifies_in_flight`, `merge_lane/types.py::VerifyInFlight.to_wire` |
| `chain_reservations[]`, `entries[].verify_base` | `ChainReservations.snapshot`; `snapshot`'s entry builder (task 5447) |
| The batch plan, its members and kinds | `merge_lane/batch_rule.py::plan_members`, `::RulePlan` (`members: Candidate(request_id, kind)`), on `merge_lane/types.py::InflightEntry.rule_plan` and `.chain_plan` |
| The verdict's evidence class | `shared/src/shared/merge_evidence.py::VerdictFacts`, `::Evidence`, `::NoEvidence`; `merge_lane/observation.py::verdict_facts` |
| The verdict site and the observation id | `inflight_verify.py::InflightVerifyRun._take_verdict`, `::_record_verdict`; `observation.py::write_merge_observation` |
| Batch state per request | `batch_state.py::BatchState.alone`, `.alone_reason`, `.in_scan`, `.cleared_at`, `.rebuilt_ok` |
| The batching switch and caps | `merge_deep.chain_cap` (read in `worker.py::SpeculativeMergeWorker._deep_chain_placement`); `orchestrator/src/orchestrator/merge_evidence_config.py` (`max_fresh`, `max_total`) |
| A round adopted by a later containing verify | `worker.py::SpeculativeMergeWorker._adopt_contained_entries`, `::_cancel_adopted_verify`; `merge_lane/vouching_verdict.py::VouchingVerdict` |
| Walk faults through public seams | `orchestrator/tests/_merge_lane_fakes.py::make_lane` takes any `git_ops`; `test_merge_speculation.py::_AdvanceFailingGitOps` overrides `advance_main` |
| A pinned batch size and a scripted scan in a lane scene | `_merge_lane_fakes.py::pinned_batch_size`, `::TreeScanRunner` |
| Abort causes | `merge_lane/verify_cancellation.py::VerifyCancelCause`; `InflightVerifyRun._abort_abandoned`, `._abort_operator_halt`, `._abort_no_progress`; `worker.py::SpeculativeMergeWorker._tear_down_inflight_entry` (cascade, gate re-anchor) |
| Event reads for the audit | `event_store.py::EventStore.fetch_events_by_type_all_runs` |
| `shared.runs_read`, `runs_read/merge_lane.py`, `OUTCOME_FAMILY` | S22 β 9800, θ 9852 (pending) → ε |
| jsdom harness, wire fixtures | `dashboard/tests/js/dom_harness.mjs`, `wire_fixtures.mjs` |

## 7. Cross-PRD relationship and seam owners (G4)

Task store (read 2026-12-14): 8528, 10721, 5245, 8532, 8222, 10619, 10620 and 11055 are done; 10624, 8932 and
10760 are cancelled; 9766, 9800, 9802, 9852, 8547, 8329, 10621, 6267, 9133, 4767, 8359, 10588, 11056, 11061 and
11062 are pending.

| Other | Direction | Seam | Owner | Status |
|---|---|---|---|---|
| `plans/merge-pool-batches-prd.md` | consumes | `BatchState`'s per-request keys on the snapshot, `evidence`, `rates`; the verdict's `VerdictFacts`; the `observation_id` | that PRD defines what follows a red batch and how a batch is sized, and records it; this PRD shows the live state and records rounds | landed through β2 |
| Task 11056 (merge-batches readout) | same facts | it adds `chain_build {reserved, built, truncated_reason}` to `merge_observation`; β's settled record carries `built` and `truncated_reason` for every round, including those that never reach a verdict. Both are set from the one `ChainResult` in one call path (named reconciliation, INV-9); ε reads β's | each its row; either order | pending |
| Task 11058 (merge-batches phase-2 gate) | decides | whether the history panel shows the follow-up (D30, A-11058) | Leo, there | pending |
| S22 (`plans/review-all-s22-dashboard-readers-and-aggregation-prd.md`) | consumes | `runs_read`, θ's module and `OUTCOME_FAMILY`, γ2's probe helper, ω's guard | S22; ε adds its constructor and row; A-9852, A-9802 (either order) | queued |
| 11061, 11062 | same files | `worker.py`; 11062's register guard names every attribute of the lane's stateful classes | file locks; β declares the ledger in the register if 11062 landed first | pending |
| 6267 | none here | merge journal | 6267 | pending |
| 8547 | produces for | `chain_id` and members on deep rows | 8547 (A-8547) | behind θ |
| 8329 | shared emit site | `verdict_voided` gains `verify_elapsed_ms` (8329) and `chain_id` (β), additive | each its key | pending |
| 10621 | consumes | the shared telemetry module, the card | 10621 | pending |
| Fleet drain | reads | `restart_drain.verifies_in_flight[]` rows are copied into the heartbeat and `fleet_drain` events | `fleet_drain.py`; γ adds one key, `request_id` | on main |
| 9133, 4767 | none | probe, `merge_verify.depth`; nothing here reads them | those tasks | pending |
| 8359, 10588 | same file | `types.py` split; β and γ edit `InflightEntry` and `VerifyInFlight` | file locks; second lander rebases | pending |

No reciprocal ownership remains. No out-of-batch task gains an edge on this batch: same-file serialisation with
S22, 8547, 11056, 11061 and 11062 relies on the orchestrator's `metadata.files` locks, as it does for 8359 and
10588.

## 8. Contract (B + H)

B + H because four packages are touched, the producer seam is the merge lane, and two consumers (8547, ε) read β.

### 8.1 Round records and the ledger

`shared/src/shared/merge_chain.py`: frozen dataclasses with `to_event_data()` / `from_event_data()`, shared by
producer and every decode (heuristic 11; INV-5); stdlib and local types only (heuristic 13).

```
ChainMember(request_id: str, task_id: str, kind: MemberKind)            # the kind the batch rule planned it as
ChainRoundStarted(chain_id, owner: ChainMember, members: tuple[ChainMember, ...],     # planned, land order, owner first
                  tip_budget_deadline_ts: float, lifetime_deadline_ts: float)
ChainRoundSettled(chain_id, outcome: ChainOutcome, built: int | None, truncated_reason: str | None,
                  landed: int, stop: ChainStop | None, cancel_cause: str | None,  # a VerifyCancelCause value
                  fault: ChainFault | None, no_evidence: str | None,              # a NoEvidence value
                  observation_id: str | None,                                    # D7
                  vouched_by: str | None,          # request id of the verify the round landed on, when not its own
                  finals: tuple[ChainFinal, ...])
ChainFinal(request_id: str, final: MemberFinal)
ChainRecordRejected(record_type: str, chain_id: str | None, field: str, value: str, error: str)
```

Enums: `MemberKind` ∈ `new`, `cleared`. `ChainOutcome` ∈ `build_declined`, `landed_whole`, `landed_prefix`,
`tip_red`, `tip_no_evidence`, `head_not_landed`, `voided_at_adoption`, `cancelled`, `aborted`, `shutdown`.
`ChainStop` ∈ `link_taken_elsewhere`, `link_abandoned`, `cas_not_advanced`, `halt_fault`, `lease_contended`,
`link_raised`, `head_landed_by_successor`, `walk_interrupted`. `ChainFault` ∈ `verify_raised`,
`runner_unavailable`, `verify_lease_contended`, `rebased_at_gate`, `gate_red`, `cas_exhausted`, `finalize_raised`,
`unattributed`. `MemberFinal` ∈ `landed`, `restored`, `blocked`, `cancelled`, `not_built`.

Events (in `EventType`, `orchestrator/src/orchestrator/event_store.py` today; S22 α moves members verbatim):
`merge_chain_round_started`, `merge_chain_round_settled`, `merge_chain_record_rejected`. `merge_verify` gains
`chain_id` through `merge_verify_facts.py::MergeVerifyDispatchFacts`, null on a verify that is not a round's tip;
`verdict_voided` gains `chain_id` and `killer.chain_id` (site `chain_released`).

**The tip's outcome** comes from `VerdictFacts.evidence`, the value the lane itself routes on (one code path;
INV-9): `PASS` goes on to adoption and the walk; `RED` is `tip_red`; `NONE` other than a trivial pass is
`tip_no_evidence` with its `NoEvidence` value; a verdict whose facts never reached the lane is `tip_no_evidence`
with `no_evidence` null and `observation_id` null.

**Invariants** (checked at construction, raising `ValueError` naming field and value, which the ledger turns into
a rejected record; checked again by the audit):
- I1. At most one settle per `chain_id` (the ledger's latch).
- I2. `members[0] == owner`; distinct request ids; `len(members) >= 2`.
- I3. `built` and `landed` count members including the owner (`built` = `merge_verify.chain_items`), `built` null
  when no build finished. `finals` names every planned member once; `landed == count(final == landed)`.
- I4. `build_declined` ⇒ `built null`, every final `not_built`, `observation_id null` (the owner verifies alone
  outside the round). `landed_whole` ⇒ `landed == built`. `landed_prefix` ⇒ `1 <= landed < built`, `stop` set.
  `tip_red`, `tip_no_evidence`, `voided_at_adoption`, `head_not_landed`, `cancelled`, `aborted`, `shutdown` ⇒
  `landed 0` (a round whose owner advanced never takes these ends).
  `cancel_cause` iff `cancelled`; `fault` iff `aborted` or `head_not_landed`; `stop` iff `landed_prefix`;
  `no_evidence` only with `tip_no_evidence`. `observation_id` is otherwise unconstrained: a round that is cancelled
  or aborted after its verdict was taken keeps it.
- I5. `from_event_data` on an unknown enum raises `ChainRecordError(field, value)`; ε counts and shows such rows.

**Ledger** `ChainRounds(sink, clock)`, holding `(request_id, task_id, kind)` triples, never request objects
(heuristic 5): `mint(...) -> chain_id`; `note_member_landed(chain_id, request_id)`;
`note_verdict(chain_id, observation_id)`; `settle(chain_id, end) -> bool`; `round_of(request_id)`;
`settle_open_for_shutdown(finalizing)`. `note_member_landed` is called for the owner where it advances
(`worker.py::SpeculativeMergeWorker._land_advanced_candidate`) and for each link the walk lands. `note_verdict` is
called in `_take_verdict` once the observation id is in hand and before the lane's own
`ChainPlanning.note_verdict`, which may raise; the tip's settle follows it. **None raises** (D16). Bound (INV-7):
open rounds ≤ verifies in flight + builds.

**End per exit** (re-derived at `84b4e51535`; β re-derives every row from the code as it finds it; a row it cannot
place is a stop for the leaf: escalate). `IVR` is `inflight_verify.py::InflightVerifyRun`; other sites are
`worker.py::SpeculativeMergeWorker`.

| Exit | Site | End |
|---|---|---|
| Build returns None or raises | `_build_planned_chain` (its None arm and its except arm) | `build_declined` |
| Cancelled during the build | the canceller's row below | that row's end, `built null` |
| Tip verdict red | `IVR._take_verdict`, before `IVR._settle_chain` requeues the owner | `tip_red` |
| Tip verdict with no evidence (timed out, infra, low-disk skip), or no facts reached the lane | same | `tip_no_evidence` |
| Owner abandoned mid-verify | `IVR._abort_abandoned` | `cancelled`, `abandoned` |
| Operator halt | `IVR._abort_operator_halt` | `cancelled`, `operator_halt` |
| No-progress abort | `IVR._abort_no_progress` | `cancelled`, `no_progress`; the owner's final is `blocked` at the strike cap, else `restored` |
| Tip verify raised, or the lane's verdict settle raised | `IVR.run`'s `except Exception` → `IVR._on_verify_error` | `aborted`, `verify_raised` |
| Runner unavailable | `IVR._on_runner_unavailable` | `aborted`, `runner_unavailable` |
| Contended verify lease | `IVR._on_lane_unavailable`; `IVR._cap_out_contended_lane` | `aborted`, `verify_lease_contended`; the owner's final is `blocked` at the cap-out |
| Cascade / gate re-anchor | `_tear_down_inflight_entry`, before its teardown await | `cancelled`, its cause |
| Adopted by a later containing green verify | `_cancel_adopted_verify` (`TIP_ADOPTED`) | none here: the round lands on the adopter's verdict and settles at its walk's end, with `vouched_by` |
| Tip green, walk ends | end of `_land_chain_prefix` (every `break`) | `landed_whole` / `landed_prefix` + stop |
| Voided at adoption | `_void_and_remerge` | `voided_at_adoption` |
| Landed by successor | `_land_rebased_or_park_gate` → `_finalize_landed_by_successor` | `landed_prefix`, `head_landed_by_successor` |
| Gate re-verify becomes a dispatch | `_finalize_inflight`'s gate-resume arm → `_dispatch_rebased_head` | `head_not_landed`, `rebased_at_gate` |
| Gate red; gate attempts or CAS exhausted | `_candidate_after_gate`; `_admit_gate_attempt`; `_advance_candidate` | `head_not_landed`, `gate_red` / `cas_exhausted` |
| Owner abandoned at finalize | `_finalize_inflight`'s pass arm; `_admit_gate_attempt`; `_advance_candidate` | `cancelled`, `abandoned` |
| Exception in finalize, owner not advanced | `_finalize_inflight`'s `finally` fallback | `aborted`, `finalize_raised` |
| Walk cut off after the owner advanced (cancel) | `_finalize_inflight`'s `finally` fallback | `landed_prefix` (or `landed_whole`), `stop walk_interrupted`, `landed` from `note_member_landed` |
| A hold ends | `_end_chain_reservation` | none: hold end; the fallback settle of D8 when the round is still open |
| Expiry | `_expire_chain_reservations` | none: hold end only |
| Shutdown | `stop()`; `_end_inflight_verifies` | rounds whose owner has not advanced: `shutdown`. A finalizing round is never settled by `stop()` (its walk outlives the 5 s `_shutdown_timeout`); it settles at the walk's end or in `_finalize_inflight`'s `finally`. A process that dies first leaves it unsettled ("orchestrator restarted since") |

The first settle wins: a cancel that lands after a red verdict was settled leaves the round `tip_red`.

### 8.2 Snapshot round view (γ)

Additive keys on `SpeculativeMergeWorker.snapshot()`, each read synchronously from state the lane holds:

- `restart_drain.verifies_in_flight[]` rows gain `request_id` (D21).
- Top level gains `rounds[]`, one row per open round whose owner is in flight: `{chain_id, owner_request_id,
  members: [{request_id, task_id, kind, decided}], phase: building | verifying, build_deadline_ts, tip,
  reservation_seconds_left}`. Round id, members and kinds come from β's ledger (`ChainRounds.round_of`); `decided`
  is true when the member's request is already resolved or cancelled; `build_deadline_ts` is the build's start plus
  `merge_deep.chain_build_timeout_secs`, for which γ records the start on the in-flight entry as
  `IVR._build_planned_chain` begins; `tip` and `reservation_seconds_left` are the hold's.
- `entries[]` gain `chain: {chain_id, position} | null` and `alone_reason: str | null`. `chain` is set on the
  owner's in-flight entry and on each waiting link the round's hold still covers, for which γ adds an owner lookup
  to `ChainReservations` beside `holds`; a link whose hold has expired reads null and still appears in its round's
  `members`. `alone_reason` is the `AloneReason` value of `BatchState.alone_reason`.
- Top level gains `batching: {enabled, max_fresh, max_total}`: `enabled` by the test `_deep_chain_placement`
  applies to `merge_deep.chain_cap`; the caps from `merge_evidence`.
- Unchanged and read by γ: `entries[].cleared_at`, `.alone`, `.in_scan`; `evidence`; `rates`.
  `chain_reservations[]` is unchanged and tests-only (D22).

### 8.3 Dashboard Datums

- `verifying_now` (α; γ reshapes): per project in the `/merge-queue` payload; verifies (task, request id after γ,
  kind, host, start, deadline, base main sha or null, round or null) and any reservation with no matching verify.
  Unknowns: the probe error; "orchestrator predates task 5371" when `restart_drain` is absent.
- `chain_rounds` (ε): `chain_rounds(since, until, limit=30)` → rounds newest first (started, settled or null), the
  window total, undecodable and rejected counts, and whether any chain record exists.

Rendering: no state branching in JSX; unknown is "—" with reason; an unsettled round reads "no settle record ·
‹elapsed›", "(past tip-verify budget)" after the tip deadline, "past its lifetime" after the lifetime deadline,
and "orchestrator restarted since" when a later `run_id` exists. A `tip_red` or `tip_no_evidence` round shows its
`observation_id` in full, or "no observation recorded" when it is null. Queue labels (D31): "in scan"; "verifies
alone (‹reason›)"; "cleared at ‹sha7›", which states the tip the request was cleared at and does not claim the
request is still cleared. Controller line: batching on or off, scan on or off, the defect rate with its n, the
caps; `batching.enabled` false reads "batching off"; `evidence.rebuilt_ok` false reads "batch state lost at the
last restart".

## 9. Boundary-test sketch

Producer rows drive a real lane through public seams only: `make_lane(git_ops, …)` with a real `GitOps` over a
temporary repository, a real `EventStore`, `FakeVerifier` scripts, `FakeClock`, `pinned_batch_size`, a
`TreeScanRunner` where a row scans, `lane.cancel_request`, `lane.stop()`, halt calls, and `GitOps` subclasses
overriding public methods (`advance_main`, `is_ancestor_checked`) as `_AdvanceFailingGitOps` does. No test patches a
`worker` name. Records are read back through `from_event_data` (β) and `chain_rounds` (ε). Rows use four members
(owner + 3 links) unless stated. A row whose scene cannot be driven through those seams is a stop for the leaf:
escalate.

**History seam (β writes, ε reads)**

| # | Scenario | Then |
|---|---|---|
| H1 | All pass | `landed_whole`, `built 4`, `landed 4`; `merge_verify.chain_id` matches; the settled record's `observation_id` is the `merge_observation` row's |
| H2 | First candidate conflicts (zero links) | `build_declined`, every final `not_built` |
| H3 | Tip red, scanning on | `tip_red`; `observation_id` equals the `merge_observation` row's and the `scan_begun` change's |
| H3b | Tip red, scanning off | `tip_red`; the `alone` change's `red_set` equals `observation_id` |
| H3c | Tip verify times out | `tip_no_evidence`, `no_evidence timed_out` |
| H4 | H2, then the owner's solo verify in the same verify task is red | the round stays `build_declined` with `observation_id null`; no second settle |
| H5 | `advance_main` not-advanced for link 2 | `landed_prefix`, `landed 2` (owner + link 1), `stop cas_not_advanced`; links 2, 3 `restored` |
| H6 | Link 2's advance returns a halt result | `stop halt_fault`; the lane halts |
| H7 | `advance_main` raises `MergeVerifyLeaseContended` for link 2 | `stop lease_contended` |
| H8 | Link 2's advance raises | `stop link_raised` |
| H9 | `cancel_request` on link 2 mid-verify | `stop link_abandoned`; link 2 `cancelled` |
| H10 | Reservation expires; merger takes link 2 | settles later, `stop link_taken_elsewhere` |
| H11 | Main moves under the owner mid-verify | `voided_at_adoption`; `verdict_voided.chain_id` |
| H12 | Owner's advance fails permanently | `head_not_landed`, `cas_exhausted` |
| H13 | Cascade | `cancelled`, `cascade` |
| H14 | Tip verify raises | `aborted`, `verify_raised`, `observation_id null` |
| H15 | `stop()` mid-verify | `shutdown` |
| H15b | `stop()` during a walk whose links outlast `_shutdown_timeout` | the records match what landed: `landed` counts the owner and every landed link; `landed_whole`, or `landed_prefix` with `walk_interrupted` if the walk is cut off; never `shutdown` |
| H16 | Owner parks on a gate past the tip budget | no settle until it resolves; audit passes |
| H17 | Operator halt / no-progress abort / owner abandoned, mid-tip-verify | `cancelled` with each cause |
| H18 | Landed by successor (`is_ancestor_checked` true) | `landed_prefix`, `landed 1`, `stop head_landed_by_successor` |
| H19 | Two overlapping rounds, both red | two settles, each `tip_red` with its own `observation_id`; neither settles twice |
| H19b | A round adopted by a later containing green verify | `landed_whole`, `vouched_by` the adopter's request id |
| H20 | An inconsistent end passed to `ChainRounds.settle` (ledger unit test, and a lane scene); a ledger built on a sink that raises (unit test) | `settle` returns without raising; one `merge_chain_record_rejected` row and a WARNING; in the scene the lane resolves the request with host slot free, speculation permit returned and chain lane back in the pool |
| H21 | Any of H1–H19b | no `chain_id` settles twice; no `unattributed` fault; the audit script exits 0 |
| H22 | ε's contract row over H1–H19b's store | each round read with outcome, k of n, stop; H3's with its `observation_id`; H3c's "no evidence (timed out)" |
| H23 | Store with deep `merge_verify` rows and no chain records | ε: "β not deployed"; audit refuses |
| H24 | A row with `outcome: "teleported"` | counted undecodable and shown; the endpoint does not raise |

**Live seam**

| # | Scenario | Then |
|---|---|---|
| L1 | γ regenerates the fixture from a lane mid-round | rewrites on request; fails on skeleton drift |
| L2 | α projects the committed fixture | each verify, its links in order, base sha by task id |
| L3 | α flag: a link's entry removed; owner `finalizing` | "no live request"; "landing" |
| L4 | α unknowns | probe failure → unknown with error; no `restart_drain` → "predates task 5371" |
| L5 | γ round view | round id, make-up ("4 members: 3 new, 1 cleared"), `building` with deadline, a `decided` member "cancelled, still chained" |
| L6 | γ queue columns | "round ch-…, 2"; "in scan"; "verifies alone (scan fallback)"; "cleared at ‹sha7›" |
| L7 | γ controller | batching, scan, defect rate with n, caps; `enabled false` → "batching off"; `rebuilt_ok false` → "batch state lost at the last restart" |
| L8 | One label unreachable | `/merge-queue` 200; that label unknown, the other fresh |

UI: jsdom through `dom_harness.mjs` with a `wire_fixtures.mjs` entry per state (busy, idle "nothing verifying",
unknown; ε also "no rounds in this window" and "β not deployed"). No source-text tests.

## 10. Decomposition plan

Five leaves, four since δ was withdrawn on 2026-11-18; same-file pairs carry real edges (overlay). Sizes are
expected changed lines. Task ids: α 10758, β 10759, γ 10761, ε 10762 (δ's 10760 is cancelled). Revision 5 amended
β, γ and ε; α is unchanged.

- **α — Merge tab: "Verifying now" from the live reply** (dashboard; task 10758).
  Files: new `dashboard/src/dashboard/data/merge_chains.py`; `data/merge_queue.py` (call it from `_probe_live_one`);
  `data/redux_api.py`; `static/redux/merge_queue.js`; new `static/redux/merge_chains.jsx`; `static/redux/tabs.jsx`
  (mount; "in flight ↑"); `static/redux/index.html` (script tag, cache buster); new
  `shared/tests/fixtures/merge_queue_snapshot_chain.json`; new `dashboard/tests/test_merge_chains_data.py`;
  `dashboard/tests/js/merge_queue.test.mjs`, `jsx_render.test.mjs`, `wire_fixtures.mjs`. About 12 files.
  Decisions D17, D18, D20–D23. No orchestrator file, no orchestrator test. Call the projector from
  `_probe_live_one`, or from the probe helper's `project` callable if task 9802 has landed.
  Signal: on df, while a verify runs, "Verifying now" lists it with kind, host or "host —, dispatching", age and
  deadline; a chain owner shows its links in order, "building" until its tip exists; L2–L4, L8 and UI states pass.
  Prerequisites: 10621 (pending); 8222 is done. Size ~700–900.
- **β — Merge lane records chain rounds** (orchestrator, shared, scripts; task 10759).
  Files: new `merge_lane/chain_rounds.py`; new `shared/src/shared/merge_chain.py` (records and
  `audit_round_records`); `merge_lane/worker.py`, `merge_lane/inflight_verify.py`,
  `merge_lane/verify_dispatch.py`, `merge_lane/dispatch_ports.py` (§8.1 table); `merge_lane/types.py`
  (`InflightEntry.chain_id`); `event_store.py`; `merge_verify_facts.py` (`chain_id`);
  `merge_lane/dead_base_ledger.py` (`killer.chain_id`); new `scripts/check_chain_round_records.py`; new
  `orchestrator/tests/test_merge_chain_rounds.py`; new `shared/tests/test_merge_chain.py`; ratchet raise if needed.
  Decisions D5–D12, D15, D16, D29, D30, D32.
  Signal: `scripts/check_chain_round_records.py --runs-db <path> --since <ts>` refuses a path that does not exist
  before it constructs `EventStore` (whose constructor would create an empty store), then reads through `EventStore`
  (no raw SQL) and reports per window: rounds started and settled, rejected records, and violations. Violations are
  a double settle; an `unattributed` fault; a `started` with no settle whose owner request has a later
  `merge_verify` or `merge_finalized` row in the same run (owner progress); and a deep `merge_verify` without a
  `chain_id`. It exits non-zero on any violation; refuses ("deep verifies but no round records: β not deployed or
  not recording") when deep verifies exist and round records do not; and prints "no deep verifies in window:
  batching off or every batch of one" when there are none. Lifetime is for panel labels only. CI runs it over
  H1–H19b's store (H21, H23). On df, run once a week after deploy.
  Prerequisites: gate 11059 (closed by revision 5); 8528 and 10721 are done. Size ~1,000–1,300 (about 25
  lane-scene rows, ~25 lane sites). Tripwire: if the plan saturates the architect's 180-turn cap, split the ledger and records
  (with H20–H21) from the lane instrumentation; do not retry.
- **γ — Snapshot round view; round, queue and controller lines** (orchestrator, dashboard; task 10761).
  Files: `merge_lane/types.py` (`VerifyInFlight.request_id`; the build's start on `InflightEntry`);
  `merge_lane/worker.py` (`_verifies_in_flight`, `snapshot`); `merge_lane/inflight_verify.py` (the build's start);
  `merge_lane/chain_rounds.py`; `merge_lane/chain_reservation.py` (owner lookup); new
  `orchestrator/tests/test_merge_queue_snapshot_chain_fixture.py`; the fixture JSON; `data/merge_chains.py`;
  `data/merge_queue.py`; `static/redux/merge_queue.js`, `merge_chains.jsx`, `tabs.jsx`, `index.html`; dashboard
  tests. About 17 files, kept as one coherent leaf (D25).
  Decisions D21–D23, D25, D29, D31, D32. Replaces α's task-id flag. Extend the one `_verifies_in_flight`
  derivation (task 5245 landed on it); do not add a second.
  Signal: on df, "Verifying now" shows round id, make-up, members and phase, "building, build deadline …" with the
  owner's host, "cancelled, still chained" on a decided member; "Currently queued" shows round and position and the
  labels "in scan", "verifies alone (‹reason›)", "cleared at ‹sha7›"; the project head shows the controller
  line; L1, L5–L8 pass.
  Prerequisites: β, α. Size ~900–1,200.
- **δ — withdrawn 2026-11-18** (esc-8528-11 ruling; task 10760 cancelled).
- **ε — "Chain rounds" history panel; history-seam integration gate** (shared, orchestrator tests, dashboard; task
  10762).
  Files: `shared/src/shared/runs_read/merge_lane.py` (`chain_rounds`); `orchestrator/tests/test_runs_read_contract.py`
  (row written by a lane scene through a real `EventStore`); `data/merge_chains.py`; `data/redux_api.py`;
  `data/outcome_colors.py`; `static/redux/merge_queue.js`, `merge_chains.jsx`, `index.html`;
  `dashboard/tests/test_outcome_colors.py`; dashboard tests. Decisions D11, D12, D26, D27, D30.
  Signal: on df, "Chain rounds" lists the window's rounds newest first with outcome badge, k of n, wall and stop,
  a red or no-evidence round with its observation id, "newest N of M", following the WINDOW chip; a pre-β store
  reads "β not deployed"; H22–H24 and UI states pass.
  Prerequisites: β, γ (same files); θ 9852, 8547. Size ~800–1,100.

**No reverse edges.** Out-of-batch tasks sharing files with these leaves (θ 9852, γ2 9802, 8547 with α; 11056,
11061 and 11062 with β and γ) are serialised by the orchestrator's `metadata.files` locks, and their amendments
read correctly in either order (§11).

```
10619 → 10620 → 10621 → α
                         α → γ ← β ← gate 11059
9852 → 8547 → ε ← γ
```

**Companion corrections** (texts in §11): A-8547 (re-amended 2026-12-14), A-8329, A-9852, A-9802, A-11058 (new).
A-5245 and A-8532 are spent: both tasks are done.

**G7 walk (revision 5).** INV-1: typed, constructor-checked records; outcome totality. INV-2: settle carries
outcome, stop, cause, fault; rejected records name field and value. INV-5: one wire module. INV-6: no liveness
claim; "cleared at" states a past fact. INV-7: ledger bound. INV-9: D15; the follow-up has one home, `BatchState`
(D30); the tip's outcome on the settle comes from the `VerdictFacts` the lane routes on; `built` on the settle and
on task 11056's `chain_build` come from one `ChainResult` (§7). INV-10: behaviour tests and an executable audit.
INV-11: the ledger fails safe and loudly (D16); undecodable records counted. INV-12: ratchet raises carry this
batch's task. INV-13: "β not deployed"; the audit refuses an unrecorded window; the keys γ reads have live
producers (§3 item 3; the snapshot keys are on main). INV-15: the ledger is not scheduling state (D29). INV-3, 4, 8,
14: no hit. No waivers.

## 11. Companion corrections (self-contained texts)

**A-8547** (append to details; no file added). The 2026-11-18 text is replaced by:
> AMENDED 2026-12-14 (plans/merge-chain-visibility-prd.md revision 5; replaces this task's 2026-11-18 amendment).
> Show each deep row's members (`chain_task_ids`, head first); rows before 2026-11-15T11:19Z read "members unknown
> (before 9908)", never an empty list. When present, show `chain_id` (the PRD's leaf β, task 10759, adds it to a
> round's tip verify) and `verdict_voided.verify_elapsed_ms` (task 8329). There is no `origin_chain_id`: the
> un-chained mark is gone (task 11055), and a request that verifies alone after a red batch is an ordinary single
> on this list. This list is the dashboard's one view of recent deep verifies; no other panel lists them.

**A-8329** (appended 2026-11-18; stands):
> AMENDED 2026-11-18 (plans/merge-chain-visibility-prd.md). Whichever option is chosen, `verdict_voided` gains
> `verify_elapsed_ms: int | null`: the voided verdict's own verify time at point=adoption, null at point=dispatch.
> In df runs.db, 2026-11-10T16:37Z to 11-17T16:37Z, only 10 of 234 voids joined their verify by sha. The PRD's leaf
> β adds `chain_id` to the same payload at `worker.py::SpeculativeMergeWorker._emit_verdict_voided`; both additive.

**A-9852 (θ)** (appended 2026-11-18; stands):
> AMENDED 2026-11-18 (plans/merge-chain-visibility-prd.md). If task 10621 has landed, port its single `chains`
> statement (window `merge_verify` and `merge_finalized` rows) to one constructor in `runs_read/merge_lane.py`,
> decoded by `summarize_chain_telemetry`, with a contract-test row, and do not port `speculative_stats` (retired by
> 10621). If it has not, do nothing for it: 10621 writes its read as a RunsQuery itself.

**A-9802 (γ2)** (appended 2026-11-18; stands):
> AMENDED 2026-11-18 (plans/merge-chain-visibility-prd.md). If `dashboard/src/dashboard/data/merge_chains.py`
> exists, the merge-queue projector calls its live projection on the same probe reply (one probe, two
> projections). If it does not, the PRD's leaf α will call it from the `project` callable.

**A-11058** (append to details; new 2026-12-14):
> ADDED 2026-12-14 (Leo's ruling on esc-11059-1; plans/merge-chain-visibility-prd.md revision 5, D30). Also decide
> here whether the dashboard's "Chain rounds" history panel should show what followed a red round: the scan's
> verdict per member, who was sent to verify alone and why, who was blocked alone and whom that released. Revision
> 5 left it out. Read as history the lane's rows mislead in four ways (that PRD's §12 names each with its site),
> and the dashboard cannot import their decoders, which live in the orchestrator package. Bring the readout's
> (task 11056) sections on scans and fallbacks. Each settled round record carries the lane's `observation_id`, so
> the join key exists. If the answer is yes, it is a revision of that PRD: a leaf that gives those rows one wire
> home in `shared`, fixes in the lane for the four gaps, then the panel's read.

**A-5245**, **A-8532**: appended 2026-11-18; both tasks are done, so the texts are spent and are not repeated here.

## 12. Out of scope

Chaining-behaviour fixes (10721 landed; 6267, 8329's options); `merge_verify.depth` and the probe (4767, 9133); an
all-project chain figure and the speculative figures (10621); retiring the legacy member keys (D15); lane-wide
questions routed elsewhere (10620, 8547, 9908).

**What followed a red round, in the history panel (D30; decided at task 11058).** The lane's rows are written to
rebuild its state after a restart and to fit the batch rule's rates, not to be read as a history. Four gaps, each
in the lane's record (main `84b4e51535`):

1. A request's `merge_finalized` row is not final. `worker.py::SpeculativeMergeWorker.stop` resolves every live
   request blocked with the shutdown reason, which writes a `merge_finalized` row; the request then returns under
   the same request id (`merge_lane/queue_store.py::survives_restart`). Only the reason string tells the two
   apart.
2. A scan's fallback writes no `alone` or `uncleared` row. Which members then verify alone and which become new
   again is decided in memory (`batch_state.py::_split_fallback`), for an abandoned scan and for the `fallback`
   members of an applied one. A second scan release sends a request alone with no row at all.
3. `landed`, `convicted`, `lapsed` and `forgotten` rows carry no red set, and one request is routinely in several
   rounds in turn (released, cleared and landed later, or reserved again after a hold expired), so a request's
   later rows cannot be attributed to a round without replaying the lane's state.
4. A restart drops the state of requests the journal did not recover, and a scan none of whose members was
   recovered, without writing a row (`batch_state.py::_drop_unrecovered`); a `scan_applied` row can be followed by
   `scan_abandoned` for the same scan (the row is written before it is applied, `BatchState._commit`).

## 13. Open questions (tactical)

1. **Budget sources at the mint.** `verify.py::merge_verify_command_budget_secs` and
   `merge_deep.chain_build_timeout_secs`. *Default:* compute both at the mint. Decide in β.
2. **Landed count.** Via `note_member_landed`, for the owner in `_land_advanced_candidate` and for each link in the
   walk. *Default:* as stated. Decide placement in β.
3. **Payload budget.** α and γ add at most hosts + held items per project; ε 30 rounds. *Default:* measure and
   append as `dashboard/src/dashboard/payload_budgets.json` itself instructs. Decide per leaf.
4. **Where exactly the mint sits in `_start_verify`.** *Default:* its last step that can fail, so nothing after
   the mint raises before the entry exists; if that cannot be arranged, a `started` with no entry is settled
   `aborted`/`unattributed` by the dispatch's except arm. Decide in β.
5. **Which config object `batching.enabled` reads.** `chain_cap` is read off the dispatching request's config in
   `_deep_chain_placement`. *Default:* the lane's own config reference, with the same test. Decide in γ.

## 14. Gate walk (revision 5)

- **G1.** §2: every mechanism has a consumer, `observation_id` included.
- **G2.** §10: each leaf names a df-observable signal; β's is an executable audit that cannot pass vacuously.
- **G3.** §6, re-verified on `84b4e51535`; new substrate is built upstream of its readers.
- **G4.** §7: the merge-batches PRD owns the follow-up and its record; this PRD owns the round records and the
  panels; five order-independent companion corrections; no reverse edges; no reciprocal ownership.
- **G5.** B + H: §8 contract (with the end-per-exit table), §9 rows; γ gates the live seam, ε the history seam.
- **G6.** No numeric bound. "One settle per id" is the latch; the open-round clause is scoped to a run that did not
  restart and past an advisory lifetime; α's flag claims only what one reply shows (D18); "cleared at" claims only
  the tip the wire gives; `observation_id` claims a join key, not a row (D7).
- **G7.** §10 walk; no waivers.
- **META.** Yes: queued unattended, the leaves build one model (rounds as recorded units keyed by a minted id, one
  owner per fact, one probe and one query per reading), the ledger cannot harm the lane, every exit has a named end,
  the follow-up stays with its one owner, amendments read correctly in either order, and every interim copy has a
  retirer (α's flag → γ).

## Revision 2 (PRD critic pass 1)

| Finding | Disposition |
|---|---|
| B1 settle raises in cleanup `finally` | Accepted, verified (`_finalize_inflight`, `_run_inflight_verify`, `_tear_down_inflight_entry`; `_land_rebased_or_park_gate` → `_finalize_landed_by_successor`). D16 fail-safe ledger and rejected records; H20; `stop head_landed_by_successor`, H18 |
| B2 amendment ordering | Accepted: edges 9852 → α, 9802 → α, 8547 → α, 5245 → γ; cycle-checked mode=ro |
| M3 missing exits | Accepted, verified the three abort causes; §8.1 end-per-exit table, `ChainFault`; H17 |
| M4 shutdown mislabels walks | Accepted, verified `stop()`'s finalizing-head comment; table row, H15b |
| M5 suspects overwritten | Accepted, verified `on_tip_result`; D13 `superseded`; H19 |
| M6 8532 clock | Accepted: edge dropped; A-8532 carries the rule as text (D28) |
| M7 α two sources | Accepted: α is the live panel only; recent rows via A-8547; A-9852 trimmed |
| M8 α orchestrator test | Accepted: regenerator moved to γ; α uses a hand-authored fixture with a skeleton check |
| M9 vacuous β signal | Accepted: `scripts/check_chain_round_records.py`, refuses unrecorded windows, CI over H fixtures |
| 10 lifetime | Accepted: formula and advisory status in D11; H16 declares a history leg |
| 11 owner counts | Accepted: I3, I4; H5 rewritten with four members |
| 12 five breaks | Accepted: D10 |
| 13 H7 seam | Accepted, verified the walk takes no verify lease; H7 overrides `advance_main`; arm marked defensive |
| 14 basis type | Accepted: D14, I2 |
| 15 stale status | Accepted: §3, §7, DAG refreshed (10723 done, 21,805 lines) |
| 16 module path | Accepted: cited by `summarize_chain_telemetry` |
| 17 settle key | Accepted: D8, settle by `chain_id` on `ChainResult` |
| 18 alone-next label, double wire | Accepted with variation: the mark is served as `unchained_mark` and search/depth state goes on the controller line (D19); `chain_reservations[]` tests-only (D22) |
| 19 A-8547 files | Moot under M7; stated "no file added" |

## Revision 3 (PRD critic pass 2)

| Finding | Disposition |
|---|---|
| N1 reverse edges block 348 open tasks | Accepted, verified mode=ro (9802: 348, 9852: 346, 5245: 277, 8547: 0 open descendants). All four edges dropped (8547 → α had no remaining reason); A-9852, A-9802, A-5245, α and γ made order-independent; §7 and §10 rely on `metadata.files` locks |
| N2 `stop()` and the walk | Accepted, verified `_shutdown_timeout = 5.0`. `stop()` never settles a finalizing round; fallback after the owner advanced is `landed_prefix`/`landed_whole` with `walk_interrupted`; `note_member_landed` covers the owner; H15b rewritten |
| N3 vacuous audit | Accepted, verified `EventStore.__init__` creates the store. Missing path refused first; owner-progress clause replaces lifetime; `unattributed` is a violation |
| N4 counter | Accepted, verified `EventStore.emit` never raises. `MergeMetrics` counter dropped; the rejected event is the one home; H20 rescoped |
| m1 | Accepted, verified 8528's `_is_code_verdict`; skipped tip is `aborted`/`verify_skipped` |
| m2 | Accepted: "a stop for the leaf: escalate" |
| m3 | Accepted: α's fixture captured once from df's real reply (D23) |
| m4 | Accepted: β names the 180-turn architect-cap tripwire and its split line |

## Revision 4 (Leo's ruling on esc-8528-11, 2026-11-18)

Evidence: `plans/8528-unchained-mark-study-2026-11-18/REPORT.md`. The un-chained mark (tasks 10617, 10723) stays the
single owner of red-chain culprit isolation; 8528 lands its depth table and `chain_depth_reason` and removes its
suspect search, so `basis` is `no_estimate` or `pass_estimate` only.

| Changed | How |
|---|---|
| *Search* | Replaced by *Isolation* (words list); D7 rewritten; D13 and D28 withdrawn; D5, D6, D12, D14, D19 amended |
| §8.1 | `ChainSearchSettled`/`SoloVerdict`/`SearchEnd` → `ChainIsolationSettled`/`IsolationExit`/`IsolationEnd`, `MemberExit`; event `merge_chain_isolation_settled`; ledger `open_isolation`, `note_solo_verify`, `note_member_exit` |
| §8.2 | `chain_policy` loses `suspects` and `search_id` |
| §9 | H3, H4, H15, H19, L7 rewritten |
| §10 | β re-scoped (task 10759); δ withdrawn (task 10760 cancelled; γ's edge on it removed); ε reads isolations |
| §11 | A-8547 wording; A-8532 replaced |

## Revision 5 (gate task 11059; Leo's rulings on esc-11059-1, 2026-12-14)

`plans/merge-pool-batches-prd.md` replaced the un-chained mark with `BatchState` and the culprit scan, and the depth
table with the batch rule (its β2 is task 11055). Its `evidence/REPORT.md` section 6 lists what here was defined by
the mark or the table. Leo ruled three calls: D30 (rounds only in the history panel), D31 (the lane's words with
reasons in the live view), D32 (no basis field).

| Changed | How |
|---|---|
| *Isolation* | Withdrawn; *Follow-up* names what the lane owns and this PRD only shows live. D7 rewritten (`observation_id`); D5, D6, D8, D9, D11, D12, D15, D17, D21, D26, D29 amended; D14 withdrawn; D19 replaced by D31 |
| §8.1 | `ChainIsolationSettled`, `IsolationExit`, `IsolationEnd`, `MemberExit`, the event `merge_chain_isolation_settled`, `open_isolation`, `note_solo_verify`, `note_member_exit`, `origin_of`, `merge_verify.origin_chain_id`, `ChainRoundStarted.basis`, `ChainFault.verify_skipped` and the isolation clauses of I1, I4 and INV-7 are gone. Added: `ChainMember.kind`, `ChainRoundSettled.no_evidence`, `.observation_id`, `.vouched_by`, `ChainOutcome.tip_no_evidence`, `MemberFinal.blocked`, `ChainRounds.note_verdict`. The mint moved from before the build to the entry's construction. The end-per-exit table is re-derived: sites moved into `InflightVerifyRun`; rows added for a tip with no evidence, a cancel during the build and adoption by a containing verify; the row for 8528's context managers removed |
| §8.2 | `entries[].unchained_mark` and `chain_policy` withdrawn. The round view moved from `verifies_in_flight[].chain` to a top-level `rounds[]`; added `entries[].alone_reason` and `batching` |
| §9 | H3, H4, H14, H15, H19, H21, H22, L5, L6, L7 rewritten; H3b, H3c, H19b added |
| §10 | β records rounds only and loses the `ChainDepthBasis` move (decompose fix 1); γ per §8.2; ε reads rounds only; prerequisites 8528, 10624 and 10721 leave (done, cancelled, done) |
| §11 | A-8547 re-amended; A-11058 added; A-5245 and A-8532 spent |
| §12 | The follow-up in the history panel, with the four gaps |
| Critic pass (2026-12-14) on the draft | 1 blocker and 10 majors, all against reading the follow-up from the lane's rows or against the draft's snapshot placement. Dispositions: the read was dropped (D30); `observation_id` is a join key with no null-iff invariant (D7, I4); the round view left `verifies_in_flight[]` (D21); the build's start is recorded by γ (§8.2); `MemberFinal.blocked` covers the two cap-outs |
