"""The orchestrator's run-event vocabulary: the ``event_type`` values of runs.db's ``events`` table.

Contract C4 of plans/review-all-s22-dashboard-readers-and-aggregation-prd.md.
A new event type is added as a member here; the orchestrator writes rows through
orchestrator/src/orchestrator/event_store.py::EventStore.emit.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any


class EventType(StrEnum):
    """Orchestrator event taxonomy."""

    # Agent invocations
    # One per agent process.  Each turn field is present only on rows whose
    # emitter sets it: TaskWorkflow._invoke sets all three, the steward turns
    # and agentic_turns, dry_run_unblock none.  Turn fields:
    #   turns: the CLI's num_turns, verbatim.  On a success, 1 + the tool
    #     results; on error_max_turns, max_turns + 1.  Never compare it with a
    #     cap.
    #   agentic_turns: the model round-trips this process made, the quantity
    #     --max-turns bounds; null when unknown or on a non-claude backend.
    #   transcript_turns: the assistant records in the session transcript,
    #     several per round-trip and cumulative across resumes.
    # Definition: shared/src/shared/agentic_turns.py::count_agentic_turns.
    # data['trigger'] records what caused the session; its shape and
    # vocabulary are shared/src/shared/session_trigger.py::SessionTrigger, and
    # a row without it predates task 12339.
    invocation_end = 'invocation_end'
    # Emitted by TaskWorkflow._invoke once per session that lost a required
    # per-invocation MCP server (plan-tools / verdict-tools; tasks 4175, 14083).
    # data = {role, servers (sorted list), session_id, attempt (1-based session
    # count), path ('startup_poll': the watchdog's MCP watch ended the session |
    # 'post_session': its transcript shows the server never registered),
    # error_codes ({server: CLI errorCode or null}), resumed (whether the
    # workflow resumed the session; False on the last event of a failed run)}.
    mcp_server_unregistered = 'mcp_server_unregistered'
    # Adaptive model routing (plans/adaptive-model-routing-prd.md, task γ) —
    # emitted once per LLM invocation by TaskWorkflow._invoke, immediately
    # after invocation_end.  Payload: the resolved model/effort/budget_usd/
    # max_turns, source_layer (which layer decided — e.g. 'config' or
    # 'policy_rule'), rule_id (the specific rule that fired, if any),
    # rejected (list of alternatives considered and turned down),
    # routing_tier (the current adaptive-retry tier counter),
    # inputs_digest (a stable hash of the salient resolution inputs), and
    # prompt_digest (64-hex, the role's constant prompt text, or null when it
    # cannot be computed, from
    # orchestrator/src/orchestrator/agents/prompt_digest.py::digest_for_role_or_none).  Pre-ε
    # this records a coarse approximation of source_layer/rule_id (only the
    # existing Rust-heuristic model upgrade is distinguishable from plain
    # config lookup); task ε swaps in the full RoutingDecision.
    routing_decision = 'routing_decision'

    # Workflow phases
    phase_enter = 'phase_enter'
    phase_exit = 'phase_exit'

    # Escalations
    escalation_created = 'escalation_created'
    escalation_resolved = 'escalation_resolved'
    # One row per §5.3 verify-base detector hit, always; its L1 is filed at most
    # once per open sentinel (task 9482).  task_id is the sentinel; data is
    # defined by orchestrator/src/orchestrator/merge_lane/verify_base_detector.py::alarm_verify_base_divergence.
    merge_verify_base_divergence = 'merge_verify_base_divergence'
    # Stale-L0 strand swept at startup (task 3172, origin records esc-5189-7
    # pending 20h58m with a workflow parked on it vs esc-5685-1 pending ~90s).
    # Emitted by Harness._dismiss_stale_escalations, once per level-0 whose
    # pending age had already crossed the strand threshold when the restart
    # sweep closed it.  Keyed on the STRANDED escalation's REAL task_id so the
    # rows stay joinable against task_completed for that task.
    # data: {escalation_id, pending_secs, severity, workflow_blocked, category,
    #        agent_role, resolution_class}
    #
    # Why a dedicated member rather than a flag on escalation_resolved: the one
    # query this task exists to enable is "how many strands did this restart
    # destroy, and which" — a GROUP BY that must separate a strand from routine
    # restart noise.  `WHERE event_type = 'stale_l0_strand_dismissed'` answers
    # it directly; a json_extract discriminator over every resolution would not.
    stale_l0_strand_dismissed = 'stale_l0_strand_dismissed'
    # A level-0 still pending past stale_l0_surface_threshold_secs, surfaced
    # mid-run by stale_l0_strands.py::StaleL0SurfaceSweep (task 5543), once
    # per process per record.  The record itself is left untouched.  Keyed on
    # the record's REAL task_id.  `attended` means the task had a live
    # workflow signal at that pass.
    # data: {escalation_id, pending_secs, severity, workflow_blocked, category,
    #        agent_role, attended, threshold_secs}
    stale_l0_strand_surfaced = 'stale_l0_strand_surfaced'
    # One info-severity L0 was dispositioned by the router or the reviewer leg
    # (plans/info-l0-disposition-router-prd.md D11).  The escalation record is
    # the fact's home; this row is telemetry naming it, keyed on the subject's
    # REAL task_id (a reviewer-leg row on the reviewing task's, which is the
    # subject's own whenever the disposition is applied).
    # data: {escalation_id, class, by, exit_kind, ticket, task_id, decided_at}
    #   class: the escalation.disposition class written (a RESOLUTION_CLASSES
    #   member when the record closed); by: the dispositioning actor;
    #   exit_kind: an escalation.disposition.ExitKind value, or null for a
    #   reviewer-leg disposition, which is made at no exit; ticket: the
    #   curator ticket id, or null; decided_at: ISO-8601 UTC.
    info_l0_dispositioned = 'info_l0_dispositioned'
    # A briefing carried the task's escalation rulings (task 4764).  Producer:
    # orchestrator/workflow.py::TaskWorkflow._record_rulings_briefed, once per
    # build that found any and, for a review round, which reads the rulings
    # once, once per reviewer briefed; the role column is the briefed role.
    # data: {escalation_ids, since}
    #   escalation_ids: the rulings listed, oldest first; since: the ISO-8601
    #   plan-confirmation cutoff they were selected after, or null for every ruling.
    escalation_rulings_briefed = 'escalation_rulings_briefed'

    # Waste detection
    waste_detected = 'waste_detected'

    # Infrastructure
    cap_hit = 'cap_hit'
    lock_acquired = 'lock_acquired'
    lock_released = 'lock_released'
    # A recovered merge request's task holds less than its journalled keys after
    # orchestrator/src/orchestrator/recovered_merge_holds.py::RecoveredMergeHolds.restore.
    # data: {request_id, cause (HoldShortfall there), restored: [keys],
    # unheld: [keys] (empty when underivable), blockers: [{module, owner, kind}],
    # error: repr of what failed, or None}
    recovered_merge_hold_incomplete = 'recovered_merge_hold_incomplete'
    # A recovered merge request's fixable failure sent its task back to its own
    # workflow at the merge phase; written only by
    # orchestrator/src/orchestrator/merge_rejoin.py::emit_task_rejoined_merge.
    # data: {request_id, outcome_kind, step, cause (None unless step is fell_through)}
    task_rejoined_merge = 'task_rejoined_merge'
    # Durable persist of the plan-tightened lock set on the success branch of
    # handle_blast_radius_expansion. Payload: {files, released, acquired,
    # persisted: bool}. Complements lock_released (reason='plan_refinement')
    # by evidencing the DURABLE write; persisted=False means the in-memory
    # narrowing applied but the metadata write failed (non-critical).
    set_to_plan = 'set_to_plan'
    # One row per acquire-failure requeue in
    # orchestrator/src/orchestrator/scheduler.py::Scheduler.handle_blast_radius_expansion,
    # on both arms.  data: {modules: the needed lock set, requested: the
    # additional modules the refused acquire asked for, persisted: whether the
    # metadata.files write landed, repended: whether the pending write landed,
    # repend_error: 'Type: message' or null, contested: {path: holder} for each
    # persisted file whose lock key the refusal named (a holder, a sealed
    # attempt or a parked owner), spelled by
    # orchestrator/src/orchestrator/module_charter.py::contested_paths, as on
    # scope_drift (task 5733)}.  repended=false is the
    # store-unavailable arm: the locks are released and the row is left
    # in-progress for the stranded sweep (docs/task-escalation-state-spec.md §8 E6).
    blast_radius_requeue = 'blast_radius_requeue'
    # A writer's scope moving past its declared files, one row per boundary
    # that had something to apply; the row's phase is the workflow phase the
    # boundary ran in.  Payload: {reason, boundary, role, iteration,
    # requested, acquired, contested: {path: holder}}.  The reasons and the
    # boundary kinds live in orchestrator/src/orchestrator/scope_drift.py
    # (ScopeDriftReason, ScopeBoundary); task 4371 adds its own reason there.
    scope_drift = 'scope_drift'
    # Declared-vs-landed at done, from
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._stamp_landed_scope.
    # One row per done-time reconcile of a MEASURED merge diff.  data:
    # {merge_sha, landed, plan_files: BASIS | null, metadata_files: BASIS | null}
    # where BASIS is {declared, undeclared, undelivered}.  plan_files: plan.json
    # files as held at done (architect declaration plus steward scope grants;
    # the census basis), null when no plan was loaded.  metadata_files: the
    # last-persisted metadata.files this reconcile overwrites, null when the
    # backend read failed.  Coverage rule:
    # orchestrator/src/orchestrator/merge_lane/gates.py::declaration_coverage
    # (no rename arm).  Reading the series: docs/landed-scope-diff.md.
    landed_scope_diff = 'landed_scope_diff'
    # A task's declared scope against what its merge landed, from
    # orchestrator/src/orchestrator/declared_scope_outcome.py.  One row per
    # done-time reconcile of a MEASURED merge diff, beside landed_scope_diff.
    # data: {band, files_at_stamp, files_post_plan, files_landed, lines_total,
    # lines_nontest}.  band/files_at_stamp: metadata.declared_scope, null when
    # unstamped or unparseable (never 'undeclared').  files_post_plan: the
    # metadata.files count this reconcile overwrites, null when the backend
    # read failed.  lines_*: added+deleted lines of merge_sha^1..merge_sha,
    # null (never 0) when git fails.  Reader: θ.
    declared_scope_outcome = 'declared_scope_outcome'
    # One merge attempt's outcome; writer: orchestrator/src/orchestrator/merge_lane/gates.py::_emit_merge_attempt.
    # A main_health_red row adds main_sha, the bare-main SHA it judged red (task 7925).
    merge_attempt = 'merge_attempt'
    # The merge worker's POST-rebase verify verdict (task_id-keyed).  data:
    # {runner, merge_sha, passed, duration_ms, attempt, depth, speculative}
    # (depth/speculative always-present, None when absent — task 2340;
    # duration_ms, the dispatch wall time in ms, rides in data ONLY: the
    # events.duration_ms column stays NULL for this type),
    # PLUS one always-present deep merge-ahead key (task 3185, PRD γ):
    #   chain_items  int, ALWAYS >= 1, NEVER None.  The count, in CHAIN-ITEM
    #                units, of the items contained in the tree this verify
    #                actually exercised: the dispatching item is chain item #1
    #                and each chained successor actually built adds one.
    #                1 = an ordinary single-item verify (head or
    #                adjacent speculative); >= 2 = a deep merge-ahead tip
    #                verify covering that many stacked items.
    #                DELIBERATELY FRONTIER-INDEPENDENT: an ordinary adjacent
    #                speculative verify is 1 no matter how many other verifies
    #                are in flight ahead of it (that height is `depth`'s job,
    #                below), so under the shipped merge_deep.chain_cap=0 kill
    #                switch NOTHING can emit >= 2.  That is precisely what
    #                scripts/merge-deep-canary-predicate.sh:84 depends on --
    #                it classifies a deep verify as `chain_items >= 2`, and
    #                that expression is both ζ's "first deep verify observed"
    #                deploy signal and η1's deep-fail-rate DENOMINATOR.  A
    #                frontier-inclusive reading would fire it on day one and
    #                count rounds that chained nothing.  The floor is 1
    #                rather than 0/None because every merge verify exercises
    #                at least the item it was created for, so there is no
    #                "absent" state to represent -- which is what lets a
    #                reader treat data['chain_items'] as unconditionally
    #                present and lets the deep-canary predicate count deep
    #                verifies as `chain_items >= 2`.
    #                SUPERSEDES reliance on `depth` as a depth signal: rows
    #                written while the speculation probe ran (task 2359,
    #                deleted by task 9133) carry a `depth` relabelled to a
    #                stack that was never verified, so probe-era `depth`
    #                values are excluded from calibration.
    #                `chain_items` is derived from the tree that actually ran
    #                and carries no such caveat.  PRD OQ#4 (task 3188 ε):
    #                `depth` keeps being emitted alongside `chain_items` for
    #                one release and task 4767 retires it; where both are
    #                present `chain_items` is authoritative, and a `depth`-only
    #                row is counted by
    #                shared/src/shared/chain_telemetry.py::_is_legacy_deep_label,
    #                never bucketed.
    # PLUS its always-present-but-NULLABLE companion (task 3185 amend,
    # reviewer_comprehensive performance):
    #   chain_build_ms  int | None.  Wall-clock milliseconds the deep chain
    #                build that produced this verify's tree cost.  None
    #                whenever no chain was built -- i.e. on every event with
    #                chain_items == 1, which under the shipped chain_cap=0
    #                kill switch is EVERY event.  Non-None therefore implies
    #                chain_items >= 2, and the two fields are read together.
    #                Nullable where chain_items is not, and correctly so: a
    #                verify that chained nothing paid no build, so there IS a
    #                genuine "absent" state here and 0 would be a lie rather
    #                than an absence (whereas every verify exercises at least
    #                one item, so chain_items has no absent state at all).
    #                WHY IT EXISTS: the chain is built inside the dispatched
    #                item's verify task (task 7824), on that verify's host
    #                lease, before its tip verify starts.  That is BUILD time,
    #                not verify time, and the PRD's whole justification for
    #                deep merge-ahead is throughput, so the cost must be
    #                measurable on its own; η1 reads it alongside drain-time
    #                for exactly that attribution.  Measured by
    #                _build_deep_chain, not by build_chain, so it covers the
    #                whole build: lane acquisition, the sequential merges, and
    #                the asyncio.timeout wrapper's overhead.
    # PLUS four always-present, nullable keys: plan_hash, cache_mode and units
    # (task 5651) and run_key (task 12332), defined by
    # orchestrator/src/orchestrator/verify_evidence.py::verify_event_fields.
    # run_key names the run's rows in
    # orchestrator/src/orchestrator/verify_outcome_store.py, None when the run
    # was not eligible to record (no archive_root or no task_id).
    # PLUS two always-present, nullable keys (task 8523): runner_reason (why
    # the verify ran on that host) and base_relation (what the merge was built
    # on); vocabulary in orchestrator/src/orchestrator/merge_verify_facts.py,
    # rationale in plans/merge-lane-policy-prd.md D10.
    # PLUS chain_request_ids / chain_task_ids (task 9908): the requests the
    # verify covers as built, dispatching one first; absent where unknown
    # (trains, shadow and solo-attribution verifies). Built by
    # orchestrator/src/orchestrator/merge_pool_facts.py::with_chain_as_built.
    # PLUS chain_depth_reason (task 8528): always present, null when the
    # dispatch never consulted the deep policy (kill switch, not
    # chain-eligible, a task marked to verify un-chained, or a non-dispatch
    # emitter such as shadow, the history leg or a train re-verify);
    # otherwise the wire shape of
    # orchestrator/src/orchestrator/merge_verify_facts.py::ChainDepthReason.wire.
    # PLUS chain_truncated_reason / chain_truncated_at (task 7259): always
    # present, null unless the verify ran on a built chain that stopped short
    # of its plan. The reason vocabulary is
    # orchestrator/src/orchestrator/merge_verify_facts.py::ChainTruncationReason;
    # CHAIN_FAULT_REASONS there names the faults (merge_error,
    # lane_base_mismatch), the rest are benign caps. chain_truncated_at is the
    # task id of the first request the build did not chain, so it is never a
    # member. A build that chained nothing verifies as the adjacent verify, so
    # its row has both null.
    # PLUS schedule (task 12427): absent in merge test schedule mode off; else the
    # bounded block of orchestrator/src/orchestrator/merge_test_schedule/record.py::schedule_block
    # (plans/rotating-merge-test-schedule-prd.md §6.5).
    merge_verify = 'merge_verify'
    # The merge lane cancelled a still-running merge verify (task 8523).
    # task_id-keyed, phase='merge'; emitted by
    # orchestrator/src/orchestrator/merge_lane/worker.py::
    # SpeculativeMergeWorker._teardown_verify_task.  data {elapsed_ms, fraction,
    # cause, host, batch_size} per orchestrator/src/orchestrator/merge_lane/
    # verify_cancellation.py::merge_verify_cancelled_data: elapsed from the
    # entry's dispatch; fraction against the host's rolling median completed
    # verify, null until that host has completed one in this process;
    # batch_size the entry's own member count (absent before task 11056).
    # verify_cancellation.py::read_merge_verify_cancelled decodes it.
    merge_verify_cancelled = 'merge_verify_cancelled'
    # One merge-chain round minted, one settled, and one round record the
    # ledger could not write (task 10759, plans/merge-chain-visibility-prd.md
    # §8.1). task_id-keyed on the round's owner, phase='merge'. data is the
    # to_event_data() of ChainRoundStarted, ChainRoundSettled and
    # ChainRecordRejected in shared/src/shared/merge_chain.py, which decodes
    # them; written by orchestrator/src/orchestrator/merge_lane/chain_rounds.py.
    merge_chain_round_started = 'merge_chain_round_started'
    merge_chain_round_settled = 'merge_chain_round_settled'
    merge_chain_record_rejected = 'merge_chain_record_rejected'
    # A landing moved main past a test file the merge test schedule left out
    # although N-1 moves had missed it (plans/rotating-merge-test-schedule-prd.md
    # S2, task 12427). One row per breaching move, task_id-keyed, phase='merge';
    # emitted by orchestrator/src/orchestrator/merge_test_schedule/record.py::
    # record_landing. data {run_key, tip_commit, count, breaches: [{path,
    # uncovered, bound}]}: every breach, uncapped; uncovered is null when the
    # file has no usable coverage.
    merge_schedule_bound_breach = 'merge_schedule_bound_breach'
    # A merge-role scoped-verify red that the isolated-rerun-confirm gate
    # (verify.apply_merge_flake_suppression, PRD task α) demonstrated was a
    # CPU-starvation flake and suppressed so the merge could proceed.
    # task_id-keyed; data carries {node_ids: list[str], merge_sha: str,
    # measured_at: ISO-8601 str} — the suppressed pytest node-ids, the merge
    # commit whose verify was suppressed, and when the suppression was decided.
    merge_flake_suppressed = 'merge_flake_suppressed'
    # One row per flake-debt resolution pass, zero-row passes included, so an hour
    # with no row means the service is not running.  Producer:
    # harness.py::Harness._run_flake_debt_resolution_pass; data:
    # flake_debt_drain.py::ResolutionPassReport.event_data.
    flake_debt_resolution_pass = 'flake_debt_resolution_pass'
    # One row per deferral-sweep pass that flipped, would have flipped, notified
    # or failed, or whose surfaced task-id set changed (edge-triggered, INV-4).
    # Producer: orchestrator/src/orchestrator/deferral_sweep.py::
    # run_deferral_sweep_pass; data {evaluated, flipped, would_flip, notified,
    # surfaced, failed}, all counts.
    deferral_sweep_pass = 'deferral_sweep_pass'
    # One row per deferred task the deferral sweep released to pending.
    # task_id-keyed; producer orchestrator/src/orchestrator/deferral_sweep.py::
    # run_deferral_sweep_pass; data {task_id, kind, cause, record}: the record's
    # kind, the shared.task_deferral.LapseCause value, and the stored record JSON.
    deferral_expired = 'deferral_expired'
    # One firing of Abort trigger 3 (no in-flight verify progress for a full
    # budget) in orchestrator/src/orchestrator/merge_lane/inflight_verify.py::
    # InflightVerifyRun._abort_no_progress, requeue and cap-out alike.
    # task_id-keyed, phase='merge'; data is defined by
    # orchestrator/src/orchestrator/merge_lane/no_progress_abort.py::
    # NoProgressAbort.event_data.
    merge_verify_progress_abort = 'merge_verify_progress_abort'
    # One decision of the post-rebase re-verify gate, skip and fire alike,
    # written before any re-verify runs. task_id-keyed, phase='merge'; data is
    # defined by orchestrator/src/orchestrator/merge_lane/reverify_gate_decision.py::
    # ReverifyGateDecision.event_data. A fire's verdict is the merge_verify row
    # with the same task_id and merge_sha.
    merge_reverify_gate = 'merge_reverify_gate'
    # One merge-gate probe that could not measure, written by
    # orchestrator/src/orchestrator/merge_lane/gate_measurement.py::
    # GateUnmeasuredReporter.settle. task_id is the task whose merge was gated,
    # null when there is none; phase='merge'; data {gate: GateId, probe: ProbeId,
    # reason, rc: int or null for an exception arm, stderr_tail, disposition:
    # OnUnmeasured (what the gate did instead), window_count: this gate's
    # unmeasured results in the trailing storm window, this one included}.
    merge_gate_unmeasured = 'merge_gate_unmeasured'
    # The branch's OWN verify verdict at its tip, before any merge onto main —
    # distinct from merge_verify, the merge worker's verify of the branch
    # merged onto CURRENT main.  task_id-keyed; data is defined by
    # orchestrator/src/orchestrator/verify_evidence.py::workflow_verify_event_data,
    # and VerifySite there names every emitting site and what each reader
    # makes of its rows.  Its run_key (task 12332, via verify_event_fields)
    # names the run's rows in orchestrator/src/orchestrator/verify_outcome_store.py.  A 2752 checkpoint hit emits
    # phase_skipped(verify, reason='durable_verified_green') INSTEAD of this
    # row.  A non-orchestrator path (/merge-queue, /unblock, /do) emits it only
    # through merge_request(verified_green=True); without that vouch it is
    # absent, honestly, and the I5 branch-green fact
    # (orchestrator/src/orchestrator/merge_lane/disposition.py::
    # _branch_pre_merge_verify_green) degrades to INDETERMINATE by design.
    workflow_verify = 'workflow_verify'
    # An implement-phase task verify that came back red, and the green that
    # follows one.  Producer: orchestrator/src/orchestrator/workflow.py::TaskWorkflow;
    # task_id-keyed, phase='verify'; data is defined by
    # orchestrator/src/orchestrator/task_verify_reds.py::TaskVerifyRed.event_data
    # and ::GreenAfterRed.event_data.
    task_verify_red = 'task_verify_red'
    task_verify_green_after_red = 'task_verify_green_after_red'
    # One run of the offline lane's recording of a class of test units (task 15457), which its
    # recordings cite.  Written, with its data, only by
    # orchestrator/src/orchestrator/verify_cache/units/offline_record.py::record_offline.
    test_unit_recording = 'test_unit_recording'
    # One per call of the contagion guard (orchestrator/src/orchestrator/verify.py::
    # verify_failure_is_preexisting_on_main) and per call-site skip in the task
    # workflow (task 12045).  Producer: orchestrator/src/orchestrator/
    # main_probe_events.py::main_probe_sink, called from
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._verify_debugfix_loop
    # and orchestrator/src/orchestrator/merge_lane/main_health_probe.py::
    # _bare_main_fails_alike.  task_id-keyed, phase='verify', role task|merge,
    # duration_ms = time in the guard; data is defined by
    # orchestrator/src/orchestrator/main_probe_record.py::MainProbeEvent.event_data.
    # Readers: OPERATIONS.md "The contagion guard's main_probe events".
    main_probe = 'main_probe'
    # One per audited guard call whose probe found main red where the merge gate's
    # pass had cleared it (task 15697), beside that call's main_probe row and keyed
    # alike.  Producer: orchestrator/src/orchestrator/main_probe_events.py::
    # main_probe_sink; data: orchestrator/src/orchestrator/main_probe_record.py::
    # MainProbeEvent.audit_disagreement_data.
    main_probe_audit_disagreement = 'main_probe_audit_disagreement'
    # Client-feed θ (plans/client-feed-prd.md §4 decision 16). Producer:
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._emit_review_completed; data:
    # orchestrator/src/orchestrator/review_outcome.py::review_completed_payload.
    review_completed = 'review_completed'
    # The blocker severity check (task 12182), one per review while it is on. Producer:
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._check_blocker_severity; data:
    # orchestrator/src/orchestrator/blocker_severity_check.py::SeverityCheckOutcome.event_data.
    review_severity_check = 'review_severity_check'
    # Local-vs-remote verdict AGREEMENT.  THREE producers emit this member with
    # deliberately DIFFERENT data shapes — read the producer before the payload:
    #   - verify_runner.DriftDetector.check (the off-lane drift detective) emits
    #     {merge_sha, local_runner, remote_runner, passed, local_category,
    #     remote_category, local_failing_names, remote_failing_names,
    #     local_archive_paths, remote_archive_paths}.  Every per-arm key is
    #     ALWAYS present, so a consumer never has to tell an absent key apart
    #     from a clean result: the two *_category keys carry '' for a clean arm,
    #     *_failing_names a list ([] for a green arm, null for a red arm that
    #     named no test) and *_archive_paths a list of the archived logs that
    #     arm reported (task 8927).  A non-empty category such as 'merge_flake_suppressed'
    #     marks an arm whose green came from a flake-suppression rerun
    #     (verify.apply_merge_flake_suppression) rather than a clean first pass —
    #     i.e. the two hosts agreed, but one of them only agreed on a retry.
    #   - merge_lane/verify_cross_check.py::cross_check_remote_green emits
    #     {merge_sha, local_runner, remote_runner, passed, local_category,
    #     remote_category}, under the same ''-for-clean rule.
    #   - merge_shadow's warm/cold compare emits a wholly different
    #     {merge_commit, shadow_compare, warm_test_count, cold_test_count}.
    verdict_parity_ok = 'verdict_parity_ok'
    # A counted landing made a drift check owed (task 11001).  Producer:
    # merge_lane/drift.py::DriftCheck.note_landing.  Payload {merge_sha: the
    # commit that landing rested on, or null; land_count}.
    drift_check_owed = 'drift_check_owed'
    # A landing resting on a remote's verify of a commit on main settled the
    # owed drift check (task 11001).  Producer:
    # merge_lane/drift.py::DriftCheck.note_landing.  Payload {merge_sha,
    # vouching_request_id, first_leg_host, first_leg_accepted, legs_to_run}.
    drift_check_sampled = 'drift_check_sampled'
    # A drift check's other outcomes (task 11000).  Producer:
    # verify_runner.py::DriftDetector.check; payload
    # drift_conclusion.py::DriftFinding.event_data, diverged adding `escalated`.
    # Each run entry (drift_conclusion.py::DriftLegRun.to_wire) also carries
    # failing_names, archive_paths and cause_hint (task 8927).
    drift_check_diverged = 'drift_check_diverged'
    drift_check_flaked = 'drift_check_flaked'
    drift_check_fixed_since = 'drift_check_fixed_since'
    drift_check_no_result = 'drift_check_no_result'
    # Land-time remote-green cross-check (task 2822, fix b) telemetry. The
    # AGREE case reuses verdict_parity_ok above; these two give the divergence
    # and local-infra-inconclusive outcomes their own auditable types.
    # verify_cross_check_mismatch: remote PASS vs local trust-anchor FAIL — the
    # land is withheld (fail-closed), the remote runner quarantined, and a
    # blocking escalation filed; payload {merge_sha, remote_runner,
    # remote_passed, local_passed, local_category, remote_category}.
    # verify_cross_check_inconclusive: the local
    # cross-check runner was unavailable (RunnerUnavailable) so the remote green
    # is trusted (fail-safe) — the land proceeds but the skipped second opinion
    # is recorded.
    verify_cross_check_mismatch = 'verify_cross_check_mismatch'
    verify_cross_check_inconclusive = 'verify_cross_check_inconclusive'
    # Host-ENVIRONMENT parity at the drift-check cadence (task 4537, Lever C).
    # Sibling of verdict_parity_ok above, and deliberately NOT folded into it:
    # verdict_parity_ok says the two hosts reached the same verdict, which two
    # hosts running different tool versions do on almost every commit — right
    # up until the one where they don't.  These two say whether the hosts are
    # running the same TOOLS in the first place.
    #   verify_env_parity_ok: every compared probe matched.  Payload
    #     {local_runner, remote_runner, probe_keys: [str], dimensions: [str]}.
    #   verify_env_divergence: at least one probe differs.  Payload
    #     {local_runner, remote_runner, drift_dimensions: [str],
    #      diverging_probes: {key: {'local': str, 'remote': str}}} — both
    #     values are carried so an operator can read the skew straight off the
    #     event without re-probing either host.
    # Env divergence is a DETECTIVE control only: it alarms (one deduped L1)
    # and never quarantines, so a cosmetic probe difference cannot bench a
    # verify host.  Absent when verify_env_probes is [] (the shipped default).
    verify_env_parity_ok = 'verify_env_parity_ok'
    verify_env_divergence = 'verify_env_divergence'
    # data.queue_depth = the merge pipeline's depth right after the put,
    # INCLUDING the newly-queued request: the count that
    # orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.pipeline_depth,
    # snapshot()['depth'] and merge_heartbeat.depth share (task 5622).
    # Absent when the enqueuer holds no merge worker or the read failed.
    # PLUS the merge-pool facts of task 9908, always present and null when
    # unknown: orchestrator/src/orchestrator/merge_pool_facts.py::queued_request_fields.
    merge_queued = 'merge_queued'
    # data.queue_depth = the same merge pipeline depth as merge_queued's, read
    # at the pick, INCLUDING the picked request, which is now merging (task
    # 5622); absent when the read failed.
    # PLUS the pick record of task 9908 (absent if recording failed): the
    # picked request's id, lane, tier and pin and what still waited, from
    # orchestrator/src/orchestrator/merge_pool_facts.py::PickRecords; the pick
    # and each waiting entry also carry rank, age_secs and, when promotion moved
    # it, base_rank (task 9935).
    merge_dequeued = 'merge_dequeued'
    # Legacy: merge_deduplicated's name before task 9152, kept so historical rows still parse; nothing writes it.
    merge_coalesced = 'merge_coalesced'
    # A merge submission deduplicated onto one already in flight (task 9152).
    # data: {branch, source, eta_seconds when known}. source is 'registry' or
    # 'worktree' (merge_lane/intake.py), 'workflow'
    # (workflow.py::TaskWorkflow._submit_to_merge_queue), or
    # 'duplicate_submission' / 'live_original_redrain'
    # (merge_lane/intake_buffers.py).
    merge_deduplicated = 'merge_deduplicated'
    # A request enqueued while a DIFFERENT request holds its branch's in-flight
    # slot, so two live requests now exist for one branch (task 10116).
    # Emitted by orchestrator/src/orchestrator/merge_lane/intake.py::register_and_enqueue_merge_request.
    # data: {branch, request_id, snapshot_tip, holder_request_id, holder_task_id,
    # holder_source, holder_snapshot_tip}; a tip is null when unknown.
    # holder_source is the registry's acquire label: 'recovery' for a
    # journal-recovered slot, 'mcp' for both MCP-door and workflow-dispatched
    # slots; tell same-task holders apart via holder_task_id.
    merge_twin_enqueued = 'merge_twin_enqueued'
    # Periodic queue-depth heartbeat: emitted while items wait in the pipeline.
    # Queue-scoped (task_id=None). Payload: {depth, oldest_age_secs, head_of_line,
    # verify_in_progress}.  Closes the journalctl blind spot during long queue waits.
    merge_heartbeat = 'merge_heartbeat'
    # Emitted when a remote verify host becomes persistently unreachable (after
    # crossing the streak or time threshold).  Payload: {host, reason}.
    verify_host_unreachable = 'verify_host_unreachable'
    # Emitted when a previously-unreachable remote verify host passes health()
    # and is cleared back into the live pool.  Payload: {host, downtime_s}; a
    # host re-admitted from a skew bench adds quarantine_class='skew'.
    verify_host_recovered = 'verify_host_recovered'
    # Task 6565 (design D6): a remote verify host was benched in the 'skew'
    # class — reached, but it could not run the dispatcher's gate or gave no
    # usable verdict.  Emitted by the merge worker on every such bench.
    # Payload: {host, kind, reason, sticky, code_sha, identity} where identity
    # is GateIdentityPair.to_wire() or null.
    verify_host_skew = 'verify_host_skew'
    # Task 11735: the live verify-host roster.  Emitted by
    # orchestrator/src/orchestrator/merge_lane/host_quarantine.py::HostQuarantine
    # when a config reload's host plan is applied to the merge lane.  Every
    # payload carries host.
    # A host joined the pool (benched in class 'admission' when action is
    # 'admit'), or a draining host was enabled again.  Payload: {host, action}
    # with action 'admit' | 'undrain'.
    verify_host_admitted = 'verify_host_admitted'
    # A busy host was retired: it takes no new verify and leaves when its
    # lease is released.  Payload: {host}.
    verify_host_retiring = 'verify_host_retiring'
    # A retired host left the merge lane.  Payload: {host, drained_secs,
    # parked_at_retire, resolved_alarms}: seconds it drained (0 for a host
    # dropped at once), whether a failed cancel would have parked it, and how
    # many open bench alarms were resolved on evidence host_retired (null when
    # the escalation queue could not be read).
    verify_host_retired = 'verify_host_retired'
    # A host's live fields changed with no change to its slot state.
    # Payload: {host, changed_fields}.
    verify_host_retuned = 'verify_host_retuned'
    # A bench was requested for a host that is draining or that the lane's
    # allocator does not manage, so nothing was recorded.  Payload: {host,
    # membership, reason} with membership 'draining' | 'unmanaged' and the
    # requested bench's reason.
    verify_host_bench_ignored = 'verify_host_bench_ignored'
    # A verify wanted a warm lane and built cold (task 11488). Payload: cold_fallback.py::ColdFallback.event_data.
    cold_build_fallback = 'cold_build_fallback'
    # Emitted from enqueue_merge_request's terminal done-callback when a
    # MergeRequest future reaches its final state (resolved, cancelled, or
    # exception).  Payload shape: {request_id, branch, state, snapshot_tip,
    # merge_sha, superseded_by, generation, reason, landed_via_chain, lane,
    # source, absorbed_request_ids, queue_to_land_secs, vouching_request_id,
    # vouching_merge_sha, vouching_host}.  source (task 7925) is the request's
    # MergeRoute value (orchestrator/src/orchestrator/merge_lane/types.py::MergeRoute),
    # null for an ordinary workflow merge phase, and present on every row
    # written since task 7925; a request recovered at start-up reports
    # 'restart-recovery', because the journal does not carry its route.  state
    # is one of MergeOutcome.status values, 'abandoned' (cancelled future), or
    # 'error' (unexpected exception).  landed_via_chain is 1 on an item landed
    # by a deep merge-ahead chain walk and None otherwise (task 3186 δ); it is
    # what scripts/merge-deep-canary-predicate.sh sums for its items-landed-
    # per-deep-verify statistic.  (superseded_by/generation/reason had been
    # emitted but undocumented here; listed now rather than left stale.)
    # queue_to_land_secs (task 8523) is seconds on the monotonic clock from
    # this request's own enqueue to its finalize, present on every state;
    # readers filter state='done'.  The three vouching_* keys (task 7810) name
    # the verify a request landed on -- its request, verified commit and host
    # -- and are null unless that verify was another request's, not its own.
    # conflicted_paths, conflicted_paths_total and, when attributed,
    # counterpart_task_ids are present only when the outcome carries task
    # 7302's ConflictEvidence, in its spelling: a 'conflict', a train whose tip
    # merge conflicted, or a needs-rebase bounce (task 5733).
    # The serializer is merge_lane/types.py::TerminalOutcomeRecord.merge_finalized_data.
    # A merge worker stop writes merge_suspended instead (task 6310); rows
    # written before that task record a restart as state 'blocked' with reason
    # 'Merge worker shutting down'.
    merge_finalized = 'merge_finalized'
    # A merge request suspended by a merge worker stop (task 6310).
    # task_id-keyed; payload shape: {request_id, branch, reason,
    # absorbed_request_ids}, the last as on merge_finalized.  Sole emit
    # site: orchestrator/src/orchestrator/merge_lane/intake.py::enqueue_merge_request,
    # when the request's future is resolved with the merge worker's shutdown
    # outcome (orchestrator/src/orchestrator/merge_lane/suspension.py::resolved_with_shutdown).
    # The journal keeps such a request, and the next start re-enqueues it under
    # the same request_id, so it is not terminal and gets no merge_finalized row.
    merge_suspended = 'merge_suspended'
    # One review checkpoint that RAN (task 5343); a skipped or capped review
    # emits nothing.  Payload: {review_id, mode, findings_count, tasks_filed,
    # tasks_amended, cost_usd, reviewed_through, landings_covered, conclusive},
    # where reviewed_through is the events-table id of the newest 'done'
    # merge_finalized row the review covered.  conclusive is false when the
    # reviewer reported no findings (task 15585): the run used up its trigger,
    # but its landings stay unreviewed.  Rows without the key count as
    # conclusive.  Serializer:
    # orchestrator/src/orchestrator/review_cadence.py::ReviewRun.event_data;
    # reader: orchestrator/src/orchestrator/review_cadence.py::read_review_backlog.
    review_checkpoint_run = 'review_checkpoint_run'
    # Unconditional observability of the generic merge-blocked fall-through in
    # TaskWorkflow._submit_to_merge_queue.  Emitted BEFORE _mark_blocked and
    # ungated by has_open_l1, so `merge_finalized state=blocked` can never again
    # be followed by total silence when an unrelated open L1 suppresses the
    # escalation (task 2757; Reify 5120 RCA RC-2).  task_id-keyed; payload shape:
    # {reason, category, failure_category, cause_hint}.
    merge_blocked = 'merge_blocked'
    # One merge pre-verify screen run (task 7919); payload: merge_lane/screen.py::MergeScreen.
    merge_screen = 'merge_screen'
    # A resumed task branch whose HEAD does not merge cleanly onto main, found at
    # dispatch start before planning (task 7736).  Sole emit site:
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._settle_conflicting_base,
    # once per such dispatch.  task_id-keyed.  data, written by
    # orchestrator/src/orchestrator/dispatch_base.py::BaseConflict.to_event_payload:
    #   {main_sha, head_sha, conflicted_paths, conflicted_paths_total,
    #    counterpart_task_ids}
    # in task 7302's ConflictEvidence spelling; counterpart_task_ids is [] because
    # the conflict is against main itself.
    dispatch_base_conflict = 'dispatch_base_conflict'
    # A merger run skipped because the pre-merger rebase onto main already moved
    # the branch past the lane's conflict (task 10465).  Sole emit site:
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._resolve_and_resubmit,
    # once per skipped run; skips never chain.  task_id-keyed.  data:
    #   {branch, pre_rebase_head, rebased_head}
    merger_skipped_after_rebase = 'merger_skipped_after_rebase'
    # PRD merge-worktree-lifecycle-integrity §4 C4 (task 2930/η): the serial-lane
    # TRIPWIRE — a second concurrent LOCAL merge verify was dispatched while the
    # _MERGE_AHEAD_BOUND-derived per-host in-flight bound is 1.  DETECTION ONLY:
    # the dispatch is NOT blocked (C4: "no hard block"); this is the cheap net for
    # a request-identity leak of the task/5326 class (two journal entries for one
    # branch, both enqueued — 2026-07-22 12:10:26).  Sole emit site:
    # merge_liveness.alarm_serial_lane_breach, reached from
    # SpeculativeMergeWorker._inflight_append.  data:
    #   {local_inflight, per_host_bound, merge_ahead_bound, num_hosts,
    #    branch, request_id, host}
    # task_id = the dispatching item's task_id; phase = 'merge'.
    merge_serial_lane_breached = 'merge_serial_lane_breached'
    speculative_merge = 'speculative_merge'
    speculative_discard = 'speculative_discard'
    # Emitted by verify.run_scoped_verification when the merge gate (the
    # adoptable post-merge verdict path: role='merge' AND is_merge_verify=True)
    # would otherwise return a "nothing to run" TRIVIAL PASS — no source files,
    # empty existing_files (e.g. an ENOENT-clobbered worktree), or an empty
    # command set.  INV-1 (plans/merge-verdict-integrity-prd.md §1, §3.2)
    # forbids a no-evidence PASS from a merge-role verify: the would-be trivial
    # pass is ESCALATED to the project's full merge gate, or — if no full-gate
    # command exists — FAILs loud (VerifyResult category 'merge_no_evidence').
    # task_id-keyed; data carries {reason, resolution, measured_at}.  reason ∈
    # {no_source_files, empty_existing_files, empty_command_set}; resolution ∈
    # {full_gate, loud_fail}; measured_at is an ISO-8601 str.  Only the
    # dispatch-side LocalRunner threads an event_store, so the remote
    # in-worktree path is None-safe (correctness fix still applies; only the
    # event is dispatch-local, mirroring merge_flake_suppressed).
    trivial_pass_escalated = 'trivial_pass_escalated'
    # Task 5411: the merge gate a post-merge verify took, narrow or full, and what it ran
    # (docs/narrow-merge-gate.md). task_id-keyed; data carries {resolution, miss_reason,
    # miss_path, changed_paths, commands (None on the full gate), passed, base_sha, merge_sha}.
    merge_gate_resolution = 'merge_gate_resolution'
    # Task 5417: log-mode evidence that a post-merge verify's change would have taken a narrow gate
    # not yet deployed (would_take 'harness_gate') while the full gate ran; its verdict is on the row.
    # Recorded on the dispatcher by merge_lane/harness_gate_would_take.py::record_would_take, so
    # remote verdicts land. task_id-keyed; data carries {would_take, base_sha, merge_sha,
    # measured_at, classifier, full_gate}, full_gate.red_class ∈ {green, skipped_class, run_class,
    # undetermined}. A re-verified tree records one row per settled verify: dedupe by merge_sha.
    merge_gate_would_take = 'merge_gate_would_take'
    # Task 10996: a docs-lane request whose own change was not docs-only, at the merge or on the
    # rebased tree, returned to the normal lane (docs/narrow-merge-gate.md). task_id-keyed; data
    # carries {request_id, branch, reason, path}.
    merge_docs_lane_returned = 'merge_docs_lane_returned'
    # Task 11049 (plans/merge-pool-batches-prd.md §6.2): one row per verdict of a dispatched
    # in-flight entry, task_id-keyed on the owner. data is
    # merge_lane/observation.py::merge_observation_data's shape {observation_id, request_id,
    # merge_commit, tree, facts, rule_plan, chain_build}; merge_lane/observation.py::read_merge_observation
    # decodes it (chain_build is absent on rows written before task 11056).
    merge_observation = 'merge_observation'
    # Task 11051 (plans/merge-pool-batches-prd.md §6.6): one row per change of the merge lane's
    # batch state, data shaped by merge_lane/batch_state.py ({change, ...}).
    merge_batch_state = 'merge_batch_state'
    # Task 11051 (§6.6): every merge_evidence.checkpoint_every changes, the whole persisted batch
    # state, data shaped by merge_lane/batch_state.py.
    merge_batch_state_checkpoint = 'merge_batch_state_checkpoint'
    # Task 11051 (§6.6): one row per start, the batch state's rebuild report {ok, reason,
    # checkpoint_age_secs, rows_applied, rows_skipped} from merge_lane/batch_state.py.
    merge_batch_state_rebuild = 'merge_batch_state_rebuild'
    # Task 11052 (plans/merge-pool-batches-prd.md §6.4): one row per culprit scan applied or
    # abandoned, data built by merge_lane/scan_lane.py::merge_scan_data ({observation_id,
    # request_ids, outcome, reason, trees, verdict, waited_secs, probe}).
    merge_scan = 'merge_scan'
    # Task 12435 (plans/rotating-merge-test-schedule-prd.md §6.7, §6.11): one row per (transition,
    # episode, file) of the known-red book, data built by
    # orchestrator/src/orchestrator/merge_lane/known_red.py::known_red_event_data ({transition, episode_id,
    # file, module, test_ids, test_ids_overflow, first_red_sha, last_green_sha, source, reason, by, moved_sha,
    # fix_task_id, passed_over, collects, replacements, armed_files_24h}); task_id is the fix task, or null.
    main_known_red = 'main_known_red'
    # Task 12435 (§6.7): one row per request released past checks that fail on main; produced by the
    # red path of leaf B3 of the same PRD.
    merge_main_red_release = 'merge_main_red_release'
    # Task 12435 (§6.6): one row per root control, written when it ends; data built by
    # orchestrator/src/orchestrator/merge_lane/root_control.py::control_run_data ({mode, detached, sha,
    # request_id, checks, checks_overflow, secs, budget_secs, over_budget, problem, failed_twice, armed}),
    # emitted by merge_lane/known_red_arm.py; task_id is the request's task. A start refused at
    # known_red_arm.py's control cap writes no row and is counted in the known_red block's
    # controls.skipped_at_cap.
    control_run = 'control_run'
    # Task 12440 (plans/rotating-merge-test-schedule-prd.md §6.3, §6.11): one row per leak-row transition
    # (opened, classified, closed) of one known-red episode's file, written by
    # orchestrator/src/orchestrator/merge_lane/known_red_leaks.py; data built by
    # orchestrator/src/orchestrator/merge_test_schedule/leaks.py::leak_event_data ({transition, episode_id,
    # file, leak_class, cause_sha, cause_task_id, detected_by, members_exposed, last_green_sha,
    # first_red_sha}); task_id is null.
    merge_schedule_leak = 'merge_schedule_leak'
    # Task 13293 (plans/merge-lane-verify-base-class-2026-12-08.md §8 item 4): one row per
    # difference between today's base rules and the lineage judge, at a closed site (base_choice,
    # launch, detector, death, cascade), plus not_judged and failed findings. Produced by
    # orchestrator/src/orchestrator/merge_lane/lineage_shadow.py::LineageShadow; data is
    # merge_lineage_shadow_data's shape {site, finding, at, ...site fields}, and
    # read_merge_lineage_shadow decodes it. The lane's behaviour does not depend on it.
    merge_lineage_shadow = 'merge_lineage_shadow'
    # Contract-currency (INV-2, plans/merge-verdict-integrity-prd.md §1, §3.1)
    # telemetry: a RemoteRunner's verdict is adoptable only if the remote ran
    # the dispatcher's own gate code.  Since task 6565 every remote verify runs
    # in an immutable gate checkout of the dispatcher's deployed sha
    # (RemoteRunner.ensure_gate).  Both are runner-scoped (task_id optional).
    #
    # runner_stale: emitted by RemoteRunner.ensure_gate when the remote had no
    # ready gate of the deployed sha and ensure-gate.sh had to build one.  data
    # carries {runner, local_head: the deployed sha, remote_head: the sha this
    # runner's previous successful ensure used, or null}.
    #
    # runner_synced: emitted when the remote was brought current with the
    # dispatcher — a gate checkout built for the deployed sha (right after
    # runner_stale, kind='gate_checkout'), the project checkout's main ref
    # mirror-forced after a non-fast-forward (kind='project_main_mirror'), or
    # the project checkout's tags force-mirrored after a plain tag push was
    # refused twice, the retry ruling out a ref-lock race between roles
    # (kind='project_tag_mirror'; from_head/to_head null, a tag set has no
    # single head).  data carries {runner, kind, from_head, to_head, forced};
    # forced is True on both project mirror arms and False on gate_checkout.
    runner_stale = 'runner_stale'
    runner_synced = 'runner_synced'
    # Task 6565 (design D1): the process's deployed sha is flagged — HEAD moved
    # while the wire path was being imported (indeterminate), or a tracked
    # wire-path file was dirty.  Emitted once at startup by
    # Harness._announce_deployed_sha; data is DeployedSha.to_wire():
    # {sha, indeterminate, dirty_wire_path}.  The remote gate stays in use.
    deployed_sha_indeterminate = 'deployed_sha_indeterminate'
    # INV-3 chain-intact enforcement (PRD plans/merge-verdict-integrity-prd.md
    # §3.7 new vocab).  Emitted whenever a verdict (PASS or FAIL) is VOIDED
    # because its verified tree no longer chains onto a still-live prefix — the
    # item's base_sha points at a dead commit (failed/ejected/superseded/
    # re-merged since verify dispatch).  A distinct type (not speculative_discard)
    # so the phantom-block-avoided signal is separately countable via the event
    # census.  data: {dead_link, reason ('chain_dead'), point ('dispatch'|'adoption'),
    # item_commit (the voided item's own merge commit), killer ({site, task_id}:
    # the DeadBaseSite and task whose lane event recorded dead_link dead, null
    # when unknown; vocabulary in merge_lane/dead_base_ledger.py, task 8523)}.
    verdict_voided = 'verdict_voided'

    # Task lifecycle
    task_started = 'task_started'
    # Payload: outcome, the six counters, reason, block_phase and charter_class
    # (a shared/src/shared/quality_series/rows.py::CharterClass value, or null when
    # the block has no architect-stage class).
    task_completed = 'task_completed'

    # Zero-progress requeue backstop (task 3068, origin incident reify
    # esc-5556-1).  Emitted when a task has been burning dispatch slots with
    # nothing to show for it — a class the requeue cap cannot see by design;
    # see orchestrator/src/orchestrator/zero_progress_requeue.py (module
    # docstring) for why.  This event is its only telemetry.  Both are keyed on
    # the REAL task_id (the escalation uses a synthetic sentinel id, but the
    # events must stay joinable against task_completed).
    # data: {streak, threshold, span_seconds, reason, block_phase}
    zero_progress_requeue = 'zero_progress_requeue'
    # ...and its recovery half, emitted when the streak breaks and the filed
    # blocking L1 is auto-resolved.  data: {streak, resolved}
    zero_progress_requeue_recovered = 'zero_progress_requeue_recovered'
    # A held workflow slot whose task recorded no other event for longer than
    # its phase's threshold (task 3171, orchestrator/src/orchestrator/progress_age.py).
    # One row per L1 filed, keyed on the REAL task_id, phase = the slot's phase.
    # data: {age_secs, threshold_secs, measured_from, slot_started_at,
    #        last_event_type, last_event_role, last_event_at,
    #        reserve_account, reserve_release_at}; the two reserve keys name the
    #        allowance-reserve wait the task is still in, None when it is in none.
    workflow_progress_stalled = 'workflow_progress_stalled'

    # Warm-lane session resume (task γ, plans/warm-lane-session-resume-prd.md).
    # Emitted by the _run_slot eligibility guard, only when a recovered agent
    # session was present for the dispatched task:
    #   session_resume          — an eligible session was injected as --resume.
    #   session_resume_fallback — an ineligible session degraded to fresh
    #                             dispatch; data.reasons is a SORTED list of
    #                             EVERY reason it was ineligible, drawn from
    #                             {stale, capped, no_transcript, reseeded}.
    #   session_resume_capped   — resume_count reached max_resumes_per_task and
    #                             was the ONLY disqualifier; by-design
    #                             throttling of an otherwise healthy session,
    #                             degrades to fresh dispatch. A capped session
    #                             that ALSO failed freshness or corroboration
    #                             emits session_resume_fallback instead, with
    #                             `capped` still present in data.reasons — it
    #                             would not have resumed anyway, so counting it
    #                             as throttling would overstate that population.
    # (enabled=False degrades silently — no event.)
    #
    # Of the fallback reasons, `reseeded` is EXPECTED, not a failure (task
    # 3256): warm-lane acquire ALWAYS re-seeds a lane from base, wiping
    # <lane>/.task/ and the whole claude-config transcript store with it, so a
    # session adopted at boot routinely finds its store gone by re-dispatch. The
    # event is still emitted so the rate stays measurable (PRD open question 3 —
    # lane-collision rate is read off these reasons post-deploy). Which reasons
    # feed the fallback-storm streak is a SEPARATE question from which event is
    # emitted; the _run_slot guard's streak branch in harness.py is the answer.
    #
    # Ratio recipe: there is no separate "attempt" row — attempts are the SUM of
    # the three outcome events (session_resume + session_resume_fallback +
    # session_resume_capped) for a window, since the guard emits exactly one per
    # dispatch that carried a recovered session. Read the fallback RATE as a
    # ratio against that denominator rather than as an absolute count, and split
    # the numerator by json_extract(data, '$.reasons'). Because the list is
    # SORTED, that expression is a stable string and a plain GROUP BY 1 is a
    # CO-OCCURRENCE census — '["no_transcript","stale"]' is its own bucket,
    # distinct from '["stale"]' — with no json_each needed. (enabled=False emits
    # nothing, so a zero total means either no recovered sessions or the kill
    # switch.)
    #
    # TIME SPLIT — rows emitted BEFORE task 3728 carry a SCALAR '$.reason'
    # holding only the FIRST matching reason, and no '$.reasons' at all. A naive
    # lifetime query therefore mixes two code generations: '$.reasons' silently
    # skips every pre-change row, and '$.reason' silently skips every one after,
    # each returning a confident partial answer rather than an error. Bound any
    # query by ts, or coalesce the two fields deliberately — and do not compare
    # a pre-change reason census against a post-change one, because the older
    # generation UNDER-counts every reason that lost a first-match race.
    #
    # session_resume_fallback additionally carries `data.archive_available: bool`
    # (task 3727) on EVERY fallback — reseeded and genuine alike —
    # answering "was this session actually RECOVERABLE from the durable
    # transcript archive?", i.e. did its transcript survive outside the wiped
    # worktree. Query it as json_extract(data, '$.archive_available') alongside
    # the '$.reasons' split, so the fallback population can be cut into
    # recoverable vs genuinely lost.
    #
    # session_resume and session_resume_capped deliberately do NOT carry the
    # field, so the ratio recipe's DENOMINATOR above is unchanged — the
    # instrument was added to exactly one of the three outcome events.
    #
    # The rate this field exposes is a MEASUREMENT, not a target: it quantifies
    # a recoverable population that nothing yet acts on (INV-3
    # instrument-before-acting). Task 3619 will deliberately move it upward, so
    # a rising archive_available rate is that work landing, not a regression.
    session_resume = 'session_resume'
    session_resume_fallback = 'session_resume_fallback'
    session_resume_capped = 'session_resume_capped'

    # session_config_dir_ambiguous (task 3620) — the surviving worktree holds
    # config-dir candidates but NOT the one this session's transcript would be
    # in, so the recovered session cannot be corroborated at all.
    #
    # Emitted by orchestrator/src/orchestrator/harness.py::Harness._adopt_recovered_session,
    # at BOOT during crash recovery — NOT by the _run_slot dispatch guard that
    # emits the three events above. The config dir is DERIVED from the adopted
    # task id (the sole creator, shared/src/shared/config_dir.py::TaskConfigDir,
    # names it `claude-config-<task_id>`); when that derived dir is absent but
    # other `claude-config-*` dirs are present, the worktree belongs to some
    # other owner — e.g. the `claude-config-<task_id>-unblock` dir created by
    # orchestrator/src/orchestrator/dry_run_unblock.py::dry_run_unblock. Nothing
    # is stashed, so the ensuing dispatch is a GUARANTEED 'no_transcript'
    # fallback. Before this event that outcome was silent: the resolver stashed
    # a lexically-first candidate, the dispatch-time re-glob found no transcript
    # there, and the session degraded with zero operator signal.
    #
    # NOT part of the ratio recipe's denominator above, and this is the one
    # thing to get right when querying it — the same trap
    # session_resume_failed's own comment warns about, restated because this
    # member sits inside the family block. The three outcome events are one per
    # DISPATCH that carried a recovered session; this one is one per ADOPTION
    # that could not resolve. Adding it to that sum would mix populations
    # counted on different units and inflate the attempt count.
    #
    # Emitted IF AND ONLY IF candidates exist and the derived dir is absent. An
    # empty `.task/` — no `claude-config-*` at all — stays SILENT: that is
    # ABSENCE, not ambiguity, and it is the dominant recovered-session
    # population (warm-lane acquire always re-seeds a lane from base, wiping the
    # transcript store, which is why `reseeded` is a by-design fallback reason
    # above). Emitting there would fire on nearly every recovered lane and put
    # the most-expected outcome in the same bucket as a genuine defect. That
    # population is already instrumented at dispatch by
    # session_resume_fallback's '$.archive_available'.
    #
    # data: {expected, found, session_id, task_id} — `expected` the derived
    # path, `found` a SORTED list of every candidate path as a string so
    # json_extract(data, '$.found') is a stable group key (same discipline as
    # '$.reasons'), `session_id` the sidecar's session, `task_id` the adopted
    # key (also passed as the row's task_id, so it stays joinable).
    #
    # SQL: which derived path was missing, and what was there instead —
    #   SELECT json_extract(data, '$.expected'), json_extract(data, '$.found'),
    #          COUNT(*)
    #     FROM events WHERE event_type = 'session_config_dir_ambiguous'
    #    GROUP BY 1, 2;
    # A nonzero count is a definite lost resume with a definite cause, unlike a
    # fallback census — which is why it also files a deduped L1 (one open at a
    # time, under harness.py::Harness._CONFIG_DIR_AMBIGUOUS_SENTINEL) rather
    # than being counted against a storm threshold.
    #
    # It consequently does NOT feed the session-resume fallback-storm streak,
    # and that exclusion is STRUCTURAL rather than a carve-out: this is
    # detected at BOOT during adoption, while the streak is only ever touched
    # in the _run_slot DISPATCH guard — unlike the by-design `capped` case,
    # which sits inside that same guard block and therefore does need an
    # explicit branch. So config.fallback_storm_threshold has no effect here
    # and an ambiguity L1 appearing alone is not evidence of a resume storm.
    session_config_dir_ambiguous = 'session_config_dir_ambiguous'

    # session_resume_failed (task 3578) — an ARMED resume that then failed to
    # happen. It closes the population that was previously journal-only and
    # runs.db-INVISIBLE: an armed --resume whose transcript the CLI could not
    # resolve exits before it ever contacts the API, so none of the three
    # events above, and no cost or cap row, ever recorded that the session was
    # lost.
    #
    # WHICH PRODUCER ARMED IT is not what this used to say. The original text
    # read "a resume that was ADOPTED by the _run_slot guard above", and the
    # data says otherwise: measured 2026-09-16 against runs.db, all 10 rows are
    # stage='cli', spanning 2026-08-24..2026-09-15, and NOT ONE of their
    # session ids (or task ids) appears among the 8 session_resume rows the
    # guard has ever emitted — whose nearest neighbours in time, 2026-08-20 and
    # 2026-09-16, fall outside the failure span entirely. The only other writer
    # of TaskWorkflow._pending_resume_session_id is the IN-WORKFLOW
    # progress-timeout re-arm (workflow.py::TaskWorkflow, the re-arm beside the
    # progress-timeout handler), so that is what armed all ten.
    #
    # That is also why this population, and not the guard's, is dense enough to
    # carry an alarm — see the streak note below.
    #
    # THE INV-4 STORM STREAK'S SOLE GENUINE FEEDER since task ε/3733. Every
    # TaskWorkflow row here is also reported to Harness.note_resume_failed,
    # which subtracts the by-design carve-out and counts what is left as a
    # chained run. FEEDS the streak: stage='cli' from a task workflow — since
    # task 5579 that means the CLI rejected the armed session before any model
    # turn (the restore ran a phase earlier and is not what failed) — and
    # stage='pre_flight' with restore 'fault' or 'published'. Does NOT feed it:
    # restore 'disabled' (the kill switch) and 'miss' (the archive-COVERAGE
    # signal, which belongs on a RATE watch rather than a consecutive-run
    # detector) — harness.py::_BY_DESIGN_RESTORE_OUTCOMES — and steward rows
    # (data.role == 'steward'), which never reach Harness.note_resume_failed.
    # A restore outcome added later is GENUINE by default and must be added to
    # that constant to be exempted. No new EventType was introduced for the
    # feeder and no fourth term was added to the ratio denominator below: these
    # rows already ARE the population, and a second event would be a second
    # source of truth for one fact.
    #
    # NOT part of the ratio recipe's denominator above, and this is the one
    # thing to get right when querying it. The three events above are emitted by
    # the _run_slot guard, exactly once per DISPATCH that carried a recovered
    # session. This one is emitted by TaskWorkflow._invoke (and by the steward),
    # i.e. once per INVOCATION — and a single dispatch invokes several roles —
    # so adding it to that sum would compare populations counted on different
    # units and silently inflate the attempt count.
    #
    # data.stage splits the two ways an adopted resume dies:
    #   pre_flight — _invoke corroborated the session against the config dir it
    #                was about to export as CLAUDE_CONFIG_DIR, found no
    #                transcript there (and could not rehydrate one from the
    #                durable archive), and dispatched FRESH instead of arming a
    #                --resume the CLI would reject. data: {stage, session_id,
    #                role, restore} — `restore` is the rehydration OUTCOME, one
    #                of 'disabled' (session_resume.restore_from_archive off),
    #                'miss' (the archive genuinely holds no entry for that
    #                session and nothing else — the archive-COVERAGE signal),
    #                'fault' (the restore raised: archive-root composition OR
    #                the restore's own I/O, the latter reaching this arm only
    #                because _invoke calls the helper with strict=True — see
    #                the restore_outcome vocabulary comment in workflow.py) or
    #                'published' (restore claimed success yet the CLI-facing
    #                locator still cannot see it: pathological, unreachable by
    #                construction, counted rather than assumed away).
    #   cli        — the resume WAS armed and the CLI REJECTED it before any
    #                model turn (shared/cli_invoke.py::is_resume_rejected), so
    #                invoke_with_cap_retry retried fresh — a retry that may
    #                itself fail — and nothing else anywhere records the loss.
    #                data, built by cli_resume_failed_data:
    #                {stage, session_id, session_ids, role, fallbacks}, where
    #                `fallbacks` is AgentResult.resume_fallbacks — the count of
    #                fresh retries this one invocation had to make — and
    #                `session_ids` are the ids those retries dropped, oldest
    #                first (`session_id` is the first of them, i.e. the resume
    #                the orchestrator itself adopted). Emitted ONLY when _invoke
    #                armed the resume: the shared/ counter also increments for a
    #                resume its retry loop re-armed internally after a cap hit,
    #                which a plain fresh dispatch can reach, and counting those
    #                would inflate the ratio below past 1.
    #                A resumed run that ran turns and THEN ended non-success
    #                (the ended_awaiting_background downgrade, a budget kill) is
    #                a SURVIVING resume: it emits nothing here and reports
    #                note_resume_succeeded (task 5579). Rows written before 5579
    #                are contaminated by exactly that population: 0 of 25
    #                measured were rejections.
    #                The steward also emits stage='cli' rows, data.role ==
    #                'steward'. Those are live-continuation resumes, never
    #                adopted by the _run_slot guard and never fed to the INV-4
    #                streak, so exclude them from the ratio below.
    #
    # SQL split, alongside session_resume_fallback's '$.reasons' /
    # '$.archive_available' ones:
    #   SELECT json_extract(data, '$.stage') AS stage, COUNT(*)
    #     FROM events WHERE event_type = 'session_resume_failed'
    #    GROUP BY stage;
    # Read it, without the steward rows, against session_resume (the
    # adopted-resume count) rather than against the three-event sum: it answers
    # "of the resumes we decided to make, how many did not survive to the
    # agent?".
    session_resume_failed = 'session_resume_failed'
    # cap_hit_resume (task 3986): one row per invocation whose cap-retry loop
    # dispatched at least one --resume of its own capped session; producers
    # TaskWorkflow._invoke and the steward; data shape:
    # orchestrator/src/orchestrator/invocation_provenance.py::cap_hit_resume_data.
    # Per invocation, outside the session_resume ratio denominator; the cap
    # itself is in account_events.
    cap_hit_resume = 'cap_hit_resume'

    # Producer of both: orchestrator/src/orchestrator/agent_dispatch.py::SessionDispatch,
    # for a role that a remote worker runs, while the project has an agent host.
    # agent_attempt_placed — where one attempt goes. Payload: {request_id,
    # generation: int | null before a lease, host: str | null for this
    # machine, reason, detail}; reason is null on a host, else an
    # orchestrator/src/orchestrator/agent_pool.py::NotPlacedReason value, or
    # 'refused' when the leased host launched nothing.
    agent_attempt_placed = 'agent_attempt_placed'
    # agent_attempt_delivered — a host's stored result is in its place here.
    # Payload: {request_id, generation: int, host, outcome: 'completed' |
    # 'interrupted', withheld: why there is no verdict or null,
    # transcript_missing: why or null}.
    agent_attempt_delivered = 'agent_attempt_delivered'

    # Boot reap of a zombie agent_session.json (plans/session-resume-eligibility-seam-prd.md
    # γ/D7), producer harness.py::Harness._reap_zombie_sidecars. One row per
    # cleared sidecar; data: {sidecar_path, task_id, owner_pid, age_secs, status}.
    sidecar_reaped = 'sidecar_reaped'
    # One row per boot scan, zero-reap boots included; data:
    # agent_session_reaper.py::ReapTally.event_data.
    sidecar_reap_summary = 'sidecar_reap_summary'

    # Scheduler fairness
    task_skipped = 'task_skipped'
    # Producer: scheduler.py::Scheduler._note_passed_over, when a task's
    # passed-over count reaches a multiple of `passed_over_event_stride` (the
    # INV-4 storm escape; every count is in the snapshot's passed_over_counts).
    # Payload {passed_over_count, stride, rank, dispatched_task_id}: the count,
    # the stride it crossed, the task's 1-based rank in the scan, and the
    # lower-ranked winner.  Observability only (PRD C8).
    task_passed_over = 'task_passed_over'
    # Producer: scheduler.py::Scheduler._journal_age_resets, for each reset
    # age_anchors.py::AgeAnchors.observe returns.  Payload
    # {anchor: int, pending_since: str}: the max_id the task's age now counts
    # from, and the stamp whose change signalled the reset.  Emitted once per
    # applied reset; restoring that anchor at a later process start emits
    # nothing.
    age_anchor_reset = 'age_anchor_reset'
    # Producer of both: scheduler.py::Scheduler._complete_parks (semantics there).
    # Every emitted reservation_* event carries data.source in {pin, fairness}
    # (task 6040): an operator pin's reservation, or the automatic machinery's.
    # Pin-sourced installed / shadowed / install_blocked carry pin_order in
    # place of the tier fields (priority, preempted_by_priority): a pin rank
    # lies above every tier, so no tier describes it.
    reservation_installed = 'reservation_installed'
    reservation_install_blocked = 'reservation_install_blocked'
    # reservation_expired reasons: owner-state ones on scheduler.py::Scheduler._park_hold_refusal,
    # pin-phase ones on pin_reservation.py::PinReleaseReason, and 'reserve_now_withdrawn'
    # from scheduler.py::Scheduler._release_withdrawn_reservations.
    reservation_expired = 'reservation_expired'
    reservation_evicted = 'reservation_evicted'
    reservation_shadowed = 'reservation_shadowed'
    reservation_restored = 'reservation_restored'
    reservation_used = 'reservation_used'
    reservation_force_evicted = 'reservation_force_evicted'
    reservation_force_evict_refused = 'reservation_force_evict_refused'
    # A pinned task failed to take its module locks (task 6040).  Producer:
    # scheduler.py::Scheduler._phase_select_pins.  Payload: {task_id,
    # pin_order, head, blockers: [{module, owner, kind: held|parked}]}, with
    # the blockers named BEFORE the head's own reservation installs.  Emitted
    # when the pin becomes blocked, then at most once per
    # pin_blocked_emit_interval_secs while it stays blocked.
    pin_blocked = 'pin_blocked'
    # A dispatch candidate was refused its locks by parks alone, none of which
    # outranks it (task 6328).  Producer, and the one statement of the payload:
    # scheduler.py::Scheduler._note_park_refusal.  Emitted once the refusal has
    # lasted park_refused_emit_interval_secs, then at most once per that interval.
    park_refused = 'park_refused'
    # The starvation watchdog fired on a task (task 3821).  Producer, and the
    # one statement of the payload: scheduler.py::Scheduler._deliver_starvation_finding,
    # whose pin fields come from starvation_watchdog.py::PinOutcome.as_payload;
    # predicate in starvation_watchdog.py::classify.  Emitted once per firing
    # (deduped by the watchdog's escalated set, which survives restarts), and
    # once more when a firing the auto-pin cap turned away gets a slot.
    starvation_detected = 'starvation_detected'
    # Emitted once per acquire_next tick when the fused-memory task read
    # FAILED (distinct from a genuinely empty project) and the park-eviction
    # drain was therefore SKIPPED (fail-safe, survey finding C3).
    # Scheduler-scoped (task_id=None). Payload: {consecutive_failures}.
    park_eviction_deferred_fm_unavailable = 'park_eviction_deferred_fm_unavailable'
    scheduler_tier_cap_idle = 'scheduler_tier_cap_idle'
    # EASY-backfill admission through parks (task 3823 / scheduler-scoring PRD
    # C7).  Emitted when a candidate blocked ONLY by another task's park is
    # admitted through it because its predicted hold, times the configured
    # safety factor, fits inside the gap that park is provably still waiting
    # on.  Payload: {predicted_hold, safety_factor, admission_bound,
    # provable_assembly_delay, park_owners, modules}.
    #
    # Predicted AND (via park_backfill_overstay) realized are both recorded so
    # the modelled 7-9% overstay rate at safety x2.5
    # (plans/evidence/scheduler-scoring-2026-08-06/PARKING_MODEL_REPORT.md:254-255)
    # is MEASURED in production rather than assumed.  backfill_safety_factor
    # is green-tier reloadable precisely so that measurement can retune it.
    park_backfill_granted = 'park_backfill_granted'
    # The settlement of the above: emitted at release when a back-filled hold
    # ran LONGER than the bound its admission promised.  Payload:
    # {predicted_hold, safety_factor, admission_bound, realized_hold,
    # overstay_secs, park_owners, modules}.  Predicted and realized both ride
    # on the event on purpose — the comparison is the finding, and nobody
    # should have to reconstruct it from log lines.
    #
    # NOT emitted through _emit_lock_event: that chokepoint is contractually
    # the lock-event single writer and raises on any other event type.
    park_backfill_overstay = 'park_backfill_overstay'
    # Anchor-coverage arming gate (task 3819 / scheduler-scoring PRD D12, I-6).
    # Producer: scheduler.py::Scheduler._note_anchor_coverage, once per tick whose
    # share of candidates carrying a parseable metadata.pending_since is below
    # scoring.new_scoring_min_anchor_coverage — the whole tick then scores on
    # the legacy formula.  Scheduler-scoped (task_id=None).  Payload:
    # {coverage, threshold, candidates, with_anchor, consecutive_ticks}.
    scoring_anchor_coverage_low = 'scoring_anchor_coverage_low'

    # Scheduler priority overrides
    #
    # Pin-event contract (task 1290, rewritten by task 14553):
    #
    # Every pin transition is journaled once, in the same transaction as the
    # override write, in scheduler_overrides.db::pin_transitions, and projected
    # exactly once into runs.db by
    # orchestrator/src/orchestrator/pin_journal.py::PinJournalProjector,
    # dedup-keyed by data.mutation_id (the partial UNIQUE index
    # idx_events_pin_mutation_id).  Each projected row's timestamp is the
    # transition's effective_at, not the projection time.  The six projected
    # types are IDEMPOTENT_EVENT_TYPES below; their payloads (schema_version 2)
    # are built and decoded only by shared/src/shared/pin_vocab.py.  The
    # authoritative current queue is still OverrideStore.get_pin_queue.
    #
    # priority_override_set / priority_override_cleared: boost and
    #   reserve-now changes, still diffed per tick by
    #   scheduler.py::Scheduler._emit_override_diff_events.
    # task_pinned: a transition of kind pinned.
    # task_unpinned: kinds unpinned and terminal_gc (terminal_gc carries
    #   terminal_status).
    # pin_queue_reordered: kind reordered, one row per moved task.
    priority_override_set = 'priority_override_set'
    priority_override_cleared = 'priority_override_cleared'
    task_pinned = 'task_pinned'
    task_unpinned = 'task_unpinned'
    pin_queue_reordered = 'pin_queue_reordered'
    # pin_owner_changed: kinds owner_changed (a pin changed source) and
    #   tombstone_cleared (an automatic source's unpinned row was deleted).
    #   Producer: PinJournalProjector; payload: pin_vocab.JournalEntry.to_event.
    pin_owner_changed = 'pin_owner_changed'
    # pin_journal_checkpoint: the project's whole pin membership as of a
    #   synced journal seq, written on the projector's first sync per process
    #   and after a journal gap.  Scheduler-scoped (task_id=None).  Producer:
    #   PinJournalProjector; payload: pin_vocab.PinCheckpoint.to_event.
    pin_journal_checkpoint = 'pin_journal_checkpoint'
    # pin_dispatch_cohort: a task dispatched while holding a pin, with that
    #   pin's source and order at the dispatch instant.  Producer:
    #   PinJournalProjector from scheduler_overrides.db::dispatch_pin_cohorts;
    #   payload: pin_vocab.DispatchCohort.to_event.
    pin_dispatch_cohort = 'pin_dispatch_cohort'

    # Scheduler park-and-stop pause (AFK hardening, task 1322).
    # scheduler_paused: emitted when Harness.pause_scheduler() is called
    #   (whether by the park-stop trip, a sibling cost-ceiling watcher, or a
    #   human operator).  Data payload: {reason, threshold, window_hours}.
    # scheduler_resumed: emitted when Harness.resume_scheduler() releases the
    #   last hold, so dispatch resumes.  Data payload: {pause_class}.
    # scheduler_hold_cleared: a partial release (task 4691); other holds remain
    #   and dispatch stays paused.  Data payload: {pause_class, active_holds}.
    # scheduler_pause_restored: emitted on orchestrator restart when a persisted
    #   pause is loaded from runs.db.  Distinct from scheduler_paused so the
    #   event timeline self-documents cross-run continuity.  Data payload:
    #   {reason, pause_at, restored_from_run_id, reasserted, ewa_value,
    #   ewa_threshold, disposition}.  reasserted=false ends the pause (read by
    #   digest.py::repended_during_current_pause).
    scheduler_paused = 'scheduler_paused'
    scheduler_resumed = 'scheduler_resumed'
    scheduler_hold_cleared = 'scheduler_hold_cleared'
    scheduler_pause_restored = 'scheduler_pause_restored'
    # A resolution re-pended a task while dispatch is paused (task 5311).
    #   Emitted by Harness._flag_repend_while_paused; payload {escalation_id, pause_reason}.
    repend_while_paused = 'repend_while_paused'

    # Plan revalidation
    # A revalidation architect pass succeeded. data: {trigger, changed_files_count, overlap_count};
    #   trigger is 'requeue' (PLAN after a requeue) or 'growth' (an EXECUTE iteration head, task 5732).
    plan_revalidated = 'plan_revalidated'
    # Task 5732 — the task's own work grew by plan_growth_revalidation_commits since an architect
    #   last reviewed its plan, so a growth revalidation fires at an EXECUTE iteration head. Emitted
    #   after the allowance is spent and before the architect runs.
    #   data: GrowthFiring.event_data() = {branch_commits, reviewed_at_commits, threshold, grown}
    plan_growth_revalidation = 'plan_growth_revalidation'
    # Tasks 4031, 7119 — a plan's _task_text_fp was absent or unequal to the task's text at one
    #   of three sites (orchestrator/src/orchestrator/plan_text_drift.py::PlanTextDriftSite):
    #   revalidation (the Lever-B skip is declined and the architect told), recovered_plan (a
    #   crash-recovered plan is routed to _plan(), so the revalidation event follows it) or
    #   merge_submission (the run is requeued instead of merging). phase: 'plan', or 'merge'
    #   for merge_submission.
    #   data: {site, drift, plan_text_fp, task_text_fp, plan_session_id}
    plan_text_drift = 'plan_text_drift'
    # Task 7708 — a replan ruling resolved after the plan's confirmation moved plan.json into
    #   the superseded-plans archive; the architect plans fresh, keeping the branch.
    #   data: {escalation_id, archived_as, plan_session_id}
    plan_superseded = 'plan_superseded'
    # Task 7708 — a confirmed crash-recovered plan was not adopted, because rulings were
    #   resolved after its confirmation; _plan() takes it instead.
    #   data: {escalation_ids}
    recovered_plan_demoted = 'recovered_plan_demoted'
    # Task 4032 — a revalidated plan dropped a done step without a descope record or newly
    #   shared a done commit, and one remedy architect pass did not fix it; the prior plan is
    #   restored and the task takes the no-plan hold.
    #   data: DoneStepIntegrityVerdict.to_dict()
    done_step_integrity_refused = 'done_step_integrity_refused'

    # Config hot-reload (plans/config-hot-reload-prd.md, task beta) — emitted
    # by Harness.reload_config() on every call, success or failure. Data
    # payload = the full reload report: {reloaded, config_path, applied,
    # restart_required, unchanged, error}.
    config_reload = 'config_reload'

    # Plan salvaged — the architect CLI run reported failure (e.g. budget/turn
    # cap) but had already written a finalized, valid plan to disk; the
    # workflow uses that plan instead of discarding it and re-planning.
    plan_salvaged = 'plan_salvaged'

    # Plan lifecycle restored (PRD S9 D3, boundary row 5c) — emitted by
    # TaskWorkflow._restamp_after_implementer when an implementer iteration
    # left plan.json with its lifecycle stripped (a raw edit, not plan-tools)
    # and orchestrator/plan_restamp.py::restamp_after_agent_edit put back the
    # lifecycle captured before the iteration. Data payload =
    # {restored_markers: [<on-disk lifecycle keys put back>]}.
    plan_lifecycle_restored = 'plan_lifecycle_restored'

    # Architect merge-landing-desync exit (plans/architect-already-complete-
    # exits.md §β) — emitted once per `.task/ready_to_merge.json` report by
    # TaskWorkflow._handle_ready_to_merge_report, on BOTH dispositions, so the
    # decision is legible without scraping logs:
    #   accepted  → data: {decision: 'enqueued', tip, main_sha, request_id,
    #                      evidence}
    #   duplicate → data: {decision: 'duplicate', tip, main_sha, marker}
    #   rejected  → data: {decision: 'rejected', predicate: <name>,
    #                      measured: {...}}  — `predicate` names the FIRST
    #               desync predicate that failed and `measured` carries the
    #               first-hand values it was judged against.
    architect_desync_merge = 'architect_desync_merge'

    # Phase skipped — emitted when an optimistic-path optimisation
    # short-circuits a workflow phase (B: revalidation skipped on overlap=0;
    # C: full architect+implementer skipped via SIMPLE_TASK).
    phase_skipped = 'phase_skipped'

    # Execution path selected — emitted on every dispatch by
    # TaskWorkflow._drive once orchestrator/execution_path.py::
    # select_execution_path has chosen the pipeline, SIMPLE_TASK or LEAF_OWNER
    # path. payload = {path, reason, trial_arm, declared_execution_path,
    # declared_files}. declared_files is the dispatch-time metadata.files,
    # which the plan-boundary heal later overwrites, so this event is the
    # durable record of the author's declared footprint
    # (docs/leaf-owner-trial.md).
    execution_path_selected = 'execution_path_selected'

    # Auto-eval — original task's branch + worktree renamed and a sibling
    # redo task dispatched on the full-architect path so the optimistic
    # path's outcome can be ground-truthed against a baseline.
    auto_eval_dispatched = 'auto_eval_dispatched'
    # One decision event per optimistic-path block the auto-eval hook declined
    # or failed to dispatch, its reason from auto_eval_trigger.AutoEvalSkipReason.
    auto_eval_skipped = 'auto_eval_skipped'

    # Retry cap — per-task REQUEUED counter exceeded; emitted once per
    # cap-exhaustion event by Scheduler.trigger_retry_cap_exhausted.
    retry_cap_exhausted = 'retry_cap_exhausted'

    # Reserve-now lifecycle.  reserve_now_armed: the flag went False→True.
    # reserve_now_consumed: parks were newly installed for an armed row.  The
    # flag stays set until the reservation ends (task 15761), so one arming can
    # report it more than once, as on the reinstall after a restart.
    #
    # BREAKING RENAME (task 1230, commits 4d45eecd9b / deb8f426ab):
    # reserve_now_consumed replaced the former reserve-now short-circuit form
    # of reservation_installed (which used data.reason == 'reserve_now').
    # The two reservation events are discriminated by EVENT NAME, not a
    # 'reason' field:
    #   threshold-based install  → reservation_installed
    #                               data: {modules, skip_count, priority}
    #                               no 'reason' key — UNCHANGED by task 1230
    #   reserve-now short-circuit → reserve_now_consumed
    #                               data: {modules, priority}
    # Audit (task 1333): exhaustive repo search found ZERO in-repo consumers
    # that ever filtered reservation_installed by data.reason == 'reserve_now'.
    # Downstream consumers outside this repo must migrate; see CHANGELOG.md.
    # reserve_now_refused (task 6518): producer
    # scheduler.py::Scheduler._phase_reserve_now, when the owner fails the
    # park-hold predicate; the flag is cleared and nothing installs.  Data
    # {reason}, in the owner-state reservation_expired vocabulary documented
    # on scheduler.py::Scheduler._park_hold_refusal.
    reserve_now_armed = 'reserve_now_armed'
    reserve_now_consumed = 'reserve_now_consumed'
    reserve_now_refused = 'reserve_now_refused'

    # Worktree hygiene (Fix B/C) — emitted when an orphaned or identity-
    # mismatched worktree is relocated to the sibling ``-orphaned`` base
    # (quarantine, WIP preserved) or removed (reap, provably-empty/clean).
    worktree_quarantined = 'worktree_quarantined'
    worktree_reaped = 'worktree_reaped'

    # Atomic train lifecycle (PRD 13.7)
    train_started = 'train_started'
    train_member_deferred = 'train_member_deferred'
    # data: shared/src/shared/train_merged.py::TrainMerged
    train_merged = 'train_merged'
    train_derailed = 'train_derailed'
    # Retroactive coalescing pass (γ/1719): waiting singles merged into one train.
    # data keys: train_id, absorbed_request_ids, member_task_ids, tip_task_id,
    # ejected (stacking-conflict ejects), size.
    train_coalesced = 'train_coalesced'

    # Service lifecycle — emitted when the post-merge staleness hook triggers
    # a restart of a backing service (e.g. fused-memory.service after a merge
    # whose landed diff touched fused-memory/src/).
    service_restart = 'service_restart'

    # Restart drain (task 5371) — one per honoured drain request, emitted by
    # orchestrator/src/orchestrator/fleet_drain.py::DrainEventTracker via the
    # harness. data keys: unit, requested_ts, sweep_pid, waited_secs, outcome
    # ('drained' | 'verifies_killed' | 'abandoned'), refused (the refusal that
    # abandoned it, else null), merge_verifies_awaited, merge_verifies_killed
    # (each a list of {task_id, host, kind, started_ts, deadline_ts}).
    fleet_drain = 'fleet_drain'

    # Cross-project external-dep gate held — telemetry, not an escalation
    # (which would be premature for a legitimately-slow upstream).  Emitted
    # once a pending task's external deps have held dispatch for ``threshold``
    # consecutive ticks, when the cause differs from the last one emitted, and
    # otherwise at a fixed time interval while the hold lasts
    # (orchestrator/src/orchestrator/scheduler.py::Scheduler._note_external_hold).
    # ``ticks`` counts consecutive held ticks under ``cause``.
    # cause values: 'resolver_degraded' (MCP resolver returned an unusable
    #   result) or 'deps_live' (deps returned a live non-done status).
    # data keys: {cause, ticks, detail}.
    external_dep_gate_held = 'external_dep_gate_held'

    # Delivered-check dep-gate held — emitted when a pending task's done/
    # cancelled local dep carries metadata.delivered_checks and its
    # per-(dep_task_id, main_sha) cache entry is NOT True (either the check
    # ran-and-FAILED, or it is absent — errored/over-budget/not-yet-run).
    # Unlike external_dep_gate_held, this fires on EVERY held tick (no
    # threshold gate) — task 2580 (delta) has no grace_cycles config yet;
    # task 2583 (epsilon) layers threshold-gated escalation on top with its
    # own counter. Pure dashboard visibility (capability-delivered-checks
    # PRD, plans/capability-delivered-checks-prd.md, task delta).
    # data keys: {ticks, detail}.
    #   detail: dict naming the failed check (name/dep_id/main_sha/kind) or
    #           None when _note_delivered_hold was called without one.
    delivered_check_gate_held = 'delivered_check_gate_held'

    # Dispatch-admission gate deferred a HEAVY (normal-kind) candidate this
    # tick because host PSI pressure is saturated (config.psi_admission) and
    # this orchestrator's own in-flight count (len(Scheduler._dispatched)) is
    # at/above the configured floor (task 2328, DA3 of
    # docs/prds/dispatch-admission-load-cap.md).  Deterministic-kind
    # candidates are exempt (DA-D4) and never produce this event.  Emitted at
    # most once per ``acquire_next`` tick — on the FIRST heavy candidate
    # skipped, across both the pinned and scored dispatch loops.
    # data keys: {metric, in_flight, floor, sample}
    #   metric:    the tripping PsiAdmissionConfig threshold field name, ranked
    #              by shared/src/shared/psi.py::PsiSample.tripping_metric (rank
    #              owned by plans/load-throttle-harmonisation-prd.md D10)
    #   in_flight: len(Scheduler._dispatched) at decision time (int)
    #   floor:     config.psi_admission.min_inflight_floor (int)
    #   sample:    dataclasses.asdict(PsiSample) — every reading, every
    #              per-component read_ok, and own_cgroup
    # Rows written before task 3590 carry `value` (the metric's reading)
    # instead of `sample`.
    dispatch_deferred = 'dispatch_deferred'

    # The allowance reserve held back dispatch this tick (task 10431,
    # plans/allowance-reserve-by-account-prd.md §6.4): every task that passed
    # every eligibility gate but whose agent calls the gate would refuse now,
    # because the only open account is the reserve in its protected window.
    # A held task the landed consults gate is driven to done instead, and is
    # not counted.  Emitted at most once per ``acquire_next`` tick, and only when
    # the tick held at least one task; scheduler-scoped, so task_id is None.
    # data keys: {held, tiers, task_ids, release_at}
    #   held:       the number of distinct tasks held (int)
    #   tiers:      {tier: count} of the held tasks' reserve tiers
    #   task_ids:   the held task ids, sorted
    #   release_at: ISO instant of the earliest release among the holds
    dispatch_reserve_hold = 'dispatch_reserve_hold'

    # The run loop waited for a general run slot while agent calls waited on
    # the allowance reserve, each holding its task's slot (task 10431,
    # reserve_slot_wait.py).  Emitted once per wait, when the first tick with a
    # general slot free ends it, and only for a wait of more than a minute in
    # which at least one call was seen waiting on the reserve.  task_id is the
    # task that tick picked, or None.
    # data keys: {waited_secs, reserve_waiters, slots, tier, outcome}
    #   waited_secs:     how long no general slot was free (int seconds)
    #   reserve_waiters: the most calls seen waiting on the reserve meanwhile
    #   slots:           config.max_concurrent_tasks
    #   tier:            the picked task's reserve tier, or None
    #   outcome:         started | put_back | nothing_picked
    reserve_slot_wait = 'reserve_slot_wait'

    # The run loop opened its slot pools (run_slots.py).  Emitted once per
    # process, so a dry run, or a start that fails before the loop, writes
    # none.  Read by scripts/allowance_reserve_report.py.  task_id is None.
    # data keys: {slots}
    #   slots: the general pool's size, config.max_concurrent_tasks, which
    #          changes only at a restart
    run_slots_opened = 'run_slots_opened'

    # Per-tick latency breakdown for Scheduler.acquire_next, emitted once at
    # the END of every tick (including the ones that dispatch nothing) from a
    # `finally`, so a tick that short-circuits out of the phase loop is
    # measured too.  Scheduler-scoped: task_id is the dispatched task when the
    # tick produced an assignment, else None (same shape as
    # park_eviction_deferred_fm_unavailable).
    #
    # EXISTS BECAUSE THE TICK WAS PREVIOUSLY UNINSTRUMENTED.  There was no
    # perf_counter anywhere in scheduler.py or harness.py and no duration event
    # of any kind, so a regression that took the tick from seconds to ~14
    # MINUTES — one uncached full-history `git log` per candidate in the
    # already-landed gate — ran unnoticed for months and was only ever found by
    # reconstructing a clock from an unrelated WARNING's cadence.  Dispatch
    # rate is the orchestrator's headline throughput constraint; it should not
    # be inferred from log archaeology.
    #
    # duration_ms is carried INSIDE data, not as the emit() column kwarg,
    # because orchestrator/tests/_recording_event_store.py retains only
    # (event_type, {task_id, data}) — a column-only duration is invisible to
    # every existing test double.  verify_runner.py's merge_verify event sets
    # the same precedent.
    # data keys: {duration_ms, phases, terminal_phase, candidates}
    #   duration_ms:    whole-tick wall time in ms (int)
    #   phases:         {phase_label: ms} for each phase that ran (dict);
    #                   a short-circuiting tick lists only the phases reached
    #   terminal_phase: label of the phase that ended the tick, or None when
    #                   the loop ran to completion without dispatching
    #   candidates:     len(ctx.candidates) at the end of the tick, or None if
    #                   the tick ended before candidates were built
    scheduler_tick = 'scheduler_tick'

    # Paired (rebase → immediately-following verify) cost record.
    # Emitted once per real rebase (not short-circuit) in _verify_debugfix_loop.
    # Data payload: {
    #   old_base: str,           # SHA before rebase
    #   new_base: str,           # SHA after rebase (current main)
    #   distance_commits: int,   # git rev-list --count old_base..new_base (-1 = unknown)
    #   files_changed_on_main: int,  # len(changed_files) from the rebase return
    #   next_verify_wall_secs: float,  # VerifyResult.duration_secs of the following verify
    #   verify_scope: {          # context for cost normalisation
    #     n_task_files: int,
    #     n_modules: int,
    #     workspace: bool,       # True when self._train is not None
    #   },
    #   cohort: str,             # 'continuous' | 'post-unblock' | 'big-jump' | 'unknown'
    # }
    rebase_verify_cost = 'rebase_verify_cost'

    # Emitted by the post-amendment WIP guard (TaskWorkflow._commit_amendment_wip,
    # task 2760) when it rescues UNCOMMITTED amendment work by auto-committing it
    # as `wip: amendment round N` before the loop re-enters VERIFY/REVIEW — those
    # phases (and the merge queue) see only committed branch state, so a reviewed,
    # verified amendment can never silently fail to land.  Phase 'review'.
    # data keys: {amendment_round:int, recovery:'auto_commit', wip_sha:str|None}
    amendment_uncommitted_recovered = 'amendment_uncommitted_recovered'

    # OS-sandbox worktree containment (plans/os-sandbox-worktree-containment-prd.md
    # task β2, §Goal 3 / INV-2). Gives operators (and γ1's soak predicate) a
    # mechanical, per-invocation record of whether OS containment was active for
    # each sandboxed dispatch: every sandboxed invocation emits exactly one of
    # these two — a real/none-escape wrap emits sandbox_applied, a fail-closed
    # refusal emits sandbox_unavailable.
    #
    # sandbox_unavailable — emitted in TaskWorkflow._guard_sandbox's
    #   except-SandboxUnavailable branch on the β1 fail-closed refusal, ONCE PER
    #   REFUSAL (deliberately NOT deduped — unlike the accompanying blocking
    #   escalation, which stays deduped per backend-state change, INV-4). The
    #   event store is the per-invocation structured record γ1 queries ("0
    #   sandbox-attributed blocks" must see EACH refusal), so suppressing repeat
    #   events would blind the soak predicate. role/task_id are first-class
    #   columns. Payload: {backend} — the configured backend that failed to
    #   resolve (SandboxUnavailable.backend_state).
    sandbox_unavailable = 'sandbox_unavailable'
    # sandbox_applied — emitted once per sandboxed invocation by
    #   TaskWorkflow._invoke on the NON-refusing guard path: a real backend
    #   (landlock/bwrap) OR the explicit ``backend=none`` operator escape hatch
    #   (still emitted — data.backend lets γ1 distinguish deliberately-
    #   unsandboxed from real containment without a third event type).
    #   role/task_id are first-class columns. Payload:
    #   {backend, digest[, docs_main_paths]} —
    #   ``digest`` is WriteSet.digest(), the STABLE sha256 of the resolved
    #   writable set so an operator can diff exactly what a given invocation
    #   could touch (INV-2 structured facts). ``docs_main_paths`` is present
    #   only when the docs-only project_root grant fired. Consumed by γ1's
    #   soak predicate.
    sandbox_applied = 'sandbox_applied'

    # Recovery-decision emission (PRD plans/task-escalation-state-graph-prd.md
    # D5; spec docs/task-escalation-state-spec.md S6/E12; task beta 3535).  The
    # canonical WHY lives in orchestrator/src/orchestrator/recovery_emission.py
    # (module docstring) — every other site carries a pointer, never a copy.
    #
    # Both members share ONE payload key vocabulary:
    #   {task_id, site, shape, reason, escalation_ids, ages_secs, measured_at,
    #    store_unavailable, streak}
    #   site           — a RecoverySite member naming WHICH veto/LEAVE site
    #                    spoke (the deterministic-recon pair deliberately use
    #                    two distinct labels so their duplication is countable).
    #   shape          — the pipe-joined 5-tuple task_ground_truth._shape keys
    #                    the _RECOVERY table on, rendered by render_shape.
    #   reason         — the closed LeaveReason vocabulary: escalation_pinned,
    #                    escalation_store_unavailable, unmapped_shape,
    #                    live_claimant, deploy_phase_in_flight,
    #                    provenance_arbitration.
    #   escalation_ids — the open records that held it, bucketed by
    #                    escalation.pins.classify_pins
    #                    ({dead_l0, queue_handoff, non_pinning}).
    #   ages_secs      — {escalation_id: seconds}, a MAPPING (join by id, never
    #                    by position); an unparseable timestamp maps to null
    #                    rather than dropping the id.
    # task_id is ALSO a first-class column, so these rows stay joinable against
    # task_completed / escalation_created.
    #
    # The discriminator between the two:
    #   recovery_vetoed — an open escalation actively vetoed a recovery /
    #     redispatch / done-flip / dispatch that would OTHERWISE have been
    #     taken.  Something was held back, and the payload names by what:
    #     reason escalation_pinned, or provenance_arbitration for the
    #     already-landed gate's contested-task withhold.
    #   recovery_left   — a LEAVE fall-through for a NON-veto reason: an
    #     unmapped shape, an in-flight deploy phase, or escalation_store_
    #     unavailable.  Nothing was held back by a record; the site simply had
    #     no mapped action (or could not read the store to find out).
    #
    # Read these as STATE, not as a rate.  Emission is signature-transition-
    # gated (new-or-changed (site, task_id) veto signature, plus exactly once at
    # the streak threshold crossing) rather than one row per observation,
    # because two of the sites run per dispatch TICK and unconditional emission
    # would storm the store (INV-4).  Per-sweep cadence is carried by the
    # reconcile sweep's always-logged summary line instead.  The ABSENCE of
    # these rows for a stranded task is therefore meaningful: nothing held it.
    recovery_vetoed = 'recovery_vetoed'
    recovery_left = 'recovery_left'
    # strand_converted — one row per convert-to-blocked the stranded-task sweep
    # actually applied (task 6476).  Payload:
    # orchestrator/src/orchestrator/strand_conversion.py::strand_converted_payload.
    # An ACTION, not a hold, so not signature-gated: one row per conversion.
    # task_id is ALSO a first-class column.
    strand_converted = 'strand_converted'

    # A validate_landing_evidence reject at one of the two call sites that
    # file no escalation (the already-landed gate's ancestry arm, the reconcile
    # sweep's MARK_DONE arm).  data = the verdict probe verbatim plus
    # site/task_status; transition-gated per (site, task_id).  Canonical WHY:
    # orchestrator/src/orchestrator/landing_reject_emission.py (module docstring).
    landing_evidence_rejected = 'landing_evidence_rejected'

    # workflow_exit_contract — one row per run() exit whose contract verdict is
    # a violation or store-unavailable (spec docs/task-escalation-state-spec.md
    # §5/E11; task theta 3542).  The canonical WHY lives in
    # orchestrator/src/orchestrator/exit_contract.py (module docstring).
    # Payload vocabulary:
    #   {verdict, mode, check, outcome, status, report_phase, machine_state,
    #    failed_write, escalation_id}
    #   verdict       — 'violation' | 'store_unavailable'.
    #   mode          — 'log' | 'enforce' (workflow_exit_contract_enforce).
    #   check         — 'phase' | 'outcome_status' for a violation, else null.
    #   failed_write  — {target_status, error} for store_unavailable, else null.
    #   escalation_id — the L1 an enforce-mode violation filed; null when
    #                   deduped against an open one, or in log mode.
    # task_id is ALSO a first-class column.  Task mu's soak counts
    # verdict='violation' rows with mode='log' before flipping enforce on.
    workflow_exit_contract = 'workflow_exit_contract'

    # A wedged terminal cleanup (task 6660).
    # workflow_cleanup_abandoned — run()'s CancellationScope cut off on_terminal
    #   entries that were still running past their grace after a hard-cancel;
    #   the slot was still released.  Payload {entries}: the entry names, in
    #   order.
    # workflow_slot_force_released — the terminal-status watcher released the
    #   slot and module locks of a workflow that never ended after its
    #   hard-cancel (the row was already done/cancelled).  Payload
    #   {status, polls, modules}: the terminal status, the watcher's poll count
    #   and the modules held at release.  A workflow_slot_wedged L1 goes with it.
    # task_id is ALSO a first-class column on both.
    workflow_cleanup_abandoned = 'workflow_cleanup_abandoned'
    workflow_slot_force_released = 'workflow_slot_force_released'
    # workflow_evicted — harness.py::Harness.evict_workflow (task 5153)
    #   released and re-pended a live in-progress workflow without a restart:
    #   the idle-workflow reaper or the operator's evict_workflow tool.  Payload
    #   {cause, target, cleared_by, modules, culprit, idle_secs, reason}: the
    #   EvictionCause, the status written, the stage that cleared the slot, the
    #   modules held, the await that held it, the measured silence (None for an
    #   operator) and the operator's reason (None for the reaper).  `cause`
    #   (EvictionCause: idle_eviction or operator_eviction) is the field that
    #   tells the idle-workflow reaper from the operator tool.
    workflow_evicted = 'workflow_evicted'

    # Task-verify admission gate (task 5628; plans/verify-admission-fifo-prd.md).
    # Every payload carries `order`, so before/after a policy flip is read from
    # the rows themselves, never from dates. Wall-clock ISO times only.
    #
    # verify_admission_plan — one row per gated verify plan
    #   (verify.py::run_scoped_verification / run_full_verification) that
    #   returned with an admitted leg, or that raised while admission was on;
    #   a cancelled plan emits none. task_id and role are also first-class
    #   columns; phase 'verify'. Payload:
    #   {plan_id, task_id, role,
    #    outcome,           # 'returned' | 'raised'; a raised plan's legs never came back: []
    #    order,             # the legs' common order; null if a reload changed it mid-plan, or no legs
    #    plan_arrival_at, completed_at,
    #    priority_at_arrival,  # {tier, base_tier, pinned, age_secs, age_from} read when the plan
    #                          # began; null for a plan with no priority lookup or no task (task 8261)
    #    legs: [verify_admission_record.py::AdmissionLeg.to_dict()]}
    verify_admission_plan = 'verify_admission_plan'
    # verify_command_resources — one row per verify command run
    #   (plans/per-consumer-resource-recording-prd.md C4, D8; task 10459), emitted
    #   by the DISPATCHING orchestrator: for a local run when its scoped or full
    #   verify returns (verify.py::_recorded_verify); for a remote run when
    #   RemoteRunner parses its verdict, no-verdict included. task_id and role are
    #   also first-class columns (role is the record's); phase 'verify'. About
    #   4,000 rows a day (projection). Payload:
    #   {runner,      # 'local', or the remote runner's name
    #    task_id,     # the dispatcher's; null for a verify with none
    #    merge_sha,   # the commit a remote merge verify ran; else null
    #    request_id,  # the remote dispatch's; null for a local run
    #    record}      # verify_command_resources.py::CommandResources.to_dict(), verbatim
    verify_command_resources = 'verify_command_resources'
    # verify_admission_heartbeat — from the harness watch
    #   (verify_admission_watch.py::AdmissionWatch), once per tick and only
    #   while any waiter is queued. Payload:
    #   {depth, oldest_wait_secs, oldest: {task_id, module, role, plan_id},
    #    holders: [{task_id, module, role, held_secs}], order}
    verify_admission_heartbeat = 'verify_admission_heartbeat'
    # verify_admission_wait_aged — from the same watch, when the oldest waiter
    #   past the alarm age first appears, and again only when that waiter's
    #   identity changes: one fact per change, never one per waiter per tick
    #   (INV-4). Age surfacing only; nothing times out. Payload:
    #   {waiter: {task_id, module, role, plan_id, wait_secs}, aged_count, alarm_secs}
    verify_admission_wait_aged = 'verify_admission_wait_aged'
    # predicate_rearmed / predicate_recheck_stalled — from DeterministicRunner
    #   when a declared predicate exits 75 ("not yet") and re-arms, or reaches
    #   deterministic.predicate_recheck_stall_cap and files milestone_check_stalled
    #   (plans/completion-driven-triggers-prd.md C1). Payload:
    #   {rc, consecutive, stall_cap, recheck_secs, next_check_at, verdict}
    predicate_rearmed = 'predicate_rearmed'
    predicate_recheck_stalled = 'predicate_recheck_stalled'

    # Shadow eval (plans/live-shadow-eval-prd.md C2). task_id is the PRODUCTION
    # task the cell shadows; shadow_cell_skipped's data.reason is a
    # ShadowSkipReason value. The payloads are owned by the coordinator (ε1).
    # shadow_cell_settled marks a cell whose settled_at was written (settled |
    # expired); shadow_cell_ended marks one that ended without it (failed | cap_excluded).
    shadow_cell_opened = 'shadow_cell_opened'
    shadow_cell_skipped = 'shadow_cell_skipped'
    shadow_cell_settled = 'shadow_cell_settled'
    shadow_cell_ended = 'shadow_cell_ended'
    # shadow_storm_resumed — one row per storm pause lifted. task_id null.
    #   Producer: orchestrator/src/orchestrator/shadow_eval.py::ShadowCoordinator.resume.
    #   Payload: {lifted_by, escalation_id, cause, detail, paused_at, resumed_at}
    shadow_storm_resumed = 'shadow_storm_resumed'

    # startup_step_failed — one row per startup step whose outcome is not ok
    #   (plans/startup-hardening-prd.md §3.1). Producer:
    #   orchestrator/src/orchestrator/startup_steps.py::run_startup_step. Payload:
    #   {step, status ('failed'|'partial'), exception_type, message,
    #    failed_entries: [{entry, exception_type, message}]}
    startup_step_failed = 'startup_step_failed'

    # The defect-test contract (plans/defect-tests-prd.md).
    # defect_plan_check — every plan check (leaf ε); data:
    #   orchestrator/src/orchestrator/defect_tests.py::PlanCheckRecord.event_data.
    defect_plan_check = 'defect_plan_check'
    # defect_proof — a declared defect's proof run (leaf ζ2).
    defect_proof = 'defect_proof'
    # defect_keep_check — the keep-ratchet over proven defect tests (leaf η).
    defect_keep_check = 'defect_keep_check'

    # Starts on queued work (plans/start-on-queued-work-prd.md 5.4, 5.5).
    # early_start_paused — starts on queued work paused after faults in a row,
    # across tasks.  Payload: {streak: int, threshold: int, reasons: [str]},
    # each reason one abandoned start's refusal, oldest first.
    early_start_paused = 'early_start_paused'
    # early_start_dispatched — a task's branch was started on a base built
    # from main and queued work.  Payload: {base: sha, main: sha,
    # edges: [{task_id, kind, tip}]}, edges in merge order; written by
    # orchestrator/src/orchestrator/queued_work_launch.py::QueuedWorkStart.event_data.
    early_start_dispatched = 'early_start_dispatched'
    # early_start_base_refused — a start on queued work was abandoned before
    # its first agent ran.  Payload: {reason: str, tips: [{task_id, kind,
    # tip}], detail: str}; reason is a
    # orchestrator/src/orchestrator/queued_work_launch.py::LaunchRefusal value.
    early_start_base_refused = 'early_start_base_refused'
    # The settle at merge entry (plans/start-on-queued-work-prd.md 5.6),
    # written by orchestrator/src/orchestrator/queued_work_settle.py.
    # early_start_waiting — a task first sealed while waiting at merge entry
    # for every attempt it is built on to land.  Payload: {attempts:
    # [{task_id, serial, kind, tip}]}, the live attempts it waits on.
    early_start_waiting = 'early_start_waiting'
    # early_start_settled — a task's own work was moved onto main and its
    # stack-base record dropped: its own commits replayed, or, for a branch
    # that merged main, its resolved tree carried onto that main as one
    # commit (task 14699).  Payload: {edges: [{task_id, kind, outcome}],
    # restacks: int, waited_secs: float, conflict_resolved: bool,
    # verify_rerun: bool, own_work: 'replayed' | 'carried', carried_from:
    # sha | None}; outcome is landed_as_built_on, landed_changed or cut, and
    # carried_from is the original tip a carry preserved.
    early_start_settled = 'early_start_settled'
    # early_start_returned — a dependency a task was built on dropped out, so
    # the task returns to pending with its branch and record (an uncounted
    # requeue).  Payload: {dependency: task_id, tip: sha}.
    early_start_returned = 'early_start_returned'
    # A task whose own commits conflict when replayed onto main alone is
    # offered only ordinary starts (plans/start-on-queued-work-prd.md 5.4),
    # written by orchestrator/src/orchestrator/queued_work_main_conflicts.py.
    # early_start_main_conflict — a replay_conflicts refusal was confirmed on
    # main alone.  Payload: {tip: sha, record_base: sha | None, upstream: sha,
    # main: sha, commit: sha, paths: [str], retry_at: float, recorded: bool};
    # commit is the first own commit that conflicts, retry_at the epoch second
    # the suppression lapses, and recorded whether its git-ref ledger record
    # was written: one that was not is kept in memory only and lost at a
    # restart.
    early_start_main_conflict = 'early_start_main_conflict'
    # early_start_main_conflict_lifted — that suppression ended.  Payload:
    # {reason: 'resolved' | 'branch_gone' | 'window_elapsed', tip: sha,
    # main: sha}, the tip and main of the verdict lifted.
    early_start_main_conflict_lifted = 'early_start_main_conflict_lifted'

    # Follow-up riders (plans/followup-riders-prd.md §4.5). Producer of all but the last:
    # orchestrator/src/orchestrator/workflow.py::TaskWorkflow._offer_riders and its pass,
    # phase 'plan', at a pipeline host's plan boundary.
    # rider_offered — one held task offered to the host and recorded on its
    # rider_ledger.  Payload: {host: int, rider: int, rank: int (1-based),
    # relation: 'sibling' | 'child' | 'none', mode: 'observe' | 'shadow' | 'offer'}.
    rider_offered = 'rider_offered'
    # rider_offers_skipped — the offer step failed for this host, which recorded
    # no offers; reason names the failed step (pool read, selection, ledger
    # write). A host that simply had no fitting rider, or that may not host,
    # emits nothing, so these rows are not the count of hosts offered nothing.
    # Payload: {host: int, reason, error: str}; reason is an
    # orchestrator/src/orchestrator/riders.py::SkipReason value.
    rider_offers_skipped = 'rider_offers_skipped'
    # rider_pass — one architect pass answered a host's offers. mode is the mode
    # the pass ran in, so a shadow host outside the sample emits none.  Payload:
    # {mode: 'shadow' | 'offer', host: int, offers: int, accepted: int,
    # declined: int, cost_usd: float, duration_ms: int, turns: int}; the counts
    # are the final verdicts, and the last three are 0 when the run raised.
    rider_pass = 'rider_pass'
    # rider_pass_failed — the pass was discarded and the host's plan stands as
    # it was; every offer of it is declined pass_invalid.  Payload:
    # {host: int, reason}; reason is an
    # orchestrator/src/orchestrator/plan_riders.py::RiderPassFault value.
    rider_pass_failed = 'rider_pass_failed'
    # rider_verdict — the one final answer to one offer of a pass.  Payload:
    # {mode, host: int, rider: int, verdict: 'accept' | 'decline', reason: ''
    # on an accept else a shared/src/shared/rider_ledger.py::RiderDecline value,
    # authority: 'architect' | 'harness'}.
    rider_verdict = 'rider_verdict'
    # rider_carried — the store made the host carry an accepted rider (offer
    # mode only).  Payload: {host: int, rider: int}.
    rider_carried = 'rider_carried'
    # rider_released — the store let go of a carried rider that the host's plan
    # will not deliver. Producer: TaskWorkflow._reconcile_rider_carry, under the
    # phase it ran in. It covers only the releases the workflow decides;
    # fused-memory journals every release, the store's own and an operator's
    # too, and counts each on the rider's rider_ledger.  Payload: {host: int,
    # rider: int, reason}; reason is a
    # shared/src/shared/rider_ledger.py::RiderReleaseReason value.
    rider_released = 'rider_released'


IDEMPOTENT_EVENT_TYPES: frozenset[EventType] = frozenset({
    EventType.task_pinned,
    EventType.task_unpinned,
    EventType.pin_queue_reordered,
    EventType.pin_owner_changed,
    EventType.pin_journal_checkpoint,
    EventType.pin_dispatch_cohort,
})
"""The event types written only through EventStore.emit_idempotent, deduplicated by data.mutation_id."""


@dataclass(frozen=True)
class IdempotentEvent:
    """One row for orchestrator/src/orchestrator/event_store.py::EventStore.emit_idempotent.

    The timestamp is the instant the event describes, stamped on the row as
    written; data must carry a non-blank ``mutation_id``, the dedup key.
    """

    event_type: EventType
    timestamp: datetime
    task_id: str | None
    data: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.event_type not in IDEMPOTENT_EVENT_TYPES:
            raise ValueError(
                f'IdempotentEvent: event type {self.event_type!r} is not one of '
                f'IDEMPOTENT_EVENT_TYPES'
            )
        mutation_id = self.data.get('mutation_id')
        if not isinstance(mutation_id, str) or not mutation_id.strip():
            raise ValueError(
                f'IdempotentEvent: data.mutation_id must be a non-blank string; '
                f'got {mutation_id!r}'
            )
        if self.timestamp.tzinfo is None:
            raise ValueError(
                f'IdempotentEvent: timestamp must be timezone-aware; got naive '
                f'{self.timestamp.isoformat()}'
            )
