"""The run-event and merge-outcome vocabularies were moved into shared, not changed.

Task 9766 moved ``EventType`` out of orchestrator/src/orchestrator/event_store.py
into shared/src/shared/run_events.py, and ``OutcomeKind`` with its non-terminal
set out of orchestrator/src/orchestrator/merge_lane/types.py into
shared/src/shared/merge_outcomes.py. The snapshots below were taken from the
definitions before the move. Each recorded member must still exist with the same
name and value; members added later are allowed, so a task that adds one only
edits the source file. The non-terminal set changes only by a deliberate
decision, so it is pinned exactly, together with the ``is_terminal`` split it
drives. shared tests may not import orchestrator, so the check that the
orchestrator binds these same objects lives in
orchestrator/tests/test_shared_run_vocabulary.py.
"""

from __future__ import annotations

from shared.merge_outcomes import NON_TERMINAL_OUTCOMES, OutcomeKind
from shared.run_events import EventType

# Recorded at main a4a96f5a3e, before task 9766 moved the enum.
_EVENT_TYPES_BEFORE_THE_MOVE: frozenset[str] = frozenset({
    'age_anchor_reset',
    'amendment_uncommitted_recovered',
    'architect_desync_merge',
    'auto_eval_dispatched',
    'auto_eval_skipped',
    'cap_hit',
    'cold_build_fallback',
    'config_reload',
    'declared_scope_outcome',
    'defect_keep_check',
    'defect_plan_check',
    'defect_proof',
    'delivered_check_gate_held',
    'deployed_sha_indeterminate',
    'dispatch_base_conflict',
    'dispatch_deferred',
    'dispatch_reserve_hold',
    'done_step_integrity_refused',
    'drift_check_diverged',
    'drift_check_fixed_since',
    'drift_check_flaked',
    'drift_check_no_result',
    'drift_check_owed',
    'drift_check_sampled',
    'early_start_base_refused',
    'early_start_dispatched',
    'early_start_paused',
    'escalation_created',
    'escalation_resolved',
    'escalation_rulings_briefed',
    'external_dep_gate_held',
    'flake_debt_resolution_pass',
    'fleet_drain',
    'info_l0_dispositioned',
    'invocation_end',
    'landed_scope_diff',
    'landing_evidence_rejected',
    'lock_acquired',
    'lock_released',
    'merge_attempt',
    'merge_batch_state',
    'merge_batch_state_checkpoint',
    'merge_batch_state_rebuild',
    'merge_blocked',
    'merge_coalesced',
    'merge_dequeued',
    'merge_docs_lane_returned',
    'merge_finalized',
    'merge_flake_suppressed',
    'merge_gate_resolution',
    'merge_heartbeat',
    'merge_observation',
    'merge_queued',
    'merge_reverify_gate',
    'merge_scan',
    'merge_screen',
    'merge_serial_lane_breached',
    'merge_verify',
    'merge_verify_cancelled',
    'merge_verify_progress_abort',
    'park_backfill_granted',
    'park_backfill_overstay',
    'park_eviction_deferred_fm_unavailable',
    'park_refused',
    'phase_enter',
    'phase_exit',
    'phase_skipped',
    'pin_blocked',
    'pin_queue_reordered',
    'plan_revalidated',
    'plan_salvaged',
    'plan_text_drift',
    'predicate_rearmed',
    'predicate_recheck_stalled',
    'priority_override_cleared',
    'priority_override_set',
    'rebase_verify_cost',
    'recovered_merge_hold_incomplete',
    'recovery_left',
    'recovery_vetoed',
    'repend_while_paused',
    'reservation_evicted',
    'reservation_expired',
    'reservation_force_evict_refused',
    'reservation_force_evicted',
    'reservation_install_blocked',
    'reservation_installed',
    'reservation_restored',
    'reservation_shadowed',
    'reservation_used',
    'reserve_now_armed',
    'reserve_now_consumed',
    'reserve_now_refused',
    'reserve_slot_wait',
    'retry_cap_exhausted',
    'review_completed',
    'routing_decision',
    'runner_stale',
    'runner_synced',
    'sandbox_applied',
    'sandbox_unavailable',
    'scheduler_pause_restored',
    'scheduler_paused',
    'scheduler_resumed',
    'scheduler_tick',
    'scheduler_tier_cap_idle',
    'scope_drift',
    'scoring_anchor_coverage_low',
    'service_restart',
    'session_config_dir_ambiguous',
    'session_resume',
    'session_resume_capped',
    'session_resume_failed',
    'session_resume_fallback',
    'set_to_plan',
    'shadow_cell_ended',
    'shadow_cell_opened',
    'shadow_cell_settled',
    'shadow_cell_skipped',
    'sidecar_reap_summary',
    'sidecar_reaped',
    'speculative_discard',
    'speculative_merge',
    'stale_l0_strand_dismissed',
    'startup_step_failed',
    'starvation_detected',
    'strand_converted',
    'task_completed',
    'task_pinned',
    'task_rejoined_merge',
    'task_skipped',
    'task_started',
    'task_unpinned',
    'task_verify_green_after_red',
    'task_verify_red',
    'train_coalesced',
    'train_derailed',
    'train_formed',
    'train_member_deferred',
    'train_merged',
    'train_started',
    'trivial_pass_escalated',
    'verdict_parity_ok',
    'verdict_voided',
    'verify_admission_heartbeat',
    'verify_admission_plan',
    'verify_admission_wait_aged',
    'verify_cross_check_inconclusive',
    'verify_cross_check_mismatch',
    'verify_env_divergence',
    'verify_env_parity_ok',
    'verify_host_recovered',
    'verify_host_skew',
    'verify_host_unreachable',
    'waste_detected',
    'workflow_cleanup_abandoned',
    'workflow_exit_contract',
    'workflow_progress_stalled',
    'workflow_slot_force_released',
    'workflow_verify',
    'worktree_quarantined',
    'worktree_reaped',
    'zero_progress_requeue',
    'zero_progress_requeue_recovered',
})


# Recorded at main a4a96f5a3e, before task 9766 moved the enum and its non-terminal set.
_OUTCOME_KINDS_BEFORE_THE_MOVE: frozenset[str] = frozenset({
    'abandoned_verify_timeouts',
    'advance_failed',
    'already_merged',
    'cas_exhausted',
    'cas_retry',
    'conflict',
    'degenerate_branch',
    'done',
    'dropped_plan_targets',
    'gate_retry',
    'main_health_red',
    'merge_failed',
    'plan_files_already_landed',
    'plan_files_cross_repo',
    'plan_files_narrowed',
    'plan_files_not_touched',
    'plan_files_unmeasured',
    'post_merge_equivalence_failed',
    'post_merge_generation_chained',
    'post_merge_pyright_broken',
    'screen_failed',
    'train_incomplete',
    'train_partial_flip',
    'train_rebase_conflict',
    'unknown_branch',
    'verify_failed',
})
_NON_TERMINAL_BEFORE_THE_MOVE: frozenset[str] = frozenset({
    'cas_retry',
    'gate_retry',
    'plan_files_narrowed',
    'post_merge_generation_chained',
})


def test_every_event_type_recorded_before_the_move_is_unchanged() -> None:
    missing = sorted(v for v in _EVENT_TYPES_BEFORE_THE_MOVE if v not in EventType.__members__)
    revalued = sorted(
        f'{v} -> {EventType[v].value}'
        for v in _EVENT_TYPES_BEFORE_THE_MOVE
        if v in EventType.__members__ and EventType[v].value != v
    )
    assert not missing and not revalued, (
        f'EventType members missing since the move: {missing}; re-valued: {revalued}'
    )


def test_event_type_names_equal_values() -> None:
    mismatched = sorted(f'{m.name}={m.value}' for m in EventType if m.name != m.value)
    assert not mismatched, f'EventType members whose name is not their value: {mismatched}'


def test_every_outcome_kind_recorded_before_the_move_is_unchanged() -> None:
    missing = sorted(v for v in _OUTCOME_KINDS_BEFORE_THE_MOVE if v not in OutcomeKind.__members__)
    revalued = sorted(
        f'{v} -> {OutcomeKind[v].value}'
        for v in _OUTCOME_KINDS_BEFORE_THE_MOVE
        if v in OutcomeKind.__members__ and OutcomeKind[v].value != v
    )
    assert not missing and not revalued, (
        f'OutcomeKind members missing since the move: {missing}; re-valued: {revalued}'
    )


def test_non_terminal_outcomes_unchanged_by_the_move() -> None:
    recorded = {OutcomeKind(v) for v in _NON_TERMINAL_BEFORE_THE_MOVE}
    assert recorded == NON_TERMINAL_OUTCOMES


def test_is_terminal_is_false_exactly_for_the_non_terminal_set() -> None:
    disagreeing = sorted(
        m.value for m in OutcomeKind if m.is_terminal is not (m not in NON_TERMINAL_OUTCOMES)
    )
    assert not disagreeing, (
        f'OutcomeKind.is_terminal disagrees with NON_TERMINAL_OUTCOMES for: {disagreeing}'
    )
