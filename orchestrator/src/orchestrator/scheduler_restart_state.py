"""The scheduler's register of its in-memory state and what an orchestrator restart does to it.

Every name the scheduler and its collaborators hold has one entry, valued
restored, rebuilt, dropped or not scheduling state: INV-15
``scheduling-state-survives-restart`` in
``docs/legibility/design-invariants.md``.  The guard
``orchestrator/tests/test_scheduler_restart_state.py`` reads the code for the
names this register must cover.

What the scheduler asks the harness, through ``scheduler.py::SchedulerCallbacks``
and the gates the harness installs on it, is declared in
``harness_restart_state.py``.
"""
from __future__ import annotations

from orchestrator.restart_register import (
    CACHE,
    COMPONENT,
    CONSTANT,
    OBSERVED,
    PROCESS,
    TESTS,
    VALUE,
    WIRED,
    ByKind,
    Disposition,
    Dropped,
    Entries,
    NotSchedulingState,
    OwnerTask,
    RatificationRow,
    Rebuilt,
    RestartTest,
    Restored,
    entries_for,
)

ORCHESTRATOR = 'orchestrator/src/orchestrator/'

PIN_PHASE = NotSchedulingState('held by one pin phase and dropped with it; no decision across phases reads it')
LOOKUP_VIEW = NotSchedulingState(
    "a lookup view of a component's own state, rewritten by the same call that writes that state, so what a restart rebuilds there it rebuilds here")
LAST_TICK_ANSWER = NotSchedulingState("the last tick's answer, which every tick resets before the run loop reads it")
LAST_PASS_ROWS = NotSchedulingState(
    "compared with this pass's rows only to release parks this process installed, and a restarted process has installed none")
STREAK_STORAGE = NotSchedulingState(
    'the storage every streak counter has; what losing one counter means is the entry of the attribute holding it')

BY_DESIGN = RatificationRow('inv12-scheduler-restart-drops-by-design')
PARK_AGE = Dropped("a park's age restarts when the park is installed again, so its borrow window reopens once per restart", BY_DESIGN)
LAST_CHECKED = Dropped('every suppressed task is re-checked at the first refresh', BY_DESIGN)
REMEMBERED_REFUSALS = Dropped('each refused start on queued work is tried once more', BY_DESIGN)
STORM_ESCAPE = Dropped(
    'the row of uncounted requeues starts from zero and no task is escaped; an escalation the escape left open is resolved at start-up',
    BY_DESIGN)
SELF_PAUSE = Dropped(
    'starts on queued work are not paused and the row of faults starts from zero; an escalation the pause left open is resolved at start-up',
    BY_DESIGN)
LAST_REFUSAL = Dropped('no task shows a last refusal until its next one', BY_DESIGN)
UNKNOWNS_ROW = Dropped(
    'the row starts from zero, so a task gets up to early_start.requeue_streak_alert more uncounted unknowns before one counts', BY_DESIGN)
TIP_CHECKS = Dropped("a sealed dependency's delivered checks are evaluated again at its tip", BY_DESIGN)
SETTLE = Dropped('a task waiting at merge entry goes back to pending, and its next start asks the stack-base ledger again', BY_DESIGN)
TOP_SKIPS = Dropped('the top-skip count the dashboard and the events show starts from zero', BY_DESIGN)
PASSED_OVER = Dropped('the passed-over count the dashboard and the events show starts from zero', BY_DESIGN)
REQUEUE_COOLDOWN = Dropped('a task requeued just before the restart is eligible on the first tick', BY_DESIGN)
DISPATCH_COOLDOWN = Dropped('a task dispatched just before the restart may dispatch again without waiting out its cooldown', BY_DESIGN)
REQUEUE_HISTORY = Dropped('the retry-cap report lists only the attempts since the restart', BY_DESIGN)
GRACE_STREAKS = Dropped(
    'the task stays held while the streak counts again from zero, so its block comes up to one threshold of ticks later', BY_DESIGN)
DISPATCHES = Dropped('a restart ends every dispatch and workflow, and what is kept about them ends with them', BY_DESIGN)

MID_WORK_HOLD = Dropped(
    "a task that was working holds nothing until its next start, so another task may take its keys first", OwnerTask(13856))

SCENES = TESTS + 'test_scheduler_restart_state_scenes.py'
RECOVERED_HOLDS = TESTS + 'test_recovered_merge_holds.py'
STARTS_ON_QUEUED_WORK = TESTS + 'test_restart_start_on_queued_work.py'
ELIGIBILITY = TESTS + 'test_eligibility_clock.py'
ELIGIBILITY_DB = 'scheduler_eligibility.db'
HOLD_ROWS = 'the journalled merge requests and the rejoin stamps in task metadata'
HOLDS_OF_ONE_KEY = RestartTest(
    RECOVERED_HOLDS, 'TestRow35TwoRecoveredHoldersOfOneKey::test_both_sealed_holders_keep_the_key_with_the_switch_on')

HELD_LOCKS = ByKind(parts=(
    ('recovered or rejoin-stamped hold', Rebuilt(HOLD_ROWS, HOLDS_OF_ONE_KEY)),
    ('mid-work hold', MID_WORK_HOLD),
))
PARKS = ByKind(parts=(
    ('pin park', Rebuilt("the override store's pin rows", RestartTest(
        TESTS + 'test_scheduler_pin_reservations.py', 'test_restart_rebuilds_the_reservation'))),
    ('reserve_now park', Restored("the override store's armed reserve_now rows", RestartTest(
        SCENES, 'test_a_restarted_scheduler_reinstalls_a_reserve_now_park_from_its_row'))),
))
MAIN_CONFLICTS = ByKind(parts=(
    ('verdict', Restored('the main-replay-conflict ledger', RestartTest(
        STARTS_ON_QUEUED_WORK,
        'TestAReplayConflictOnMainSurvivesARestart'
        '::test_the_restarted_scheduler_offers_only_ordinary_starts_until_main_reverts_the_conflict'))),
    ('last-checked time', LAST_CHECKED),
))
LAST_WRITTEN_TIERS = Restored('scheduler_state.json', RestartTest(
    TESTS + 'test_scheduler_pinned_tier.py', 'test_a_restart_restores_an_inherited_pin_before_any_tick'))
WATCHDOG_STATE = Restored(ELIGIBILITY_DB, RestartTest(
    TESTS + 'test_starvation_state.py', 'TestRestart::test_a_restart_sees_every_fact'))


def _held(path: str, owner: str | None, names: tuple[str, ...], disposition: Disposition) -> Entries:
    return entries_for(ORCHESTRATOR + path, owner, names, disposition)


ENTRIES: Entries = (
    *_held('age_anchors.py', 'AgeAnchors', ('_records', '_tracked'), Restored("the age anchors' PersistentMap file", RestartTest(
        TESTS + 'test_age_anchors.py', 'TestDeparture::test_a_return_after_a_restart_restores_the_departed_anchor'))),
    *_held('anchor_coverage_gate.py', 'AnchorCoverageGate', ('_armed_window', '_unarmed_streak'), OBSERVED),
    *_held('anchor_coverage_gate.py', '_StatusWindow', ('_size', '_statuses', 'counts'), OBSERVED),
    *_held('attempt_register.py', None, ('_ORIGIN_OF_HOLDER',), CONSTANT),
    *_held('attempt_register.py', 'AttemptRegister', (
        '_changed', '_current', '_last_resubmission', '_moment', '_sealed_before', '_states'),
        Rebuilt(f'{HOLD_ROWS}, one attempt per restored hold', HOLDS_OF_ONE_KEY)),
    *_held('delivered_check_premise_warn.py', 'PremiseRecheckWarner', ('_warned',), OBSERVED),
    *_held('eligibility_clock.py', 'EligibilityClock', ('_project_root', '_store'), WIRED),
    *_held('eligibility_clock.py', 'EligibilityClock', ('_anchors',), Restored(ELIGIBILITY_DB, RestartTest(
        ELIGIBILITY, 'TestAnchors::test_restart_reloads_anchors_instead_of_restamping'))),
    *_held('eligibility_clock.py', 'EligibilityClock', ('_first_eligible',), Restored(ELIGIBILITY_DB, RestartTest(
        ELIGIBILITY, 'TestFirstEligible::test_restart_reloads_the_stamp'))),
    *_held('eligibility_clock.py', 'EligibilityClock', ('_seeded_at',), Restored(ELIGIBILITY_DB, RestartTest(
        ELIGIBILITY, 'TestSeed::test_a_restarted_clock_reads_the_marker_and_the_seeded_stamps'))),
    *_held('eligibility_clock.py', 'EligibilityClockStore', ('db_path',), WIRED),
    *_held('eligibility_clock.py', 'FirstEligibleAlreadySeeded', ('project_root', 'seeded_at'), VALUE),
    *_held('hold_history.py', 'HoldHistory', ('_min_samples_source', '_stale_open_secs', '_window'), WIRED),
    *_held('hold_history.py', 'HoldHistory', ('_open', '_samples', '_seeded'), Rebuilt('lock acquire and release events in runs.db', RestartTest(
        SCENES, 'test_a_restarted_scheduler_predicts_holds_from_the_previous_run_s_lock_events'))),
    *_held('hold_report.py', 'HoldReportLimiter', ('_last',), OBSERVED),
    *_held('lock_key_index.py', 'LockKeyIndex', ('_at', '_below'), LOOKUP_VIEW),
    *_held('lock_table.py', 'ModuleLockTable', ('_attempts', '_config', '_depends_on', '_on_held_change', '_wall_time_source'), WIRED),
    *_held('lock_table.py', 'ModuleLockTable', ('_limits',), CACHE),
    *_held('lock_table.py', 'ModuleLockTable', ('_held',), HELD_LOCKS),
    *_held('lock_table.py', 'ModuleLockTable', ('_held_index', '_parks'), COMPONENT),
    *_held('lock_table.py', 'ModuleLockTable', ('_edges',), Restored("the stack-base ledger, at the task's next start", RestartTest(
        STARTS_ON_QUEUED_WORK, 'TestRow34RestartWhileWorking::test_a_lock_edge_is_rebuilt_on_the_holders_new_attempt'))),
    *_held('lock_table.py', 'ModuleLockTable', ('_park_install_at',), PARK_AGE),
    *_held('park_refusal.py', 'ParkRefusalEpisodes', ('_episodes',), OBSERVED),
    *_held('park_stacks.py', 'ParkStacks', ('_stacks',), PARKS),
    *_held('park_stacks.py', 'ParkStacks', ('_arrivals', '_next_arrival', '_ranks'), LOOKUP_VIEW),
    *_held('park_stacks.py', 'ParkStacks', ('_key_index',), COMPONENT),
    *_held('passed_over.py', 'PassedOverCounter', ('_counts',), PASSED_OVER),
    *_held('pin_journal.py', 'PinJournalProjector', ('_batch_limit', '_clock', '_prune_interval', '_retention'), WIRED),
    *_held('pin_journal.py', 'PinJournalProjector', ('_checkpoint_due', '_failures', '_last_prune', '_resolve_due'), OBSERVED),
    *_held('pin_reservation.py', 'PinBlockedLimiter', ('_last_emit',), OBSERVED),
    *_held('pin_reservation.py', 'PinHeads', ('_cap', '_count', 'reservable'), PIN_PHASE),
    *_held('queued_work_claim.py', 'RefusalStreakPause', ('_emit_paused', '_escalate', '_resolve'), WIRED),
    *_held('queued_work_claim.py', 'RefusalStreakPause', ('_paused', '_reasons'), SELF_PAUSE),
    *_held('queued_work_claim.py', 'RememberedRefusals', ('_entries',), REMEMBERED_REFUSALS),
    *_held('queued_work_claim.py', 'RequeueStreaks', ('_counts', '_escaped'), STORM_ESCAPE),
    *_held('queued_work_claim.py', 'StormEscapes', ('_escalate', '_resolve'), WIRED),
    *_held('queued_work_claim.py', 'StormEscapes', ('_streaks',), COMPONENT),
    *_held('queued_work_later_start.py', None, ('_REQUEUE_CAUSES',), CONSTANT),
    *_held('queued_work_later_start.py', 'UnknownStreaks', ('_counts',), UNKNOWNS_ROW),
    *_held('queued_work_main_conflicts.py', 'MainConflicts', (
        '_branch_prefix', '_emit', '_ledger', '_main_ref', '_on_lift', '_repo_root', '_run', '_stack_bases'), WIRED),
    *_held('queued_work_main_conflicts.py', 'MainConflicts', ('_entries',), MAIN_CONFLICTS),
    *_held('queued_work_main_conflicts.py', 'MainConflicts', ('_load',), PROCESS),
    *_held('queued_work_settle.py', None, ('_SETTLED_OUTCOME',), CONSTANT),
    *_held('queued_work_settle.py', 'QueuedWorkSettle', (
        '_config', '_escalations', '_events', '_git_ops', '_halted_lane_waiter', '_leave_pre_enqueue_window', '_merger',
        '_monotonic', '_read_entry', '_run', '_scheduler', '_task_id', '_verify', '_wait', '_wall_clock', '_worktree'), WIRED),
    *_held('queued_work_settle.py', 'QueuedWorkSettle', ('_built_at', '_entry'), SETTLE),
    *_held('queued_work_settle.py', 'QueuedWorkSettle', ('_left_out_by_restacks', '_restacks', '_waited_secs'), OBSERVED),
    *_held('queued_work_settle.py', 'SettleVerifyRed', ('verdict',), VALUE),
    *_held('queued_work_settle.py', '_SettleRun', (
        'alarm_ids', 'announced_waiting', 'filed_unknown', 'filed_wait', 'left_window', 'unknown_streak', 'waited_secs'), SETTLE),
    *_held('queued_work_settle.py', '_SettleRun', ('logged_lane_read_failure',), OBSERVED),
    *_held('recovered_merge_holds.py', 'RecoveredMergeHolds', ('_event_store', '_lock_depth', '_tasks'), WIRED),
    *_held('recovered_merge_holds.py', 'RecoveredMergeHolds', ('_owners',), Rebuilt(HOLD_ROWS, RestartTest(
        RECOVERED_HOLDS, 'TestARejoinStampOwnsTheHold::test_a_stamp_restores_its_files_at_startup'))),
    *_held('recovery_emission.py', 'RecoveryVetoStreakTracker', ('_clock',), WIRED),
    *_held('recovery_emission.py', 'RecoveryVetoStreakTracker', ('_streaks',), OBSERVED),
    *_held('requeue_ledger.py', 'RequeueTally', ('_read_task', '_write_metadata'), WIRED),
    *_held('requeue_ledger.py', 'RequeueTally', ('_counts',), Restored('metadata.retry_ledger', RestartTest(
        TESTS + 'test_retry_cap_restart.py',
        'TestCountsSurviveARestart::test_the_cap_fires_at_its_total_across_a_restart'))),
    *_held('resume_record.py', 'ResumeRecord', ('_lock_depth', '_now', '_schema_version', 'db_path'), WIRED),
    *_held('resume_record.py', 'ResumeRowUnreadable', ('task_id',), VALUE),
    *_held('resume_row_faults.py', 'ResumeRowFaults', ('_escalate', '_resolve'), WIRED),
    *_held('resume_row_faults.py', 'ResumeRowFaults', ('_count', '_escalation_may_be_open'), OBSERVED),
    *_held('scheduler.py', 'CancelChildrenRejection', ('code', 'payload', 'rows'), VALUE),
    *_held('scheduler.py', 'DeferralRejection', ('reason_code', 'refusal'), VALUE),
    *_held('scheduler.py', 'DoneGateRejection', ('missing_files',), VALUE),
    *_held('scheduler.py', 'SetTaskStatusRejected', ('error_code', 'old_status', 'raw', 'target_status', 'task_id'), VALUE),
    *_held('scheduler.py', 'StaleEvidenceRejection', ('agent_id', 'evidence_commit', 'evidence_committed_at', 'reopen_at'), VALUE),
    *_held('scheduler.py', 'TaskStoreUnreadable', ('statuses',), VALUE),
    *_held('scheduler.py', 'Scheduler', (
        '_RECONCILE_CANCEL_GRACE_S', '_already_landed_gate', '_branch_work_reader', '_callbacks', '_is_task_id', '_jitter_source',
        '_landed_outbox_gate', '_mcp_session', '_memory_url', '_override_store', '_park_eviction_store', '_park_stop_clock',
        '_pause_policy_lookup', '_project_root', '_read_psi_sample', '_refresh_dispatch_row', '_resume_record',
        '_state_snapshot_path', '_time_source', '_wall_now', 'config', 'escalation_queue', 'event_store', 'override_store'), WIRED),
    *_held('scheduler.py', 'Scheduler', (
        '_delivered_check_cache', '_delivered_check_sha', '_terminal_dep_record_cache', '_terminal_dep_record_fetched_at'), CACHE),
    *_held('scheduler.py', 'Scheduler', (
        '_anchor_gate', '_attempts', '_eligibility', '_external_hold_reports', '_hold_history', '_later_start_unknowns',
        '_lookup_pins', '_main_conflicts', '_park_refusals', '_passed_over_count', '_pin_blocked', '_pin_journal',
        '_premise_recheck_warner', '_queued_work_pause', '_recovery_veto_tracker', '_remembered_refusals', '_requeue_tally',
        '_resume_row_faults', '_storm_escapes', '_streak_registry', '_tip_checks', '_watchdog_state', 'age_anchors',
        'lock_table', 'work_product'),
        COMPONENT),
    *_held('scheduler.py', 'Scheduler', (
        '_overrides_initialized', '_shutting_down', '_snapshot_write_lock', '_started', '_starvation_rehydrated'), PROCESS),
    *_held('scheduler.py', 'Scheduler', (
        '_backfill_outcomes', '_backfill_outcomes_factor', '_blocked_task_ids_in_window', '_blocked_transitions',
        '_fallback_warned', '_heal_lookup_failing', '_last_cap_report', '_last_dispatch_deferred_log', '_last_snapshot_payload',
        '_last_snapshot_write_ts', '_override_store_warned', '_park_stop_trip_evidence_ts',
        '_psi_degradation_logged_at', '_recovery_queue_absent_emitted', '_snapshot_guard_warned',
        '_streak_delivered_check_error', '_streak_delivered_hold', '_streak_fm_read_failure', '_streak_hold',
        '_streak_local_backfill', '_streak_milestone_malformed', '_streak_park_install_blocked',
        '_warm_base_hard_down_since', '_warm_base_l2_promoted', '_withheld_for_remote_attempts'), OBSERVED),
    *_held('scheduler.py', 'Scheduler', ('_prev_overrides_snapshot',), LAST_PASS_ROWS),
    *_held('scheduler.py', 'Scheduler', ('_last_tick_reserve_hold',), LAST_TICK_ANSWER),
    *_held('scheduler.py', 'Scheduler', ('_restored_holds',), Rebuilt(HOLD_ROWS, RestartTest(
        RECOVERED_HOLDS, 'TestOneStatusRuleForAStampOwnedHold::test_across_a_restart'))),
    *_held('scheduler.py', 'Scheduler', ('_unfinished_deps',), Rebuilt('the task rows, on every pass before selection', RestartTest(
        SCENES, 'test_a_restarted_scheduler_does_not_count_a_hold_against_the_task_its_holder_waits_for'))),
    *_held('scheduler.py', 'Scheduler', ('_module_cache',), Rebuilt("the task row's metadata.files", RestartTest(
        SCENES, 'test_a_restarted_scheduler_derives_a_widened_task_s_keys_from_its_row'))),
    *_held('scheduler.py', 'Scheduler', ('_warm_base_hard_down',), Rebuilt('the warm-base health probe, on the first tick', RestartTest(
        SCENES, 'test_a_restarted_scheduler_probes_the_warm_base_before_it_dispatches'))),
    *_held('scheduler.py', 'Scheduler', ('_streak_starvation',), Rebuilt(
        f'the announced tasks in {ELIGIBILITY_DB} and the open watchdog escalations', RestartTest(
            TESTS + 'test_scheduler_starvation.py', 'test_an_announced_task_is_not_reannounced_after_a_restart'))),
    *_held('scheduler.py', 'Scheduler', ('_last_effective_priorities', '_last_pin_reach'), LAST_WRITTEN_TIERS),
    *_held('scheduler.py', 'Scheduler', ('_holds',), Restored('scheduler_state rows in runs.db', RestartTest(
        TESTS + 'test_harness_resume_scheduler.py', 'TestClassScopedResume::test_a_restart_rehydrates_every_held_class'))),
    *_held('scheduler.py', 'Scheduler', ('_queued_work_refusals',), LAST_REFUSAL),
    *_held('scheduler.py', 'Scheduler', ('_skip_count',), TOP_SKIPS),
    *_held('scheduler.py', 'Scheduler', ('_requeue_cooldown_meta', '_requeue_until'), REQUEUE_COOLDOWN),
    *_held('scheduler.py', 'Scheduler', ('_last_dispatch_at',), DISPATCH_COOLDOWN),
    *_held('scheduler.py', 'Scheduler', ('_requeue_history',), REQUEUE_HISTORY),
    *_held('scheduler.py', 'Scheduler', (
        '_streak_delivered_fail', '_streak_external_unresolved', '_streak_resolver_degraded'), GRACE_STREAKS),
    *_held('scheduler.py', 'Scheduler', (
        '_api_probes', '_backfill_grants', '_backfill_scan_cache', '_dispatched', '_dispatched_priority', '_merge_phase_at',
        '_pending_transient_cooldown', '_unconfirmed_claims', '_workflow_cancel_at'), DISPATCHES),
    *_held('scheduler_priority_lookup.py', 'LookupPins', ('_clock', '_current_store', '_project_root'), WIRED),
    *_held('scheduler_priority_lookup.py', 'LookupPins', ('_pins', '_read_at'), CACHE),
    *_held('starvation_state.py', 'StarvationStateStore', ('db_path',), WIRED),
    *_held('starvation_state.py', 'WatchdogState', ('_project_root', '_store'), WIRED),
    *_held('starvation_state.py', 'WatchdogState', ('_announced', '_baseline', '_pins', '_refusals', '_waiting'), WATCHDOG_STATE),
    *_held('streaks.py', 'StreakCounter', (
        '_causes', '_escalated', '_fixed_threshold', '_order', '_stamps', '_streaks', 'key_fn'), STREAK_STORAGE),
    *_held('streaks.py', 'StreakRegistry', ('_counters',), WIRED),
    *_held('tip_checks.py', 'TipChecks', ('_branch_prefix', '_project_root', '_runner'), WIRED),
    *_held('tip_checks.py', 'TipChecks', ('_kept',), TIP_CHECKS),
    *_held('work_product.py', 'BranchProbeError', ('cmd', 'cwd', 'reason', 'returncode', 'stderr'), VALUE),
    *_held('work_product.py', 'WorkProductProbe', ('_clock', '_escalate', '_resolve', '_ttl_secs'), WIRED),
    *_held('work_product.py', 'WorkProductProbe', ('_attempted_at', '_snapshot'), Rebuilt('a git probe of the task branches', RestartTest(
        SCENES, 'test_a_restarted_scheduler_credits_a_branch_s_work_once_its_probe_reads_git'))),
    *_held('work_product.py', 'WorkProductProbe', ('_closed', '_refresh_task'), PROCESS),
    *_held('work_product.py', 'WorkProductProbe', ('_escalation_may_be_open', '_failure_streak'), OBSERVED),
)
