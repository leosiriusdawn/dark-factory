"""The merge lane's register of its in-memory state and what an orchestrator restart does to it.

Every name the lane holds has one entry, valued restored, rebuilt, dropped or
not scheduling state: INV-15 ``scheduling-state-survives-restart`` in
``docs/legibility/design-invariants.md``.  The guard
``orchestrator/tests/test_merge_lane_restart_state.py`` reads the code for the
names this register must cover.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True)
class StateName:
    """One name the lane holds: an attribute of class *owner*, or a module-level binding when *owner* is None."""

    path: str
    owner: str | None
    name: str

    @property
    def key(self) -> str:
        symbol = self.name if self.owner is None else f'{self.owner}.{self.name}'
        return f'{self.path}::{symbol}'


@dataclass(frozen=True)
class RestartTest:
    """A test in *path*, named ``TestClass::test_name`` or ``test_name``."""

    path: str
    test: str


@dataclass(frozen=True)
class OwnerTask:
    id: int


@dataclass(frozen=True)
class OwnerTicket:
    id: str


@dataclass(frozen=True)
class RatificationRow:
    """A row id in ``docs/legibility/exception-ratifications.yaml``."""

    id: str


Owner = OwnerTask | OwnerTicket | RatificationRow


@dataclass(frozen=True)
class Restored:
    store: str
    restart_test: RestartTest


@dataclass(frozen=True)
class Rebuilt:
    rows: str
    restart_test: RestartTest


@dataclass(frozen=True)
class Dropped:
    after_restart: str
    owner: Owner


@dataclass(frozen=True)
class NotSchedulingState:
    reason: str


@dataclass(frozen=True)
class ByKind:
    """One attribute holding several kinds of state, each labelled with its own fate."""

    parts: tuple[tuple[str, Restored | Rebuilt | Dropped], ...]


Disposition = Restored | Rebuilt | Dropped | NotSchedulingState | ByKind
Entries = tuple[tuple[StateName, Disposition], ...]

LANE = 'orchestrator/src/orchestrator/merge_lane/'
TESTS = 'orchestrator/tests/'

WIRED = NotSchedulingState('a collaborator, port, store handle, path, callback or setting given at construction; each start wires it afresh')
PROCESS = NotSchedulingState("an asyncio task, event or lock handle, or this process's loop bookkeeping, that no decision reads")
OBSERVED = NotSchedulingState('a metric, log or alarm throttle, tally or snapshot-only field that no decision reads')
VALUE = NotSchedulingState('the payload of an exception, result or value object, fixed at construction')
CALL = NotSchedulingState('held by one merge, verify, scan or landing call and dropped with it; no decision across calls reads it')
CACHE = NotSchedulingState('a cache of answers that a miss recomputes')
CONSTANT = NotSchedulingState('a table built at import and never written')
COMPONENT = NotSchedulingState("holds a component built at construction whose class this register covers; that class's own entries register its state")

BY_DESIGN = RatificationRow('inv12-merge-lane-restart-drops-by-design')
SPECULATION = Dropped('a restart ends every speculative merge and frees every permit; waiting requests are re-read from the merge journal and speculated afresh', BY_DESIGN)
IN_FLIGHT = Dropped('a restart ends every in-flight entry and its verify; a recovered request is merged and verified afresh', BY_DESIGN)
CHAINS = Dropped('a restart ends every chain and frees its reservations; recovered requests are placed afresh', BY_DESIGN)
LOOKAHEAD = Dropped('a restart forgets every look-ahead hold; the next pick decides afresh over the recovered requests', BY_DESIGN)
TRAIN_LANDING = Dropped("a restart ends the train mid-landing; the landed outbox reconciles a train whose CAS already landed", BY_DESIGN)
HOSTS = Dropped('a restart builds every verify host free and unbenched, and re-probes each before use', BY_DESIGN)
RETIRING = Dropped('a restart ends the lease a retiring host was waiting out, and builds only the hosts the config still enables', BY_DESIGN)
LOOPS = Dropped('a restart starts fresh merger, verifier and heartbeat loops with no restart history', BY_DESIGN)
COALESCING = Dropped('a restart ends any coalescing in progress; the next pass coalesces afresh from the recovered requests', BY_DESIGN)
ADMISSION = Dropped("the admission halt exists only to drain this process for its restart; the next process admits", BY_DESIGN)
PROBE_TURNS = Dropped('a restart ends every main probe waiting for or holding a turn; the next process grants turns afresh', BY_DESIGN)
WORKFLOW = Dropped("the awaiting workflow died with the process, so a recovered request is no coalesce candidate", BY_DESIGN)

MAIN_HEALTH = Dropped('a main-health hold and its auto-heal attempts start empty; the next probe of main decides afresh', OwnerTask(9176))
REDISPATCH = Dropped('a parked redispatch loses its front priority: its request is recovered from the journal and joins its lane at the back', OwnerTask(10217))
FIRST_ENQUEUE = Dropped('a recovered request joins its lane at the back in recovery order, not at its first-enqueue age', OwnerTask(5623))
RESTART_FATE_FOLLOWUP = OwnerTask(15541)
VERIFY_COUNTS = Dropped("the cold-verify valve's period and each task's dead-verify aborts restart from zero", RESTART_FATE_FOLLOWUP)
CONTENDED = Dropped("a request's contended-lease defer streak restarts from zero", RESTART_FATE_FOLLOWUP)
BREAKER = Dropped("the no-landings breaker's sample window, its trip and the landings count it samples start empty", RESTART_FATE_FOLLOWUP)

BUDGETS = TESTS + 'test_merge_lane_budgets_survive_restart.py'
DURABLE = TESTS + 'test_merge_lane_durable_state.py'
SCENES = TESTS + 'test_merge_lane_restart_state_scenes.py'
JOURNAL_FILE = 'the merge journal, merge_queue.json'
JOURNAL = Restored(JOURNAL_FILE, RestartTest(SCENES, 'test_a_recovered_request_carries_every_journaled_field'))
JOURNAL_STORE = Restored(JOURNAL_FILE, RestartTest(
    TESTS + 'test_merge_queue_journal_admission.py', 'test_a_request_accepted_but_never_buffered_comes_back_after_a_restart'))
LANE_STATE_ROWS = RestartTest(DURABLE, 'TestBudgetCounters::test_a_restart_reads_every_kinds_counts')
PROBE_WINDOW = Restored('lane_state.json', RestartTest(BUDGETS, 'TestRecentVerifyWindowSurvivesARestart::test_the_window_comes_back_unless_it_is_stale'))
OPERATOR_HALT = Restored('operator_halt.json', RestartTest(BUDGETS, 'TestOperatorHaltSurvivesARestart::test_the_halt_holds_until_it_is_lifted'))
HOST_MEMBERSHIP = Rebuilt('the declared verify hosts (the roster file, or an inline verify_runners block)', RestartTest(
    TESTS + 'test_harness_verify_host_reload.py',
    'TestRestart::test_a_restart_rebuilds_membership_and_drops_draining_and_the_admission_bench'))
LANE_HALT = ByKind(parts=(
    ('operator halt', OPERATOR_HALT),
    ('WIP halt', Rebuilt('the open escalations a halt preserved (merge_halt_rehydration.py::rehydrate_merge_halt)', RestartTest(
        TESTS + 'test_merge_halt_rehydration.py', 'test_conflict_markers_in_project_root_keep_the_halt'))),
    ('main-health hold', MAIN_HEALTH),
))


def _held(path: str, owner: str | None, names: tuple[str, ...], disposition: Disposition) -> Entries:
    return tuple((StateName(LANE + path, owner, name), disposition) for name in names)


def _lane_budget(store: str, test: RestartTest) -> Restored:
    return Restored(f'lane_state.json ({store})', test)


ENTRIES: Entries = (
    *_held('batch_rule.py', 'BatchRuleViolation', ('invariant',), VALUE),
    *_held('batch_state.py', 'BatchState', ('_store', '_escalations', '_settings', '_now'), WIRED),
    *_held('batch_state.py', 'BatchState', ('_tables',), Rebuilt('merge_batch_state change and checkpoint rows', RestartTest(
        TESTS + 'test_merge_queue_batch_state_restart.py', 'TestAloneSurvivesARestart::test_a_red_batch_s_members_verify_alone_after_a_restart'))),
    *_held('batch_state.py', 'BatchState', ('_tested', '_kept'), IN_FLIGHT),
    *_held('batch_state.py', 'BatchState', ('_changes_since_checkpoint',), PROCESS),
    *_held('batch_state.py', 'BatchState', ('_write_failures', '_rebuilt_ok'), OBSERVED),
    *_held('batch_state.py', 'BatchStateViolation', ('invariant',), VALUE),
    *_held('batch_state.py', '_RebuildFailed', ('reason',), VALUE),
    *_held('branch_range.py', 'RestorationProbe', ('_blobs', '_checkout', '_head', '_paths', '_revs'), CALL),
    *_held('chain_reservation.py', 'ChainReservations', ('_monotonic', '_on_release'), WIRED),
    *_held('chain_reservation.py', 'ChainReservations', ('_by_owner', '_owner_of_link'), CHAINS),
    *_held('content_relation.py', 'ContentUnclassifiable', ('new_tip', 'old_tip', 'stderr', 'target'), VALUE),
    *_held('culprit_scan.py', 'ScanInputViolation', ('invariant',), VALUE),
    *_held('culprit_scan.py', '_Budget', ('_left', 'spent'), CALL),
    *_held('culprit_scan.py', '_TreeGate', ('_alone', '_changed', '_concurrency', '_sharing', '_waiting_alone'), CALL),
    *_held('dead_base_ledger.py', 'DeadBaseLedger', ('_cap',), WIRED),
    *_held('dead_base_ledger.py', 'DeadBaseLedger', ('_killers', '_released'), SPECULATION),
    *_held('docs_landing.py', '_LandingHost', ('_ports', 'lease'), CALL),
    *_held('drift.py', 'DriftCheck', ('_ports', '_store'), WIRED),
    *_held('drift.py', 'DriftCheck', ('_legs', '_env_checks'), PROCESS),
    *_held('drift.py', 'DriftCheck', ('_held',), HOSTS),
    *_held('drift.py', '_DriftLegRunner', ('_run', 'name'), CALL),
    *_held('drift_state.py', 'DriftStateStore', ('_path',), WIRED),
    *_held('drift_state.py', 'DriftStateStore', ('_in_memory',), NotSchedulingState("the store's stand-in when it has no path; with a path the state lives in its file")),
    *_held('durable_state.py', 'BudgetCounters', ('_kind',), WIRED),
    *_held('durable_state.py', 'BudgetCounters', ('_rows',), _lane_budget('every budget kind', LANE_STATE_ROWS)),
    *_held('durable_state.py', 'LaneDurableState', ('_now',), WIRED),
    *_held('durable_state.py', 'LaneDurableState', ('_rows',), _lane_budget('every row', LANE_STATE_ROWS)),
    *_held('durable_state.py', 'LaneDurableState', ('operator_halt',), OPERATOR_HALT),
    *_held('durable_state.py', 'PersistedOperatorHalt', ('_path',), WIRED),
    *_held('durable_state.py', 'PersistedOperatorHalt', ('_rows',), Restored('operator_halt.json', RestartTest(
        DURABLE, 'TestPersistedOperatorHalt::test_a_saved_halt_loads_after_a_restart'))),
    *_held('durable_state.py', 'ProbeHistory', ('_now', '_window'), WIRED),
    *_held('durable_state.py', 'ProbeHistory', ('_outcomes', '_round', '_rows'), PROBE_WINDOW),
    *_held('finalize_head_liveness.py', 'PhantomHeadMonitor', ('_episodes',), OBSERVED),
    *_held('gate_reaper_watch.py', 'GateReaperWatch', ('_escalation_queue',), WIRED),
    *_held('gate_reaper_watch.py', 'GateReaperWatch', ('_tracks',), OBSERVED),
    *_held('gates.py', None, ('POST_ADVANCE_GATES', '_OVERLAP_GIT_ERROR_SENTINEL'), CONSTANT),
    *_held('gates.py', None, ('DESCOPE_GATE_TALLY',), OBSERVED),
    *_held('gates.py', None, ('_QUEUE_VERIFIED_MAIN_TIPS',), Dropped(
        'every rebase-under-drift re-verifies until the queue lands a tip green again', RESTART_FATE_FOLLOWUP)),
    *_held('gates.py', 'DescopeGateTally', ('_fail_opens', '_unresolvable'), OBSERVED),
    *_held('git_read.py', 'GitReadFailed', ('command', 'stderr'), VALUE),
    *_held('halt.py', 'HaltState', ('_lanes', '_now', '_on_resume', '_operator_halt_store'), WIRED),
    *_held('halt.py', 'HaltState', ('_operator_halt',), OPERATOR_HALT),
    *_held('halt.py', 'HaltState', ('_lane_halt', '_lane_halt_owner'), LANE_HALT),
    *_held('history_leg.py', 'HistoryLegRunner', ('_archive_root', '_command', '_config', '_merge_wt', '_task_id'), CALL),
    *_held('host_quarantine.py', 'HostQuarantine', (
        '_allocator', '_clock', '_deployed_sha', '_escalation_queue', '_event_store', '_host_holder_reader',
        '_host_task_slots_reader', '_low_disk_escalate_after_secs', '_on_host_readmitted', '_power_gate', '_unreachable_escalate_after_n',
        '_unreachable_escalate_after_secs', '_verify_hosts'), WIRED),
    *_held('host_quarantine.py', 'HostQuarantine', (
        '_disk_probes_without_a_floor', '_divergence_benched', '_reprobe_last_info', '_runner_quarantine',
        '_runner_unavailable', '_skew_benches', '_unresolved_cancels'), HOSTS),
    *_held('host_quarantine.py', 'HostQuarantine', ('_draining_since',), OBSERVED),
    *_held('host_quarantine.py', 'HostQuarantine', ('_last_gate_reap_at',), PROCESS),
    *_held('host_quarantine.py', 'HostQuarantine', ('_gate_reaper_watch',), COMPONENT),
    *_held('inflight_verify.py', 'InflightVerifyCounters', ('_dead_verify_aborts', '_verify_attempts'), VERIFY_COUNTS),
    *_held('inflight_verify.py', 'InflightVerifyRun', (
        '_call', '_chain', '_chain_adopting', '_chain_build_ms', '_chain_item_wt_dropped',
        '_chain_items', '_chain_lane_released', '_dispatch_facts', '_final_result', '_is_warm_path', '_item', '_lane',
        '_lease', '_merge_commit', '_merge_wt', '_req', '_ru_owned_by_handler', '_slot', '_spec_warm', '_verdicts',
        '_verify_task', '_verify_wt', '_verify_wt_handed_on', '_warm_capture'), CALL),
    *_held('intake_buffers.py', None, ('_UNAWAITED_LANDING_KINDS',), CONSTANT),
    *_held('intake_buffers.py', 'MergeIntake', (
        '_admission_halted', '_assert_merger_owns', '_escalation_queue', '_event_store', '_finalized_sink', '_halt',
        '_is_chain_reserved', '_is_in_scan', '_lanes', '_lifecycle', '_merge_pool', '_merge_store', '_note_pick',
        '_now', '_on_outcome', '_queue', '_task_priority', '_unawaited_landing_sink'), WIRED),
    *_held('intake_buffers.py', 'MergeIntake', ('_lane_buffers',), Rebuilt('the merge journal, re-enqueued at start-up', RestartTest(
        SCENES, 'test_a_request_buffered_in_its_lane_is_back_in_that_lane_after_a_restart'))),
    *_held('intake_buffers.py', 'MergeIntake', ('_redispatch',), REDISPATCH),
    *_held('intake_buffers.py', 'MergeIntake', ('_suffix_tracker',), NotSchedulingState(
        'holds the suffix-conflict tracker, whose graph is recomputed from the lane buffers and whose bounces are MergeBounceRegistry._bounces')),
    *_held('intake_buffers.py', 'MergeIntake', ('_pick_records',), OBSERVED),
    *_held('known_red.py', 'KnownRedBook', (
        '_clock', '_composer', '_escalations', '_event_store', '_filer', '_is_ancestor', '_observer', '_owner_status',
        '_project_root', '_settings', '_tables'), WIRED),
    *_held('known_red.py', 'KnownRedBook', ('_rows', '_releases'), Rebuilt('the known-red tables', RestartTest(
        TESTS + 'test_known_red_book_tick.py', 'test_a_restarted_book_restores_its_entries_and_release_count'))),
    *_held('known_red.py', 'KnownRedBook', ('_load_error', '_storm_l1_may_be_open'), OBSERVED),
    *_held('known_red.py', 'KnownRedBook', ('_lock',), PROCESS),
    *_held('known_red.py', 'KnownRedViolation', ('invariant',), VALUE),
    *_held('known_red_ancestry.py', 'GitAncestry', ('_ask', '_limit'), WIRED),
    *_held('known_red_ancestry.py', 'GitAncestry', ('_known',), CACHE),
    *_held('known_red_arm.py', 'LogControls', ('_max_running', '_run', '_tasks'), WIRED),
    *_held('known_red_arm.py', 'LogControls', ('_controls',), PROCESS),
    *_held('known_red_arm.py', 'LogControls', ('_skipped_at_cap',), OBSERVED),
    *_held('known_red_audit_hook.py', 'KnownRedAuditHook', ('_book', '_lane_record', '_present', '_settings'), WIRED),
    *_held('known_red_leaks.py', 'KnownRedLeakTracker', (
        '_book', '_candidates', '_clock', '_event_store', '_last_green', '_search', '_settings', '_store'), WIRED),
    *_held('known_red_leaks.py', 'KnownRedLeakTracker', ('_cleared_at',), OBSERVED),
    *_held('known_red_store.py', 'KnownRedStore', ('db_path',), WIRED),
    *_held('landed_outbox.py', 'LandedOutbox', ('_path',), WIRED),
    *_held('landed_outbox.py', 'LandedOutbox', ('_cache',), Restored('the landed outbox file', RestartTest(
        TESTS + 'test_landed_outbox.py', 'TestLandedOutboxRecordLookupRoundtrip::test_record_survives_reopen_and_lookup'))),
    *_held('landed_outbox.py', 'LandedOutbox', ('save_failures',), OBSERVED),
    *_held('landed_outbox.py', 'MergeProvenance', ('_outbox',), WIRED),
    *_held('landing_evidence.py', None, (
        '_CONTAINMENT_OF_CHERRY', '_DISPOSITION_BY_METHOD', '_METHOD_EXPLANATIONS', '_REASON_EXPLANATIONS'), CONSTANT),
    *_held('landing_evidence.py', None, ('LANDING_TALLY',), OBSERVED),
    *_held('landing_evidence.py', 'LandingTally', ('_counts', '_git_errors', 'window_secs'), OBSERVED),
    *_held('lineage.py', '_Recorded', ('ledger', 'pending'), VALUE),
    *_held('lineage_shadow.py', None, ('_DIFFERENCES',), CONSTANT),
    *_held('lineage_shadow.py', 'LineageShadow', ('_emit', '_now'), WIRED),
    *_held('lineage_shadow.py', 'LineageShadow', ('_reads', '_reported', '_seen_deaths'), OBSERVED),
    *_held('lineage_shadow.py', '_FirstSeen', ('_cap', '_keys'), OBSERVED),
    *_held('lookahead_hold.py', 'LookaheadHold', ('_decisions',), LOOKAHEAD),
    *_held('observation.py', None, ('_CHECK_KIND_OF_LEG',), CONSTANT),
    *_held('observation.py', 'VerdictCapture', ('_delivered', '_request_id'), CALL),
    *_held('queries.py', 'QueryUnavailable', ('arguments', 'query', 'reason'), VALUE),
    *_held('queue_store.py', 'JournaledMergeQueue', ('_store',), WIRED),
    *_held('queue_store.py', 'MergeQueueStore', ('_path',), WIRED),
    *_held('queue_store.py', 'MergeQueueStore', ('_cache',), JOURNAL_STORE),
    *_held('queue_store.py', 'MergeQueueStore', ('_record_owners',), PROCESS),
    *_held('queue_store.py', 'MergeQueueStore', ('journal_corrupt',), OBSERVED),
    *_held('request_ledger.py', 'RequestLedger', ('_entries',), OBSERVED),
    *_held('reverify_gate_decision.py', None, ('_INLINE_VERIFY_CLEARANCE', '_SKIP_CLEARANCE'), CONSTANT),
    *_held('rule_rates.py', None, ('_DECODERS', '_DEFECTIVE'), CONSTANT),
    *_held('rule_rates.py', 'RateWindow', ('_settings', '_store'), WIRED),
    *_held('rule_rates.py', 'RateWindow', ('_last_id', '_rows'), Rebuilt('merge_observation rows in the events db', RestartTest(
        TESTS + 'test_merge_lane_rule_rates.py', 'TestRateWindow::test_rows_written_before_the_window_count_after_its_first_refresh'))),
    *_held('scan_lane.py', 'ScanQueue', (
        '_batch_state', '_clock', '_escalations', '_event_store', '_known_red_book', '_rates', '_runner', '_settings',
        '_spawn_probe', '_wake', '_background_tasks'), WIRED),
    *_held('scan_lane.py', 'ScanQueue', ('_running', '_probe_for'), Dropped(
        'a restart ends the running scan; its open scan is rebuilt from the batch state rows and runs again', BY_DESIGN)),
    *_held('scan_lane.py', 'ScanQueue', ('_ready', '_drain_task'), PROCESS),
    *_held('scan_lane.py', 'ScanQueue', ('_begun_at', '_unsettled', '_settle_failure_filed'), OBSERVED),
    *_held('scan_lane.py', '_Abandoned', ('reason',), VALUE),
    *_held('screen.py', None, ('_LANE_SHORTFALL_REASONS',), CONSTANT),
    *_held('screen.py', 'MergeScreen', (
        '_cold_fallbacks', '_escalation_queue', '_event_store', '_git_ops', '_lane_lock_wait_secs', '_run_ids'), WIRED),
    *_held('screen.py', 'MergeScreen', ('_base_verdicts',), CACHE),
    *_held('screen.py', 'MergeScreen', ('_error_streak', '_stood_down'), OBSERVED),
    *_held('screen.py', '_LaneChoice', ('fallback_reason', 'kind'), VALUE),
    *_held('skew_tripwire.py', None, ('_ABANDONED_ORACLES',), PROCESS),
    *_held('speculation_controller.py', 'PermitLedger', ('_depth', '_token_factory'), WIRED),
    *_held('speculation_controller.py', 'PermitLedger', ('_live', '_slot'), SPECULATION),
    *_held('speculation_controller.py', 'SpeculationController', ('_depth', '_ledger'), WIRED),
    *_held('speculation_controller.py', 'SpeculationController', (
        '_permit', 'pending_predecessor', 'pending_spec_base', 'prefetched', 'spec_base'), SPECULATION),
    *_held('train_cancel.py', 'TrainLandingWindow', ('_held',), TRAIN_LANDING),
    *_held('train_cancel.py', 'TrainMergeAbandoned', ('point',), VALUE),
    *_held('types.py', 'InFlightMergeRegistry', ('_observer',), WIRED),
    *_held('types.py', 'InFlightMergeRegistry', ('_slots',), IN_FLIGHT),
    *_held('types.py', 'InflightEntry', ('lease', 'status', 'verdict_host'), IN_FLIGHT),
    *_held('types.py', '_InFlightEntry', ('released_waiter_ids',), IN_FLIGHT),
    *_held('types.py', 'MainHealthAutoHealRegistry', ('_attempts',), MAIN_HEALTH),
    *_held('types.py', 'MergeBounceRegistry', ('_bounces',), _lane_budget('conflict bounces', RestartTest(
        BUDGETS, 'TestConflictBouncesSurviveARestart::test_a_restarted_registry_counts_on_from_the_kept_bounces'))),
    *_held('types.py', 'TerminalOutcomeRecord', ('reason',), VALUE),
    *_held('types.py', 'VerifyWorktreeHandle', ('acquiring', 'merge_wt', 'spec_warm'), CALL),
    *_held('types.py', 'MergeRequest', (
        'branch', 'enqueued_at', 'generation', 'lane', 'request_id', 'snapshot_tip', 'task_files', 'task_id', 'worktree'),
        JOURNAL),
    *_held('types.py', 'MergeRequest', ('held_lock_keys',), Restored(JOURNAL_FILE, RestartTest(
        TESTS + 'test_recovered_merge_holds.py',
        'TestRecordedKeysAreRestoredWhateverTheStatus::test_the_recorded_keys_are_held_again_after_recovery'))),
    *_held('types.py', 'MergeRequest', ('module_configs',), Restored(
        f'{JOURNAL_FILE} (module prefixes, resolved again against the live config)', RestartTest(
            TESTS + 'test_merge_queue_store.py', 'TestPersistedPrefixesAreDedupedByResolvedConfig::test_dedupe_preserves_first_seen_order'))),
    *_held('types.py', 'MergeRequest', ('config',), WIRED),
    *_held('types.py', 'MergeRequest', ('result',), PROCESS),
    *_held('types.py', 'MergeRequest', ('lane_assignment',), Rebuilt('the recovered request, classified again at its re-enqueue', RestartTest(
        TESTS + 'test_merge_lane_restart_state_scenes.py', 'test_a_recovered_request_is_assigned_its_lane_again'))),
    *_held('types.py', 'MergeRequest', ('merge_first_enqueued_at', 'submitted_by_settle'), FIRST_ENQUEUE),
    *_held('types.py', 'MergeRequest', ('awaited_by_workflow',), WORKFLOW),
    *_held('types.py', 'MergeRequest', ('pre_rebased',), Dropped(
        'main has usually moved across a restart, so queue_store.py::reconstruct_merge_request sets it False and a '
        'recovered request is rebased before it merges', BY_DESIGN)),
    *_held('types.py', 'MergeRequest', ('route',), NotSchedulingState(
        "read only as the intake row's and the snapshot's source; a recovered request says RESTART_RECOVERY")),
    *_held('unmeasured_delivery.py', None, ('_POLICY', '_STOPPED_PICK_HEADS'), CONSTANT),
    *_held('verify_cancellation.py', 'RecordedDispatches', ('_cap',), WIRED),
    *_held('verify_cancellation.py', 'RecordedDispatches', ('_claimed',), OBSERVED),
    *_held('verify_cancellation.py', 'VerifyDurationWindow', ('_maxlen',), WIRED),
    *_held('verify_cancellation.py', 'VerifyDurationWindow', ('_durations',), OBSERVED),
    *_held('verify_dispatch.py', 'VerifyDispatcher', (
        '_chain_planning', '_clock', '_custody', '_dead_bases', '_frontier', '_git_ops', '_halt', '_host_allocator',
        '_lane_context', '_main_tip', '_merger', '_permits', '_remerge', '_verifier', '_worktrees'), WIRED),
    *_held('verify_dispatch.py', 'VerifyDispatcher', ('_inflight_lane',), NotSchedulingState(
        "a frozen bundle of the dispatcher's collaborators; the counters it shares are VerifyDispatcher._counters")),
    *_held('verify_dispatch.py', 'VerifyDispatcher', ('_counters',), VERIFY_COUNTS),
    *_held('verify_dispatch.py', 'VerifyDispatcher', ('_chain_invalidated',), CHAINS),
    *_held('verify_dispatch.py', 'VerifyDispatcher', ('_announced_parks',), OBSERVED),
    *_held('worker.py', None, ('_LEGAL_TRANSITIONS', '_REGISTRY_STATE_TO_WIRE'), CONSTANT),
    *_held('worker.py', 'ItemLifecycle', ('_states',), IN_FLIGHT),
    *_held('worker.py', 'MergeMetrics', ('_drift_samples', '_drift_window', '_retries'), OBSERVED),
    *_held('worker.py', 'MergeMetrics', ('_landings',), BREAKER),
    *_held('worker.py', 'NoLandingsCircuitBreaker', ('_disk_free_floor_bytes', '_window_samples'), WIRED),
    *_held('worker.py', 'NoLandingsCircuitBreaker', ('_free_at_trip', '_landings_at_trip', '_samples', '_tripped'), BREAKER),
    *_held('worker.py', '_DuplicateRenderLog', ('_duplicated',), OBSERVED),
    *_held('worker.py', '_TrainVerifyHost', (
        '_abandoned', '_allocator', '_lease', '_local_factory', '_request_id', '_task_id', '_worker'), CALL),
    *_held('worker.py', '_WorkerDocsLandingPorts', ('_allocator', '_branch_tip', '_req', '_started', '_worker'), CALL),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_git_ops', '_timing', '_queue', '_screen', '_event_store', '_scheduler', '_mcp', '_usage_gate', '_cost_store',
        '_known_red', '_dry_run_handles', '_on_merge_landed', '_merge_store', '_speculation_depth', '_escalation_queue',
        '_verifier', '_clock', '_escalation', '_merge_evidence', '_task_metadata', '_provenance_conflict_sink',
        '_train_callback_factory', '_merge_ready_predicate', '_shadow_state_path', '_reprobe_interval_s',
        '_remote_runners', '_shutdown_timeout', '_heartbeat_interval_s', '_reap_interval_s', '_reap_sweep_timeout_s',
        '_task_priority', '_max_loop_restarts', '_loop_restart_window_s', '_restart_clock', 'main_fix_filer'), WIRED),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_batch_state', '_rate_window', '_scan_queue', '_drift', '_landed_outbox', '_lifecycle', '_host_quarantine',
        '_host_allocator', '_dead_base_commits', '_lineage_shadow', '_verify_durations', '_cancelled_dispatches',
        '_duplicate_render_log', '_halt_state', '_verify_dispatch', '_chain_reservations', '_lookahead_hold', '_intake',
        '_merge_metrics', '_request_ledger', '_phantom_heads'), COMPONENT),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_main_probe_turns',), PROBE_TURNS),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_warm_base_pin_alarm', '_resource_audit_log_gate', '_resource_audit_violations'), OBSERVED),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_background_tasks', '_shadow_compare_tasks', '_running', '_stop_requested', '_merger_task', '_verifier_task',
        '_heartbeat_task', '_reprobe_task', '_lane_loops_drain', '_pending_get', '_pending_verifier_get',
        '_shutdown_signaled', '_last_heartbeat_at', '_last_reap_at', '_owned_merge_worktrees', '_owned_merge_wt_keys'), PROCESS),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_phase_started', '_held_verify_host', '_contended_lease_cap_outs', '_merge_wt_touch_warned', '_parked_dispatches',
        '_drift_base'), OBSERVED),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_cas_retries',), NotSchedulingState(
        'nothing writes a count into it; a landing only pops it, and its spent retries are _landing_retries_spent')),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_landing_retries_spent',), _lane_budget('landing retries', RestartTest(
        BUDGETS, 'TestRetryBudgetsSurviveARestart::test_a_landing_keeps_the_cas_retries_it_spent_before_a_kill'))),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_post_merge_verify_timeouts',), _lane_budget('verify timeouts', RestartTest(
        BUDGETS, 'TestRetryBudgetsSurviveARestart::test_a_tasks_verify_timeouts_carry_into_the_next_process'))),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_post_merge_verify_enospc_retries', '_generation_chain_counts'),
        _lane_budget('its budget kind', LANE_STATE_ROWS)),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_probe_history',), PROBE_WINDOW),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_coalesce_derailed_task_ids',), Restored('coalesce_derailed_task_ids.json', RestartTest(
        TESTS + 'test_restart_durable_guards.py', 'TestCoalesceDerailSurvivesRedeploy::test_a_derailed_member_is_still_excluded_after_a_restart'))),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_contended_lease_requeues', '_contended_lease_first_defer_at', '_contended_lease_last_defer_at'), CONTENDED),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_speculation_slot', '_speculation_ledger', '_speculation_controller', '_merge_ahead_cap', '_merge_ahead_ledger',
        '_last_merged_request'), SPECULATION),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_verifier_queue', '_live_items', '_inflight', '_n_failed', '_finalize_running', '_docs_awaiting_host',
        '_landing_link_ids'), IN_FLIGHT),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_train_landing',), TRAIN_LANDING),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_coalescing_ids', '_last_coalesce_signature'), COALESCING),
    *_held('worker.py', 'SpeculativeMergeWorker', ('_admission_halt',), ADMISSION),
    *_held('worker.py', 'SpeculativeMergeWorker', (
        '_resume_signal', '_loop_restart_times', '_live_loops', '_loops_finished', '_supervisor_halted',
        '_supervisor_halt_reason'), LOOPS),
    *_held('worker.py', 'SpeculativeMergeWorker', ('auto_heal_registry',), MAIN_HEALTH),
    *(
        (StateName('orchestrator/src/orchestrator/verify_runner.py', 'HostAllocator', name), disposition)
        for name, disposition in (
            ('_local_name', WIRED), ('_on_dropped', WIRED), ('_remote_runners', HOST_MEMBERSHIP), ('_draining', RETIRING),
            ('_slots', HOSTS), ('_claimants', HOSTS), ('_handed_over', HOSTS), ('_quarantine', HOSTS), ('_park_epoch', HOSTS),
        )
    ),
)

def labelled(name: StateName, disposition: Disposition) -> tuple[tuple[str, Disposition], ...]:
    """*disposition* keyed by *name*'s key, or each ByKind part keyed ``key (label)``."""
    if isinstance(disposition, ByKind):
        return tuple((f'{name.key} ({label})', part) for label, part in disposition.parts)
    return ((name.key, disposition),)


def _every_labelled(entries: Entries) -> tuple[tuple[str, Disposition], ...]:
    return tuple(pair for name, disposition in entries for pair in labelled(name, disposition))


def dropped(entries: Entries = ENTRIES) -> Mapping[str, Dropped]:
    """Every dropped entry and ByKind part of *entries*, keyed by its StateName key (a part as ``key (label)``)."""
    return MappingProxyType({key: d for key, d in _every_labelled(entries) if isinstance(d, Dropped)})


def restart_tests(entries: Entries = ENTRIES) -> Mapping[str, RestartTest]:
    """The restart test of every restored or rebuilt entry and ByKind part of *entries*, keyed as :func:`dropped` keys."""
    return MappingProxyType({
        key: d.restart_test for key, d in _every_labelled(entries) if isinstance(d, Restored | Rebuilt)
    })
