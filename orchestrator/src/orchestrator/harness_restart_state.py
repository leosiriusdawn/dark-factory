"""The register of the harness and shared state that answers the scheduler, and what an orchestrator restart does to it.

The scheduler asks the harness what gates dispatch through
``scheduler.py::SchedulerCallbacks`` and through the two gates the harness
installs on it, ``_landed_outbox_gate`` and ``_already_landed_gate``.  Every
name those answers read, in ``harness.py`` and in the components behind it,
has one entry, valued restored, rebuilt, dropped or not scheduling state:
INV-15 ``scheduling-state-survives-restart`` in
``docs/legibility/design-invariants.md``.  The guard
``orchestrator/tests/test_harness_restart_state.py`` reads the code for the
names this register must cover.

What the harness run loop reads once the scheduler has answered, such as its
run slots, is not in this register.
"""
from __future__ import annotations

from orchestrator.restart_register import (
    CACHE,
    COMPONENT,
    CONSTANT,
    OBSERVED,
    PROCESS,
    TESTS,
    WIRED,
    Dropped,
    Entries,
    NotSchedulingState,
    OwnerTask,
    RatificationRow,
    Rebuilt,
    RestartTest,
    entries_for,
)

ORCHESTRATOR = 'orchestrator/src/orchestrator/'
SHARED = 'shared/src/shared/'

HARNESS = ORCHESTRATOR + 'harness.py'
AGENT_POOL = ORCHESTRATOR + 'agent_pool.py'
AGENT_RECOVERY = ORCHESTRATOR + 'agent_recovery.py'
ABSTAIN_MEMO = ORCHESTRATOR + 'already_landed_abstain_memo.py'
API_HEALTH_POLICY = ORCHESTRATOR + 'api_health_policy.py'
AUTO_EVAL_PAIR = ORCHESTRATOR + 'auto_eval_pair.py'
PROVENANCE_CONFLICT = ORCHESTRATOR + 'provenance_conflict.py'
RESERVE_DISPATCH_HOLD = ORCHESTRATOR + 'reserve_dispatch_hold.py'
ACCOUNT_STATE = SHARED + 'account_state.py'
API_HEALTH = SHARED + 'api_health.py'
USAGE_GATE = SHARED + 'usage_gate.py'

OTHER_REGISTER = NotSchedulingState(
    'holds a component whose state another register declares: scheduler_restart_state.py or merge_lane/restart_state.py')
RECOVERED_WORK = NotSchedulingState(
    "what start-up reads back from a task's worktree for its next workflow: it decides what that workflow redoes, "
    'not which task is started')
AGENT_CALLS = NotSchedulingState('how the usage gate serves, waits out or settles agent calls; no reserve refusal reads it')
ASKING_PACE = NotSchedulingState(
    "when a lost remote attempt's worker is asked next, which after a restart is at once; every fence is read from the journal")

AGENT_ROSTER = Rebuilt("the operator's agent-host roster file, at every start", RestartTest(
    TESTS + 'test_agent_recovery_harness.py', 'TestRestart::test_a_restarted_harness_places_by_the_roster_file'))

CAPS = Dropped(
    'every account, and every model on it, counts as open until a call finds it capped or its credentials rejected, '
    'so a task the reserve would refuse may start first',
    RatificationRow('inv12-usage-gate-caps-restart-drops-by-design'))

UNRULED = OwnerTask(15817)
PROVIDER_HEALTH = Dropped(
    'the gate restarts closed with an empty window, so dispatch is not throttled until fresh reports trip it', UNRULED)
DEFERRALS = Dropped('a restart ends every workflow waiting out the outage, so none can be taken for the probe', UNRULED)
TEARDOWNS = Dropped("a restart ends every teardown and eviction, and every workflow whose 'blocked' writes they absorb", UNRULED)

RESERVE_OVERRIDE = Rebuilt(
    "the accounts file's reserve block, checked against the orchestrator's tier names at every start", RestartTest(
        TESTS + 'test_reserve_dispatch_hold.py',
        'TestTierNamesAtStartUp::test_c7_an_unknown_tier_makes_the_reserve_inert_and_files_one_escalation'))
CONTESTED_TASKS = Rebuilt('the pending provenance_conflict escalations', RestartTest(
    TESTS + 'test_harness_already_landed_gate_wiring.py',
    'TestAlreadyLandedDispatchGateArbitrationHoldIsDurable::test_cold_sink_memo_still_withholds_contested_task'))

ENTRIES: Entries = (
    *entries_for(HARNESS, 'Harness', ('_escalation_queue', '_run_id', 'config', 'event_store', 'git_ops'), WIRED),
    *entries_for(HARNESS, 'Harness', ('_merge_worker', 'scheduler'), OTHER_REGISTER),
    *entries_for(HARNESS, 'Harness', (
        '_api_health', '_auto_eval_pair_gate', '_provenance_conflict_sink', '_silent_abstains', 'agent_recovery',
        'usage_gate'), COMPONENT),
    *entries_for(HARNESS, 'Harness', (
        '_landing_rejects', '_park_stop_trip_gate', '_recovery_process_notices', '_recovery_streak_filed_at',
        '_recovery_veto_tracker'), OBSERVED),
    *entries_for(HARNESS, 'Harness', (
        '_recovered_plans', '_recovered_session_config_dirs', '_recovered_sessions'), RECOVERED_WORK),
    *entries_for(HARNESS, 'Harness', ('_action_teardown_tasks',), TEARDOWNS),
    *entries_for(AGENT_POOL, 'AgentPool', ('_is_qualified', '_ledger', '_project_id'), WIRED),
    *entries_for(AGENT_POOL, 'AgentPool', ('hosts',), AGENT_ROSTER),
    *entries_for(AGENT_POOL, 'AgentPool', ('refusal',), OBSERVED),
    *entries_for(AGENT_RECOVERY, 'AgentRecovery', (
        '_escalations', '_ledger', '_live_claimants', '_pacing', '_publisher', '_revoked_hosts', '_transport'), WIRED),
    *entries_for(AGENT_RECOVERY, 'AgentRecovery', ('_turns',), PROCESS),
    *entries_for(AGENT_RECOVERY, 'AgentRecovery', ('_cleared', '_closed'), OBSERVED),
    *entries_for(AGENT_RECOVERY, 'AgentRecovery', ('_paces',), ASKING_PACE),
    *entries_for(ABSTAIN_MEMO, 'SilentAbstainMemo', ('_max_entries',), WIRED),
    *entries_for(ABSTAIN_MEMO, 'SilentAbstainMemo', ('_entries', '_main_sha'), CACHE),
    *entries_for(API_HEALTH_POLICY, 'ApiHealthPolicy', (
        '_config', '_gate', '_general_run_slots', '_on_report', '_recheck_wait', '_wall_clock'), WIRED),
    *entries_for(API_HEALTH_POLICY, 'ApiHealthPolicy', ('_reported',), PROCESS),
    *entries_for(API_HEALTH_POLICY, 'ApiHealthPolicy', ('_deferring',), DEFERRALS),
    *entries_for(AUTO_EVAL_PAIR, None, ('_ADDS_NOTHING_BY_CONTAINMENT',), CONSTANT),
    *entries_for(AUTO_EVAL_PAIR, 'AutoEvalPairGate', (
        '_branch_adds_nothing', '_commit_committed_at', '_delivered_checks_block', '_done_flip_vetoed', '_main_sha',
        '_mark_found_on_main', '_read_task'), WIRED),
    *entries_for(AUTO_EVAL_PAIR, 'AutoEvalPairGate', ('_abstained',), CACHE),
    *entries_for(PROVENANCE_CONFLICT, 'ProvenanceConflictSink', ('escalation_queue',), WIRED),
    *entries_for(PROVENANCE_CONFLICT, 'ProvenanceConflictSink', ('_hold_logged',), OBSERVED),
    *entries_for(PROVENANCE_CONFLICT, 'ProvenanceConflictSink', ('_memo',), CONTESTED_TASKS),
    *entries_for(RESERVE_DISPATCH_HOLD, None, ('query_warnings',), COMPONENT),
    *entries_for(RESERVE_DISPATCH_HOLD, 'QueryWarningThrottle', ('warned_at',), OBSERVED),
    *entries_for(API_HEALTH, 'ApiHealthGate', (
        '_cost_store', '_monotonic_clock', '_project_id', '_run_id', '_wall_clock', 'close_after_successes',
        'failure_rate_threshold', 'min_distinct_tasks', 'min_failures', 'window_secs'), WIRED),
    *entries_for(API_HEALTH, 'ApiHealthGate', ('_last_report_monotonic',), OBSERVED),
    *entries_for(API_HEALTH, 'ApiHealthGate', ('_samples', '_state'), PROVIDER_HEALTH),
    *entries_for(ACCOUNT_STATE, 'AccountState', ('name', 'token'), WIRED),
    *entries_for(ACCOUNT_STATE, 'AccountState', ('phase', 'probe_count', 'resets_at', 'scope_caps'), CAPS),
    *entries_for(ACCOUNT_STATE, 'AccountState', (
        'auth_failed_at', 'near_cap', 'pause_started_at', 'probe_spawn_failures'), OBSERVED),
    *entries_for(ACCOUNT_STATE, 'AccountState', (
        'auth_reprobe_task', 'probe_hold_timer', 'reprobe_lock', 'resume_task'), PROCESS),
    *entries_for(ACCOUNT_STATE, 'AccountState', ('generation',), AGENT_CALLS),
    *entries_for(USAGE_GATE, 'UsageGate', (
        '_config', '_cost_store', '_probe_config_dirs', '_project_id', '_reserve_clock', '_run_id'), WIRED),
    *entries_for(USAGE_GATE, 'UsageGate', ('_accounts',), COMPONENT),
    *entries_for(USAGE_GATE, 'UsageGate', ('_reserve_override',), RESERVE_OVERRIDE),
    *entries_for(USAGE_GATE, 'UsageGate', (
        '_background_tasks', '_lock', '_shutting_down', '_sighup_handler_installed'), PROCESS),
    *entries_for(USAGE_GATE, 'UsageGate', (
        '_cumulative_cost', '_open', '_reserve_waits', '_reserve_wake', '_scope_caps'), AGENT_CALLS),
    *entries_for(USAGE_GATE, 'UsageGate', (
        '_last_account_name', '_park_last_logged_at', '_park_started_at', '_park_waiters', '_pause_started_at',
        '_paused_reason', '_probe_infra_fault', '_reserve_drift_noted_for', '_total_pause_secs'), OBSERVED),
)
