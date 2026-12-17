"""The layering guard of the CLI result, transcript, argv, account and runner leaves (S20 β-θ; PRD B3 and B17).

The result leaf (``shared.cli_result``), the invocation classifier
(``shared.invocation_outcome``), the failure projection
(``shared.agent_failure``), the transcript leaf (``shared.transcript``), the
argv leaf (``shared.claude_argv``), the usage gate and its three leaves (the
account vocabulary ``shared.account_state``, the probe
``shared.account_probe`` and the scope-cap overlay ``shared.scope_caps``,
S20 ε), and the runner leaf (``shared.claude_runner``, S20 θ) sit BELOW
``shared.cli_invoke``: importing any of them must not load it.  The runner
leaf loads no loop or gate module either: ``shared.cli_invoke`` keeps only
the retry state machine and binds the runner's ``invoke_claude_agent`` as
its default dispatcher.  Nor may a module of that set hide an import of a
first-party module inside a function body, which is how the old
cli_invoke <-> invocation_outcome cycle stayed out of sight.  The argv leaf
also sits beside, not above, the result and transcript leaves (D7): it loads
neither.

B17 governs the transitional re-export block in ``shared.cli_invoke`` (D8):
every name in it resolves to its new home's identical object, and the files
still importing or patching a moved name through ``shared.cli_invoke`` are
exactly the allow-lists below, each entry owned by the leaf that repoints it.
The lists only shrink; ο3 (task 9898) empties them and deletes the block.
"""

from __future__ import annotations

import functools
import sys
from pathlib import Path

import pytest
from _layering_scan import (
    OMICRON1,
    OMICRON2,
    OMICRON3,
    XI1,
    XI2,
    XI3,
    XI4,
    MovedNameUse,
    Owner,
    allowlist_failures,
    function_local_first_party_imports,
    moved_name_uses,
    reexport_block_names,
    resolve,
    source_path,
    tracked_python_files,
)

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from shared.testing_own_time import run_on_own_time

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]


_REPO_ROOT = Path(__file__).resolve().parents[2]
OLD_MODULE = 'shared.cli_invoke'

#: Importing shared.agent_failure in a fresh interpreter took 0.14 s of CPU
#: (0.47 s wall) at host loadavg ~208; bounded by the child's own time.
_PROBE_OWN_TIME_BUDGET_SECS = 60.0

#: The modules below cli_invoke: importing one must leave it unloaded.
LOWER_MODULES = (
    'shared.invocation_outcome',
    'shared.cli_result',
    'shared.agent_failure',
    'shared.transcript',
    'shared.transcript_archive',
    'shared.claude_argv',
    # usage_gate imports the binary spec from the argv leaf since S20 δ.
    'shared.usage_gate',
    # S20 ε: the account vocabulary, probe and scope-cap leaves.
    'shared.account_state',
    'shared.account_probe',
    'shared.scope_caps',
    # S20 θ: the runner leaf.
    'shared.claude_runner',
)

#: The modules whose function bodies may not import a first-party module.
NO_FUNCTION_LOCAL_IMPORT_MODULES = (
    'shared.cli_result',
    'shared.invocation_outcome',
    'shared.agent_failure',
    'shared.cli_invoke',
    'shared.transcript',
    'shared.transcript_archive',
    'shared.claude_argv',
    'shared.usage_gate',
    'shared.account_state',
    'shared.account_probe',
    'shared.scope_caps',
    'shared.claude_runner',
)

#: (file name, imported module) pairs still imported inside a function, each
#: with the task that hoists it.  S20 ε hoisted the last one, cli_invoke's
#: import of usage_gate.  The table only shrinks: an entry that no longer
#: occurs fails.
FUNCTION_LOCAL_EXCEPTIONS: dict[tuple[str, str], Owner] = {}


# ── B3: the cycle is gone ────────────────────────────────────────────────────


@pytest.mark.parametrize('module', LOWER_MODULES)
def test_importing_a_lower_module_does_not_load_cli_invoke(module: str) -> None:
    probe = f'import sys, {module}; print("shared.cli_invoke" in sys.modules)'
    completed = run_on_own_time([sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == 'False', (
        f'importing {module} loads shared.cli_invoke: it must sit below it'
    )


#: The result and transcript modules the argv leaf must not load (D7).
ARGV_LEAF_FORBIDDEN = ('shared.cli_result', 'shared.invocation_outcome', 'shared.transcript')


def test_the_argv_leaf_loads_no_result_or_transcript_module() -> None:
    probe = (
        'import sys, shared.claude_argv; '
        f'print(sorted(m for m in {ARGV_LEAF_FORBIDDEN!r} if m in sys.modules))'
    )
    completed = run_on_own_time([sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == '[]', (
        f'importing shared.claude_argv loads {completed.stdout.strip()}: '
        'the argv leaf imports neither the result nor the transcript leaf'
    )


#: The loop and gate modules the runner leaf must not load (D7): of the S20
#: set it imports the result, argv and transcript leaves only.
RUNNER_LEAF_FORBIDDEN = (
    'shared.cli_invoke',
    'shared.usage_gate',
    'shared.invocation_outcome',
    'shared.agent_failure',
    'shared.account_state',
)


def test_the_runner_leaf_loads_no_loop_or_gate_module() -> None:
    probe = (
        'import sys, shared.claude_runner; '
        f'print(sorted(m for m in {RUNNER_LEAF_FORBIDDEN!r} if m in sys.modules))'
    )
    completed = run_on_own_time([sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == '[]', (
        f'importing shared.claude_runner loads {completed.stdout.strip()}: '
        'the runner leaf imports no loop or gate module'
    )


def test_the_loop_default_dispatcher_is_the_runners() -> None:
    import shared.claude_runner as claude_runner
    import shared.cli_invoke as cli_invoke

    assert cli_invoke.invoke_claude_agent is claude_runner.invoke_claude_agent


def test_no_function_local_first_party_import() -> None:
    violations: list[str] = []
    seen: set[tuple[str, str]] = set()
    for module in NO_FUNCTION_LOCAL_IMPORT_MODULES:
        path = source_path(module)
        for found in function_local_first_party_imports(path.read_text()):
            key = (path.name, found.module)
            seen.add(key)
            if key not in FUNCTION_LOCAL_EXCEPTIONS:
                violations.append(
                    f'{path}:{found.line} imports {found.module} inside a function; '
                    'import it at module level'
                )
    stale = [
        f'{name} no longer imports {imported} inside a function: delete its '
        f'FUNCTION_LOCAL_EXCEPTIONS entry (owner {owner.label}, task {owner.task_id})'
        for (name, imported), owner in FUNCTION_LOCAL_EXCEPTIONS.items()
        if (name, imported) not in seen
    ]
    assert not violations + stale, '\n'.join(violations + stale)


# ── B17: governed transitional re-exports (D8) ──────────────────────────────

#: Each name the re-export block in shared.cli_invoke keeps importable, mapped
#: to the dotted path of the object it must be.
MOVED: dict[str, str] = {
    'AgentResult': 'shared.cli_result.AgentResult',
    'SubprocessResult': 'shared.cli_result.SubprocessResult',
    'parse_claude_output': 'shared.cli_result.parse_claude_output',
    'parse_claude_cli_output': 'shared.cli_result.parse_claude_cli_output',
    'is_zero_output_timeout': 'shared.cli_result.is_zero_output_timeout',
    'is_timed_out_with_progress': 'shared.cli_result.is_timed_out_with_progress',
    'is_server_error_status': 'shared.cli_result.is_server_error_status',
    'is_cli_invocation_rejected': 'shared.cli_result.is_cli_invocation_rejected',
    'is_resume_rejected': 'shared.cli_result.is_resume_rejected',
    'classify_cap_kill': 'shared.cli_result.classify_cap_kill',
    'BUDGET_EXHAUSTED_SUBTYPE': 'shared.cli_result.CliSubtype.ERROR_MAX_BUDGET_USD',
    # Defined in the transcript leaf since S20 γ; cli_result imports it from there.
    '_SCHEMA_OUTPUT_TOOL': 'shared.transcript.SCHEMA_OUTPUT_TOOL',
    'AgentFailureClass': 'shared.agent_failure.AgentFailureClass',
    'AgentFailureKind': 'shared.agent_failure.AgentFailureKind',
    'build_failure_message': 'shared.agent_failure.build_failure_message',
    'classify_agent_failure': 'shared.agent_failure.classify_agent_failure',
    # S20 γ: the transcript leaf
    'transcript_exists': 'shared.transcript.transcript_exists',
    'read_transcript_records': 'shared.transcript.read_transcript_records',
    'count_transcript_turns': 'shared.transcript.count_transcript_turns',
    'startup_complete_for_session': 'shared.transcript.startup_complete_for_session',
    'note_unreadable_transcript': 'shared.transcript.note_unreadable_transcript',
    'detect_ended_awaiting_background': 'shared.transcript.detect_ended_awaiting_background',
    'detect_transcript_model_id': 'shared.transcript.detect_transcript_model_id',
    'detect_resumable_progress': 'shared.transcript.detect_resumable_progress',
    'resumable_progress_for_session': 'shared.transcript.resumable_progress_for_session',
    'ended_awaiting_background_for_session': (
        'shared.transcript.ended_awaiting_background_for_session'
    ),
    'transcript_model_id_for_session': 'shared.transcript.transcript_model_id_for_session',
    'TranscriptEvidence': 'shared.transcript.TranscriptEvidence',
    'transcript_evidence': 'shared.transcript.transcript_evidence',
    'transcript_evidence_for_session': 'shared.transcript.transcript_evidence_for_session',
    # S20 δ: the argv leaf
    'claude_binary_spec': 'shared.claude_argv.claude_binary_spec',
    'resolve_claude_binary': 'shared.claude_argv.resolve_claude_binary',
    'build_claude_argv': 'shared.claude_argv.build_claude_argv',
    'no_mcp_servers_config': 'shared.claude_argv.no_mcp_servers_config',
    'apply_spawn_env': 'shared.claude_argv.apply_spawn_env',
    'require_non_blank_prompt': 'shared.claude_argv.require_non_blank_prompt',
    # S20 θ: the runner leaf's public names (invoke_claude_agent stays bound
    # in cli_invoke as the loop's default dispatcher, so a patch of it there
    # still takes effect and it is not a moved name).
    'run_cli_subprocess': 'shared.claude_runner.run_cli_subprocess',
    'CliRunner': 'shared.claude_runner.CliRunner',
    'ArgvWrapper': 'shared.claude_runner.ArgvWrapper',
    'TranscriptWatch': 'shared.claude_runner.TranscriptWatch',
}

#: The modules the block's redundant-alias imports come from.
HOME_MODULES = frozenset({
    'shared.cli_result', 'shared.agent_failure', 'shared.transcript', 'shared.claude_argv',
    'shared.claude_runner',
})

#: Files still importing a moved name through shared.cli_invoke (an import,
#: or attribute access on a module alias), keyed by repo-relative path.
#: Owners are the PRD's leaf file lists
#: (plans/review-all-s20-cli-invocation-and-usage-gate-prd.md, decomposition
#: plan); a file that postdates them takes its directory's leaf.
IMPORT_ALLOWLIST: dict[str, Owner] = {
    # shared tests (ξ1)
    'shared/tests/_capacity_skip.py': XI1,
    'shared/tests/_cross_account_evidence.py': XI1,
    'shared/tests/_usage_gate_test_helpers.py': XI1,
    'shared/tests/startup_completion_fixtures.py': XI1,
    'shared/tests/test_api_refusal.py': XI1,
    'shared/tests/test_auth_failed.py': XI1,
    'shared/tests/test_cap_retry.py': XI1,
    # Imports TranscriptWatch through cli_invoke (S20 θ moved it).
    'shared/tests/test_cap_retry_mcp_connect_handoff.py': XI1,
    'shared/tests/test_cap_retry_attempt_verdict.py': XI1,
    'shared/tests/test_cap_retry_cost_rows.py': XI1,
    'shared/tests/test_cap_retry_dispatch_provenance.py': XI1,
    'shared/tests/test_cap_retry_prompt_builder.py': XI1,
    'shared/tests/test_cap_retry_resume_opt_out.py': XI1,
    'shared/tests/test_cap_retry_session_start.py': XI1,
    'shared/tests/test_cap_scan_successful_output.py': XI1,
    'shared/tests/test_capacity_skip.py': XI1,
    'shared/tests/test_claude_executable.py': XI1,
    'shared/tests/test_cli_input_rejected.py': XI1,
    'shared/tests/test_cli_invoke_agentic_turns.py': XI1,
    'shared/tests/test_cli_invoke_background.py': XI1,
    'shared/tests/test_cli_invoke_integration.py': XI1,
    'shared/tests/test_cli_invoke_mcp_scope_forwarding.py': XI1,
    'shared/tests/test_cli_invoke_parse_output.py': XI1,
    'shared/tests/test_cli_invoke_sandbox_wrap.py': XI1,
    'shared/tests/test_cli_invoke_session_cost.py': XI1,
    'shared/tests/test_cli_invoke_watchdog_group_kill.py': XI1,
    'shared/tests/test_cli_runner.py': XI1,
    'shared/tests/test_cross_account_evidence.py': XI1,
    'shared/tests/test_failover_integration.py': XI1,
    'shared/tests/test_invocation_outcome.py': XI1,
    'shared/tests/test_invocation_outcome_boundary.py': XI1,
    'shared/tests/test_liveness_boundary_gate.py': XI1,
    'shared/tests/test_mcp_server_unregistered.py': XI1,
    'shared/tests/test_model_not_found.py': XI1,
    'shared/tests/test_park_free_invocation.py': XI1,
    'shared/tests/test_parse_claude_output_resumed.py': XI1,
    'shared/tests/test_probe_loop.py': XI1,
    'shared/tests/test_resume_rejection.py': XI1,
    'shared/tests/test_server_error.py': XI1,
    'shared/tests/test_startup_completion_fixtures.py': XI1,
    'shared/tests/test_sysprompt_digest.py': XI1,
    'shared/tests/test_transcript_archive.py': XI1,
    'shared/tests/test_usage_gate.py': XI1,
    'shared/tests/test_usage_gate_exhaustive.py': XI1,
    'shared/tests/test_usage_gate_scope_attribution.py': XI1,
    'shared/tests/test_usage_gate_scope_boundary.py': XI1,
    'shared/tests/test_usage_gate_test_helpers.py': XI1,
    'shared/tests/test_watchdog_two_regime_grace.py': XI1,
    # fused-memory, scripts and tests/scripts outside ο1 (ξ2)
    'fused-memory/scripts/probe_schema_max_turns.py': XI2,
    'fused-memory/src/fused_memory/maintenance/link_adjudicator.py': XI2,
    'fused-memory/src/fused_memory/maintenance/overtaken_claim_adjudicator.py': XI2,
    'fused-memory/src/fused_memory/middleware/pack_judge.py': XI2,
    'fused-memory/src/fused_memory/middleware/path_scope_adjudicator.py': XI2,
    'fused-memory/src/fused_memory/models/invocation_ledger.py': XI2,
    'fused-memory/src/fused_memory/reconciliation/agent_loop.py': XI2,
    'fused-memory/src/fused_memory/reconciliation/judge.py': XI2,
    'fused-memory/tests/_invocation_tokens.py': XI2,
    'fused-memory/tests/_pack_sweep_fixtures.py': XI2,
    'fused-memory/tests/reconciliation/stubbed_stage_cli.py': XI2,
    'fused-memory/tests/reconciliation/test_cli_stage_runner_cutover.py': XI2,
    'fused-memory/tests/reconciliation/test_cli_stage_runner_ledger.py': XI2,
    'fused-memory/tests/reconciliation/test_cli_stage_runner_sandbox.py': XI2,
    'fused-memory/tests/reconciliation/test_recon_cli_context.py': XI2,
    'fused-memory/tests/reconciliation/test_stage_agent_outcome.py': XI2,
    'fused-memory/tests/reconciliation/test_stage_startup_grace.py': XI2,
    'fused-memory/tests/reconciliation/test_verify_agent_failure.py': XI2,
    'fused-memory/tests/reconciliation/test_verify_cli_invocation.py': XI2,
    'fused-memory/tests/test_agent_loop.py': XI2,
    'fused-memory/tests/test_curator_outage_deferral.py': XI2,
    'fused-memory/tests/test_curator_pool_deferral.py': XI2,
    'fused-memory/tests/test_curator_reserve.py': XI2,
    'fused-memory/tests/test_invocation_ledger.py': XI2,
    'fused-memory/tests/test_judge.py': XI2,
    'fused-memory/tests/test_judge_invocation_record.py': XI2,
    'fused-memory/tests/test_link_adjudicator.py': XI2,
    'fused-memory/tests/test_pack_judge.py': XI2,
    'fused-memory/tests/test_pack_sweep.py': XI2,
    'fused-memory/tests/test_path_scope_adjudicator.py': XI2,
    'fused-memory/tests/test_recon_amend_tool_advertisement.py': XI2,
    'fused-memory/tests/test_targeted.py': XI2,
    'fused-memory/tests/test_task_curator_timeout_evidence.py': XI2,
    'scripts/legibility/session_runner.py': XI2,
    'scripts/probe_dontask_git_write_bypass.py': XI2,
    'scripts/review_model_admission.py': XI2,
    'scripts/sitting/nightly_prepare.py': XI2,
    'scripts/tests/conftest.py': XI2,
    'scripts/tests/test_legibility_nightly.py': XI2,
    'scripts/tests/test_legibility_session_runner.py': XI2,
    'scripts/tests/test_sitting_nightly_prepare.py': XI2,
    'tests/scripts/test_claude_binary_isolation.py': XI2,
    # orchestrator tests no wave-2 task holds, and the zcode/mimo backends (ξ3)
    'orchestrator/src/orchestrator/agents/mimo_backend.py': XI3,
    'orchestrator/src/orchestrator/agents/zcode_backend.py': XI3,
    'orchestrator/tests/_amendment_delivery_scene.py': XI3,
    'orchestrator/tests/_architect_eval_harness.py': XI3,
    'orchestrator/tests/_dispatch_argv.py': XI3,
    'orchestrator/tests/_eval_reader_doubles.py': XI3,
    'orchestrator/tests/_eval_refusal.py': XI3,
    'orchestrator/tests/_info_l0_router_fixtures.py': XI3,
    'orchestrator/tests/_steward_helpers.py': XI3,
    'orchestrator/tests/_steward_shadow_doubles.py': XI3,
    'orchestrator/tests/_task_verify_red_scene.py': XI3,
    'orchestrator/tests/test_agent_cli_guard.py': XI3,
    'orchestrator/tests/test_api_outage_phase1_integration_gate.py': XI3,
    'orchestrator/tests/test_api_outage_phase2_integration_gate.py': XI3,
    'orchestrator/tests/test_eval_architect.py': XI3,
    'orchestrator/tests/test_eval_architect_steps.py': XI3,
    'orchestrator/tests/test_eval_architect_usage_gate.py': XI3,
    'orchestrator/tests/test_eval_cell_terminal_outcome.py': XI3,
    'orchestrator/tests/test_eval_collect_metrics.py': XI3,
    'orchestrator/tests/test_eval_compare_unmeasured.py': XI3,
    'orchestrator/tests/test_eval_diff_threading.py': XI3,
    'orchestrator/tests/test_eval_elo_unmeasured.py': XI3,
    'orchestrator/tests/test_eval_judge_plan_quality.py': XI3,
    'orchestrator/tests/test_eval_measurement.py': XI3,
    'orchestrator/tests/test_eval_pairwise_judge.py': XI3,
    'orchestrator/tests/test_eval_refusal_is_unmeasured.py': XI3,
    'orchestrator/tests/test_eval_shadow_architect_runner.py': XI3,
    'orchestrator/tests/test_eval_shadow_cli.py': XI3,
    'orchestrator/tests/test_eval_shadow_runner.py': XI3,
    'orchestrator/tests/test_eval_spawn_identity.py': XI3,
    'orchestrator/tests/test_eval_steward_shadow.py': XI3,
    'orchestrator/tests/test_invocation_provenance.py': XI3,
    'orchestrator/tests/test_invoke_claude_md.py': XI3,
    'orchestrator/tests/test_invoke_mimo.py': XI3,
    'orchestrator/tests/test_invoke_parsers.py': XI3,
    'orchestrator/tests/test_invoke_runner.py': XI3,
    'orchestrator/tests/test_invoke_zcode.py': XI3,
    'orchestrator/tests/test_landed_test_llm.py': XI3,
    'orchestrator/tests/test_lane_plan_handoff_gate.py': XI3,
    'orchestrator/tests/test_merger_disposition_verdict.py': XI3,
    'orchestrator/tests/test_merger_failure.py': XI3,
    'orchestrator/tests/test_metrics.py': XI3,
    'orchestrator/tests/test_mimo_backend.py': XI3,
    'orchestrator/tests/test_review_checkpoint_cap.py': XI3,
    'orchestrator/tests/test_review_checkpoint_degraded_outcomes.py': XI3,
    'orchestrator/tests/test_review_checkpoint_dispatch_argv.py': XI3,
    'orchestrator/tests/test_review_checkpoint_merge_scope.py': XI3,
    'orchestrator/tests/test_review_checkpoint_phase1_spawn.py': XI3,
    'orchestrator/tests/test_review_checkpoint_pre_test.py': XI3,
    'orchestrator/tests/test_review_checkpoint_working_tree.py': XI3,
    'orchestrator/tests/test_review_defects_workflow.py': XI3,
    'orchestrator/tests/test_reviewer_failure.py': XI3,
    'orchestrator/tests/test_reviewer_trial_main.py': XI3,
    'orchestrator/tests/test_reviewer_trial_mining.py': XI3,
    'orchestrator/tests/test_reviewer_trial_scorer.py': XI3,
    'orchestrator/tests/test_roles_api_error_guidance.py': XI3,
    'orchestrator/tests/test_routing.py': XI3,
    'orchestrator/tests/test_server_error_failure.py': XI3,
    'orchestrator/tests/test_session_resume_integration_gate.py': XI3,
    'orchestrator/tests/test_shadow_judging.py': XI3,
    'orchestrator/tests/test_shadow_live_boundary.py': XI3,
    'orchestrator/tests/test_shared_output_schema_intact.py': XI3,
    'orchestrator/tests/test_steward_prompt_builder.py': XI3,
    'orchestrator/tests/test_steward_session_mode.py': XI3,
    'orchestrator/tests/test_steward_shadow_hook.py': XI3,
    'orchestrator/tests/test_transcript_archive_producer_hook.py': XI3,
    'orchestrator/tests/test_transcript_archive_startup_sweeper.py': XI3,
    'orchestrator/tests/test_workflow_defect_plan_check.py': XI3,
    'orchestrator/tests/test_workflow_escalation_rulings.py': XI3,
    'orchestrator/tests/test_workflow_mcp_registration_retry.py': XI3,
    'orchestrator/tests/test_workflow_merge_gate_live_plan.py': XI3,
    'orchestrator/tests/test_workflow_metrics.py': XI3,
    'orchestrator/tests/test_workflow_quarantine_review_lineage.py': XI3,
    'orchestrator/tests/test_workflow_review_suggestion_deferral.py': XI3,
    'orchestrator/tests/test_workflow_unmade_grant_edit.py': XI3,
    'orchestrator/tests/test_zcode_backend.py': XI3,
    'orchestrator/tests/test_zero_work_failure.py': XI3,
    # orchestrator tests wave-2 tasks also hold (ξ4)
    'orchestrator/tests/test_architect_all_committed_plan.py': XI4,
    'orchestrator/tests/test_crash_recovery.py': XI4,
    'orchestrator/tests/test_dry_run_unblock.py': XI4,
    'orchestrator/tests/test_eval_boundary_suite.py': XI4,
    'orchestrator/tests/test_eval_mcp_isolation.py': XI4,
    'orchestrator/tests/test_execute_server_error_requeue.py': XI4,
    'orchestrator/tests/test_harness_watcher_supervisor.py': XI4,
    'orchestrator/tests/test_invoke_argv_parity.py': XI4,
    'orchestrator/tests/test_judge_completion_verdict.py': XI4,
    'orchestrator/tests/test_liveness_boundary_gate.py': XI4,
    'orchestrator/tests/test_out_of_band_routing.py': XI4,
    'orchestrator/tests/test_plan_revalidation_skip.py': XI4,
    'orchestrator/tests/test_project_layout_adoption.py': XI4,
    'orchestrator/tests/test_retry_cap.py': XI4,
    'orchestrator/tests/test_reviewer_trial_runner.py': XI4,
    'orchestrator/tests/test_reviewer_verdict_routing.py': XI4,
    'orchestrator/tests/test_shadow_invocation_sandbox.py': XI4,
    'orchestrator/tests/test_simple_task_workflow.py': XI4,
    'orchestrator/tests/test_verdict_servers_integration_gate.py': XI4,
    'orchestrator/tests/test_watcher_rotation_cap_retry.py': XI4,
    'orchestrator/tests/test_workflow_architect_l0_promotion.py': XI4,
    'orchestrator/tests/test_workflow_architect_transient_retry.py': XI4,
    'orchestrator/tests/test_workflow_false_premise.py': XI4,
    'orchestrator/tests/test_workflow_plan_repair_replan.py': XI4,
    'orchestrator/tests/test_workflow_ready_to_merge.py': XI4,
    # fused-memory files wave-2 tasks hold (ο1)
    'fused-memory/src/fused_memory/middleware/task_curator.py': OMICRON1,
    'fused-memory/src/fused_memory/reconciliation/cli_stage_runner.py': OMICRON1,
    'fused-memory/tests/_curator_helpers.py': OMICRON1,
    'fused-memory/tests/test_curation_pipeline.py': OMICRON1,
    'fused-memory/tests/test_curator_corpus_streams.py': OMICRON1,
    'fused-memory/tests/test_stages.py': OMICRON1,
    'fused-memory/tests/test_task_curator.py': OMICRON1,
    'fused-memory/tests/test_ticket_parking.py': OMICRON1,
    # orchestrator production importers (ο2)
    'orchestrator/src/orchestrator/agents/invoke.py': OMICRON2,
    'orchestrator/src/orchestrator/dry_run_unblock.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/architect_eval.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/chatgpt_login.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/compare.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/judge.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/landed_test_llm.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/measurement.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/reviewer_trial/mining.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/reviewer_trial/runner.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/reviewer_trial/scorer.py': OMICRON2,
    # Imports CliRunner and run_cli_subprocess through cli_invoke (S20 θ).
    'orchestrator/src/orchestrator/evals/shadow_judging.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/shadow_architect_runner.py': OMICRON2,
    'orchestrator/src/orchestrator/evals/steward_shadow.py': OMICRON2,
    'orchestrator/src/orchestrator/harness.py': OMICRON2,
    'orchestrator/src/orchestrator/invocation_provenance.py': OMICRON2,
    'orchestrator/src/orchestrator/merger_failure.py': OMICRON2,
    'orchestrator/src/orchestrator/review_checkpoint.py': OMICRON2,
    'orchestrator/src/orchestrator/routing.py': OMICRON2,
    'orchestrator/src/orchestrator/scheduler.py': OMICRON2,
    'orchestrator/src/orchestrator/server_error_failure.py': OMICRON2,
    'orchestrator/src/orchestrator/session_mcp_registration.py': OMICRON2,
    'orchestrator/src/orchestrator/steward.py': OMICRON2,
    'orchestrator/src/orchestrator/workflow.py': OMICRON2,
    'orchestrator/src/orchestrator/zero_work_failure.py': OMICRON2,
    # ο3, which deletes the block itself
    'orchestrator/tests/test_invoke.py': OMICRON3,
    'orchestrator/tests/test_steward.py': OMICRON3,
    # shared.BUDGET_EXHAUSTED_SUBTYPE stays served by the transitional alias
    # in cli_invoke until ο3 deletes it (__init__'s TYPE_CHECKING import).
    'shared/src/shared/__init__.py': OMICRON3,
}

#: Files still patching a moved name, or a runner global (RUNNER_ONLY),
#: through shared.cli_invoke.  S20 θ moved the runner and repointed every such
#: patch, including the three γ and δ left here, to shared.claude_runner.
PATCH_ALLOWLIST: dict[str, Owner] = {}


_EXCLUDED = frozenset({
    'shared/src/shared/cli_invoke.py',
    'shared/tests/test_cli_invoke_layering.py',  # its fixtures name moved targets
    'shared/tests/test_layering_scan.py',  # the kit's fixtures spell cli_invoke targets
})


#: Names the runner's functions read that cli_invoke ALSO binds on its own
#: (an import of its own, not a re-export in MOVED).  A patch of
#: ``shared.cli_invoke.<name>`` for one of these is right when it aims at the
#: loop's read (test_cli_input_rejected.py patches the loop's ``datetime``) and
#: a silent no-op when it aims at the runner's, and no static scan can tell
#: which.  So _runner_only leaves them out, B17 does not cover them, and a
#: runner test patches them through ``shared.claude_runner``.  The set is
#: pinned so the gap stays visible: a runner change that reads one more name
#: cli_invoke also binds fails
#: test_the_names_the_runner_shares_with_the_loop_are_pinned until it is
#: added here.
SHARED_WITH_THE_LOOP = frozenset({
    'AGENT_ENDPOINT_VARS', 'UTC', 'asyncio', 'contextlib', 'datetime', 'logger',
    'sysprompt_sha', 'time',
})


def _names_read_by_functions(module) -> set[str]:
    """Every global or attribute name read inside *module*'s functions and classes.

    Module-level code is skipped: its ``co_names`` are the module's own
    import and binding statements, not reads by the runner's code.
    """
    import types

    code = compile(Path(module.__file__).read_text(encoding='utf-8'), module.__file__, 'exec')
    names: set[str] = set()

    def walk(co: types.CodeType, top: bool) -> None:
        if not top:
            names.update(co.co_names)
        for const in co.co_consts:
            if isinstance(const, types.CodeType):
                walk(const, False)

    walk(code, True)
    return names


@functools.cache
def _runner_only() -> dict[str, str]:
    """Every name the runner leaf binds that cli_invoke does not, mapped to its home.

    Derived from the two modules' namespaces, so it cannot drift when the
    runner gains or loses a global (B17): a patch of
    ``shared.cli_invoke.<name>`` for one of these would raise AttributeError
    after θ, and re-exporting it would turn that into a silent no-op.

    Names bound in BOTH modules are out of scope by design: see
    SHARED_WITH_THE_LOOP, which pins the ones the runner reads.
    """
    import shared.claude_runner as claude_runner
    import shared.cli_invoke as cli_invoke

    return {
        name: f'shared.claude_runner.{name}'
        for name in vars(claude_runner)
        if not (name.startswith('__') and name.endswith('__')) and name not in vars(cli_invoke)
    }


def _scanned_names() -> dict[str, str]:
    return {**MOVED, **_runner_only()}


@functools.cache
def _live_uses() -> tuple[MovedNameUse, ...]:
    """Every moved-name use in the tracked tree; computed once per session."""
    leaf = OLD_MODULE.rpartition('.')[2]
    uses: list[MovedNameUse] = []
    for path in tracked_python_files(_REPO_ROOT):
        if path in _EXCLUDED:
            continue
        source = (_REPO_ROOT / path).read_text(encoding='utf-8', errors='replace')
        if leaf not in source:
            continue
        uses.extend(moved_name_uses(path, source, old_module=OLD_MODULE, moved=_scanned_names()))
    return tuple(uses)


def test_every_moved_name_is_its_homes_object() -> None:
    import shared.cli_invoke as cli_invoke

    block = reexport_block_names(source_path(OLD_MODULE).read_text(), HOME_MODULES, MOVED)
    assert block == set(MOVED), (
        'the re-export block in shared/src/shared/cli_invoke.py and MOVED disagree'
    )
    not_identical = [
        f'shared.cli_invoke.{name} is not {home}'
        for name, home in MOVED.items()
        if getattr(cli_invoke, name) is not resolve(home)
    ]
    assert not not_identical, '\n'.join(not_identical)


def test_moved_name_importers_are_exactly_the_allowlist() -> None:
    uses = [u for u in _live_uses() if u.kind == 'import']
    failures = allowlist_failures(uses, IMPORT_ALLOWLIST, 'IMPORT_ALLOWLIST', old_module=OLD_MODULE)
    assert not failures, '\n'.join(failures)


def test_moved_name_patchers_are_exactly_the_allowlist() -> None:
    uses = [u for u in _live_uses() if u.kind == 'patch']
    failures = allowlist_failures(uses, PATCH_ALLOWLIST, 'PATCH_ALLOWLIST', old_module=OLD_MODULE)
    assert not failures, '\n'.join(failures)


def test_import_and_patch_owners_agree() -> None:
    """A path in both allow-lists is owned by the same leaf in each."""
    split = sorted(
        path for path in set(IMPORT_ALLOWLIST) & set(PATCH_ALLOWLIST)
        if IMPORT_ALLOWLIST[path] != PATCH_ALLOWLIST[path]
    )
    assert not split, f'paths owned by one leaf for imports and another for patches: {split}'


def test_the_names_the_runner_shares_with_the_loop_are_pinned() -> None:
    """The names _runner_only cannot cover are exactly SHARED_WITH_THE_LOOP."""
    import shared.claude_runner as claude_runner
    import shared.cli_invoke as cli_invoke

    shared_reads = {
        name for name in _names_read_by_functions(claude_runner)
        if not (name.startswith('__') and name.endswith('__'))
        and name in vars(claude_runner) and name in vars(cli_invoke) and name not in MOVED
    }
    assert shared_reads == SHARED_WITH_THE_LOOP, (
        'the runner reads a name cli_invoke also binds, and B17 cannot see a patch of it '
        'through shared.cli_invoke; update SHARED_WITH_THE_LOOP. '
        f'added={sorted(shared_reads - SHARED_WITH_THE_LOOP)} '
        f'removed={sorted(SHARED_WITH_THE_LOOP - shared_reads)}'
    )


def test_a_runner_patch_through_cli_invoke_is_named_with_its_home() -> None:
    """B17's own example: a runner global patched through cli_invoke is reported."""
    uses = moved_name_uses(
        'fixture.py', "patch('shared.cli_invoke.terminate_process_group')\n",
        old_module=OLD_MODULE, moved=_scanned_names(),
    )
    assert [(u.kind, u.name, u.home) for u in uses] == [
        ('patch', 'terminate_process_group', 'shared.claude_runner.terminate_process_group'),
    ]
    failures = allowlist_failures(uses, PATCH_ALLOWLIST, 'PATCH_ALLOWLIST', old_module=OLD_MODULE)
    assert any(
        'fixture.py' in f and 'shared.claude_runner.terminate_process_group' in f for f in failures
    ), failures
