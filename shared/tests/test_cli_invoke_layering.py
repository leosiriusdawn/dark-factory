"""The layering guard of the CLI result, transcript and argv leaves (S20 β, γ and δ; PRD B3 and B17).

The result leaf (``shared.cli_result``), the invocation classifier
(``shared.invocation_outcome``), the failure projection
(``shared.agent_failure``), the transcript leaf (``shared.transcript``) and the
argv leaf (``shared.claude_argv``) sit BELOW ``shared.cli_invoke``: importing
any of them must not load it.  Nor may a module of that set hide an import of a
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

import ast
import functools
import importlib
import importlib.util
import re
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import NamedTuple

import pytest

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from shared.testing_own_time import run_on_own_time

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]


class Owner(NamedTuple):
    """The leaf task that removes an allow-list entry."""

    label: str
    task_id: int


EPSILON = Owner('ε', 9804)
XI1 = Owner('ξ1', 9870)
XI2 = Owner('ξ2', 9872)
XI3 = Owner('ξ3', 9875)
XI4 = Owner('ξ4', 9878)
OMICRON1 = Owner('ο1', 9893)
OMICRON2 = Owner('ο2', 9896)
OMICRON3 = Owner('ο3', 9898)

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
)

#: (file name, imported module) pairs still imported inside a function, each
#: with the task that hoists it.  usage_gate no longer imports cli_invoke
#: (S20 δ), so cli_invoke's import of usage_gate can go module-level; ε
#: hoists it.  The table only shrinks: an entry that no longer occurs fails.
FUNCTION_LOCAL_EXCEPTIONS: dict[tuple[str, str], Owner] = {
    ('cli_invoke.py', 'shared.usage_gate'): EPSILON,
}


class FunctionLocalImport(NamedTuple):
    line: int
    module: str


def _imported_modules(node: ast.Import | ast.ImportFrom) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if node.level:
        # A relative import inside the shared package is first-party.
        base = 'shared' + (f'.{node.module}' if node.module else '')
    else:
        base = node.module or ''
    if base == 'shared':
        return [f'shared.{alias.name}' for alias in node.names]
    return [base]


def function_local_first_party_imports(source: str) -> list[FunctionLocalImport]:
    """Each ``shared`` import nested in a function or method body of *source*.

    Module-level ``try``/``except`` and ``if TYPE_CHECKING`` blocks are not
    function bodies, so their imports are not reported.
    """
    found: list[FunctionLocalImport] = []

    def visit(node: ast.AST, in_function: bool) -> None:
        for child in ast.iter_child_nodes(node):
            if in_function and isinstance(child, (ast.Import, ast.ImportFrom)):
                found.extend(
                    FunctionLocalImport(child.lineno, module)
                    for module in _imported_modules(child)
                    if module == 'shared' or module.startswith('shared.')
                )
            nested = isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda))
            visit(child, in_function or nested)

    visit(ast.parse(source), in_function=False)
    return found


def _source_path(module: str) -> Path:
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.origin is not None, f'{module} does not exist'
    return Path(spec.origin)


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


def test_no_function_local_first_party_import() -> None:
    violations: list[str] = []
    seen: set[tuple[str, str]] = set()
    for module in NO_FUNCTION_LOCAL_IMPORT_MODULES:
        path = _source_path(module)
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


class TestFunctionLocalScanner:
    def test_function_body_import_is_found(self) -> None:
        source = 'def f():\n    from shared.cli_invoke import AgentResult\n'
        assert function_local_first_party_imports(source) == [
            FunctionLocalImport(2, 'shared.cli_invoke'),
        ]

    def test_method_and_nested_block_imports_are_found(self) -> None:
        source = (
            'class C:\n'
            '    def m(self):\n'
            '        if True:\n'
            '            import shared.usage_gate\n'
            '            from shared import cost_store\n'
        )
        assert function_local_first_party_imports(source) == [
            FunctionLocalImport(4, 'shared.usage_gate'),
            FunctionLocalImport(5, 'shared.cost_store'),
        ]

    def test_module_level_blocks_are_not_function_local(self) -> None:
        source = (
            'from typing import TYPE_CHECKING\n'
            'import shared.cli_result\n'
            'try:\n'
            '    from shared.vllm_bridge import VllmBridge\n'
            'except ImportError:\n'
            '    VllmBridge = None\n'
            'if TYPE_CHECKING:\n'
            '    from shared.usage_gate import UsageGate\n'
        )
        assert function_local_first_party_imports(source) == []

    def test_third_party_import_in_a_function_is_not_reported(self) -> None:
        source = 'def f():\n    import json\n    from pathlib import Path\n'
        assert function_local_first_party_imports(source) == []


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
}

#: The modules the block's redundant-alias imports come from.
HOME_MODULES = frozenset({
    'shared.cli_result', 'shared.agent_failure', 'shared.transcript', 'shared.claude_argv',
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
    'shared/tests/test_cli_invoke.py': XI1,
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

#: Files still patching a moved name through shared.cli_invoke.  None was
#: measured when the block landed; S20 γ's transcript names added two, which
#: ξ1 repoints once θ's runner seam lands, and S20 δ's argv names one more.
PATCH_ALLOWLIST: dict[str, Owner] = {
    # Intercepts _invoke_claude's build_claude_argv call, which resolves the
    # name in cli_invoke's globals until θ moves _invoke_claude.
    'shared/tests/test_cli_input_rejected.py': XI1,
    # Patches startup_complete_for_session at the runner's call site.
    'shared/tests/test_watchdog_two_regime_grace.py': XI1,
    # Spies on the runner's direct read_transcript_records reads to tell the
    # MCP watch's reads from turn polls; only a runner seam (θ) can replace it.
    'shared/tests/test_watchdog_mcp_connect_kill.py': XI1,
}


class MovedNameUse(NamedTuple):
    path: str
    line: int
    name: str
    home: str
    kind: str
    """'import' (an import or a module-alias attribute) or 'patch'."""

    def describe(self) -> str:
        verb = 'patches' if self.kind == 'patch' else 'imports'
        return (
            f'{self.path}:{self.line} {verb} {self.name} through shared.cli_invoke; '
            f'use its home, {self.home}'
        )


_PATCH_CALLS = frozenset({'setattr', 'delattr', 'object'})


def _dotted(node: ast.expr) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _dotted(node.value)
        return None if base is None else f'{base}.{node.attr}'
    return None


def _call_name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def moved_name_uses(
    path: str, source: str, *, old_module: str, moved: Mapping[str, str],
) -> list[MovedNameUse]:
    """Each use in *source* of a *moved* name through *old_module*.

    Three shapes, at any depth (function bodies and TYPE_CHECKING blocks
    included): ``from <old_module> import <name>``; ``<alias>.<name>`` where
    the alias is bound to *old_module* (``import a.b as m``, ``from a import
    b [as m]``, or the bare dotted path); and a patch target, either a string
    constant naming ``<old_module>.<name>[.attr]`` or a
    setattr/delattr/patch.object call on an alias with *name* as a string.
    Module-level so ε can lift it for the usage_gate guard.
    """
    nodes = list(ast.walk(ast.parse(source)))
    package, _, leaf = old_module.rpartition('.')
    aliases: set[str] = set()
    uses: list[MovedNameUse] = []

    def use(node: ast.AST, name: str, kind: str) -> None:
        uses.append(MovedNameUse(path, getattr(node, 'lineno', 0), name, moved[name], kind))

    for node in nodes:
        if isinstance(node, ast.Import):
            aliases.update(a.asname for a in node.names if a.name == old_module and a.asname)
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            if node.module == old_module:
                for alias in node.names:
                    if alias.name in moved:
                        use(node, alias.name, 'import')
            elif node.module == package:
                aliases.update(a.asname or a.name for a in node.names if a.name == leaf)

    def is_old_module(expr: ast.expr) -> bool:
        dotted = _dotted(expr)
        return dotted == old_module or (isinstance(expr, ast.Name) and expr.id in aliases)

    target = re.compile(
        rf'{re.escape(old_module)}\.({"|".join(map(re.escape, sorted(moved)))})(\.[A-Za-z_]\w*)*'
    )
    for node in nodes:
        if isinstance(node, ast.Attribute) and node.attr in moved and is_old_module(node.value):
            use(node, node.attr, 'import')
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            match = target.fullmatch(node.value)
            if match:
                use(node, match.group(1), 'patch')
        elif (
            isinstance(node, ast.Call)
            and _call_name(node.func) in _PATCH_CALLS
            and len(node.args) >= 2
            and is_old_module(node.args[0])
            and isinstance(node.args[1], ast.Constant)
            and isinstance(patched := node.args[1].value, str)
            and patched in moved
        ):
            use(node, patched, 'patch')
    return uses


def _resolve(dotted: str) -> object:
    parts = dotted.split('.')
    for cut in range(len(parts), 0, -1):
        try:
            obj: object = importlib.import_module('.'.join(parts[:cut]))
        except ImportError:
            continue
        for attr in parts[cut:]:
            obj = getattr(obj, attr)
        return obj
    raise ImportError(dotted)


def _reexport_block_names() -> set[str]:
    """The block's names, read from cli_invoke.py's module-level statements."""
    names: set[str] = set()
    for node in ast.parse(_source_path(OLD_MODULE).read_text()).body:
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module in HOME_MODULES:
            names.update(a.name for a in node.names if a.asname == a.name)
        elif isinstance(node, ast.Assign):
            names.update(t.id for t in node.targets if isinstance(t, ast.Name) and t.id in MOVED)
    return names


def _tracked_python_files() -> list[str]:
    listed = subprocess.run(
        ['git', '-C', str(_REPO_ROOT), 'ls-files', '-z', '*.py'],
        capture_output=True, text=True, check=True,
    )
    return sorted(path for path in listed.stdout.split('\0') if path)


_EXCLUDED = frozenset({
    'shared/src/shared/cli_invoke.py',
    'shared/tests/test_cli_invoke_layering.py',  # its fixtures name moved targets
})


@functools.cache
def _live_uses() -> tuple[MovedNameUse, ...]:
    """Every moved-name use in the tracked tree; computed once per session."""
    leaf = OLD_MODULE.rpartition('.')[2]
    uses: list[MovedNameUse] = []
    for path in _tracked_python_files():
        if path in _EXCLUDED:
            continue
        source = (_REPO_ROOT / path).read_text(encoding='utf-8', errors='replace')
        if leaf not in source:
            continue
        uses.extend(moved_name_uses(path, source, old_module=OLD_MODULE, moved=MOVED))
    return tuple(uses)


def _allowlist_failures(
    uses: list[MovedNameUse], allowlist: Mapping[str, Owner], list_name: str,
) -> list[str]:
    offending = {u.path for u in uses}
    new = [u.describe() for u in uses if u.path not in allowlist]
    stale = [
        f'{path} no longer {"patches" if list_name == "PATCH_ALLOWLIST" else "imports"} '
        f'a moved name through shared.cli_invoke: delete its {list_name} entry '
        f'(owner {owner.label}, task {owner.task_id})'
        for path, owner in sorted(allowlist.items())
        if path not in offending
    ]
    return new + stale


def test_every_moved_name_is_its_homes_object() -> None:
    import shared.cli_invoke as cli_invoke

    assert _reexport_block_names() == set(MOVED), (
        'the re-export block in shared/src/shared/cli_invoke.py and MOVED disagree'
    )
    not_identical = [
        f'shared.cli_invoke.{name} is not {home}'
        for name, home in MOVED.items()
        if getattr(cli_invoke, name) is not _resolve(home)
    ]
    assert not not_identical, '\n'.join(not_identical)


def test_moved_name_importers_are_exactly_the_allowlist() -> None:
    uses = [u for u in _live_uses() if u.kind == 'import']
    failures = _allowlist_failures(uses, IMPORT_ALLOWLIST, 'IMPORT_ALLOWLIST')
    assert not failures, '\n'.join(failures)


def test_moved_name_patchers_are_exactly_the_allowlist() -> None:
    uses = [u for u in _live_uses() if u.kind == 'patch']
    failures = _allowlist_failures(uses, PATCH_ALLOWLIST, 'PATCH_ALLOWLIST')
    assert not failures, '\n'.join(failures)


def test_no_path_sits_under_two_owners() -> None:
    """A repeated key in an allow-list literal would silently drop one owner."""
    tree = ast.parse(Path(__file__).read_text())
    repeated: list[str] = []
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id in {'IMPORT_ALLOWLIST', 'PATCH_ALLOWLIST'}
            and isinstance(node.value, ast.Dict)
        ):
            keys = [
                k.value for k in node.value.keys
                if isinstance(k, ast.Constant) and isinstance(k.value, str)
            ]
            repeated += sorted({k for k in keys if keys.count(k) > 1})
    assert not repeated, f'paths listed twice: {repeated}'
    split = sorted(
        path for path in set(IMPORT_ALLOWLIST) & set(PATCH_ALLOWLIST)
        if IMPORT_ALLOWLIST[path] != PATCH_ALLOWLIST[path]
    )
    assert not split, f'paths owned by one leaf for imports and another for patches: {split}'


class TestMovedNameScanner:
    """B17 fixtures: what the scanner reports, and how it names the fix."""

    @staticmethod
    def _uses(source: str) -> list[MovedNameUse]:
        return moved_name_uses('pkg/mod.py', source, old_module=OLD_MODULE, moved=MOVED)

    def test_an_importer_outside_the_allowlist_is_named_with_its_home(self) -> None:
        source = 'from shared.cli_invoke import AgentResult, invoke_with_cap_retry\n'
        uses = self._uses(source)
        assert uses == [
            MovedNameUse('pkg/mod.py', 1, 'AgentResult', 'shared.cli_result.AgentResult', 'import'),
        ]
        [failure] = _allowlist_failures(uses, {}, 'IMPORT_ALLOWLIST')
        assert 'pkg/mod.py' in failure
        assert 'AgentResult' in failure
        assert 'shared.cli_result' in failure

    def test_a_patch_string_outside_the_allowlist_is_named_with_its_home(self) -> None:
        source = (
            'from unittest.mock import patch\n'
            "with patch('shared.cli_invoke.parse_claude_output'):\n"
            '    pass\n'
        )
        uses = self._uses(source)
        assert [(u.kind, u.name) for u in uses] == [('patch', 'parse_claude_output')]
        [failure] = _allowlist_failures(uses, {}, 'PATCH_ALLOWLIST')
        assert 'pkg/mod.py' in failure
        assert 'parse_claude_output' in failure
        assert 'shared.cli_result' in failure

    def test_a_module_alias_attribute_is_caught(self) -> None:
        source = 'import shared.cli_invoke as ci\n\ndef f(r):\n    return ci.classify_agent_failure(r)\n'
        assert [(u.kind, u.name, u.home) for u in self._uses(source)] == [
            ('import', 'classify_agent_failure', 'shared.agent_failure.classify_agent_failure'),
        ]

    def test_from_package_alias_and_bare_dotted_path_are_caught(self) -> None:
        source = (
            'import shared.cli_invoke\n'
            'from shared import cli_invoke as m\n'
            'a = m.AgentResult\n'
            'b = shared.cli_invoke.is_zero_output_timeout\n'
        )
        assert sorted(u.name for u in self._uses(source)) == ['AgentResult', 'is_zero_output_timeout']

    def test_function_local_and_type_checking_imports_are_caught(self) -> None:
        source = (
            'from typing import TYPE_CHECKING\n'
            'if TYPE_CHECKING:\n'
            '    from shared.cli_invoke import AgentResult\n'
            'def f():\n'
            '    from shared.cli_invoke import BUDGET_EXHAUSTED_SUBTYPE\n'
        )
        assert [u.name for u in self._uses(source)] == ['AgentResult', 'BUDGET_EXHAUSTED_SUBTYPE']

    def test_setattr_and_patch_object_on_an_alias_are_patches(self) -> None:
        source = (
            'from shared import cli_invoke\n'
            "monkeypatch.setattr(cli_invoke, 'AgentResult', object)\n"
            "patch.object(cli_invoke, 'classify_cap_kill')\n"
        )
        assert [(u.kind, u.name) for u in self._uses(source)] == [
            ('patch', 'AgentResult'), ('patch', 'classify_cap_kill'),
        ]

    def test_names_that_stayed_and_prose_are_not_reported(self) -> None:
        source = (
            'from shared.cli_invoke import invoke_with_cap_retry\n'
            "patch('shared.cli_invoke.invoke_claude_agent')\n"
            '"""shared.cli_invoke.AgentResult moved to shared.cli_result."""\n'
        )
        assert self._uses(source) == []
