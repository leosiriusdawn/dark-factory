"""Which tests execute each of rows 1-35 of plans/cancel-with-children-prd.md §6 (task 8147, ζ).

A row ζ runs integrated lists ζ's test first, then the leaf test of the sibling that owns the
row. Task 8148 retired row 31's observe mode, so row 31 lists the tests proving a retired
enforce setting no longer turns either gate off. Rows 36-47 belong to
fused-memory/tests/test_cancel_children_holder_release.py (task 12854) and are outside this
index. The existence check fails when a listed test is renamed or deleted, so no row loses its
test silently.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

# Reads test modules across the shared, escalation, orchestrator and fused-memory trees.
pytestmark = pytest.mark.whole_tree_guard

_REPO_ROOT = Path(__file__).resolve().parents[2]

_E2E = 'fused-memory/tests/test_cancel_children_e2e.py'
_ABANDON_E2E = 'fused-memory/tests/test_cancel_children_abandon_e2e.py'
_GATE = 'fused-memory/tests/test_cancel_children_gate.py'
_BACKSTOP = 'fused-memory/tests/reconciliation/test_cancel_backstop.py'
_RESOLVE = 'escalation/tests/test_resolve_issue_cancel_children.py'
_ABANDON_VERDICT = 'escalation/tests/test_abandon_children.py'
_PREFLIGHT = 'orchestrator/tests/test_abandon_preflight.py'
_DISPATCH = 'orchestrator/tests/test_harness_action_dispatch.py'
_DISPOSITIONS = 'shared/tests/test_cancel_dispositions.py'
_STAGES = 'fused-memory/tests/test_stages.py'
_SKILL = 'tests/scripts/test_cancel_with_children_skill.py'
_METADATA = 'shared/tests/test_task_metadata.py'

SECTION_6_ROWS: dict[int, tuple[str, ...]] = {
    1: (
        f'{_GATE}::test_a_bare_cancel_of_a_parent_with_live_children_is_undispositioned',
        f'{_GATE}::test_get_cancel_children_lists_every_live_child_with_its_facts',
    ),
    2: (
        f'{_E2E}::test_a_compliant_cancel_through_the_tool_leaves_nothing_for_the_backstop',
        f'{_GATE}::test_a_full_map_is_executed_before_the_parent_cancels',
    ),
    3: (f'{_GATE}::test_a_named_superseder_without_an_entry_defaults_to_keep',),
    4: (f'{_GATE}::test_a_key_outside_the_family_is_unknown',),
    5: (
        f'{_GATE}::test_folding_or_mooting_a_child_with_live_children_is_nested',
        f'{_GATE}::test_mooting_a_repointed_child_with_live_children_is_nested',
    ),
    6: (f'{_GATE}::test_an_invalid_map_is_refused_with_its_field_and_reason',),
    7: (f'{_GATE}::test_dispositions_on_a_csv_cancel_are_refused',),
    8: (
        f'{_GATE}::test_a_csv_cancel_of_a_parent_and_its_child_co_cancels_the_child',
        f'{_GATE}::test_a_csv_cancel_is_order_independent',
    ),
    9: (f'{_GATE}::test_a_csv_member_with_undispositioned_children_is_refused_alone',),
    10: (f'{_GATE}::test_a_failed_child_write_leaves_the_parent_live_and_a_retry_converges',),
    11: (f'{_GATE}::test_a_dependent_landing_mid_run_is_refused_by_the_verifier',),
    12: (f'{_GATE}::test_a_recorded_success_is_replayed_without_writing',),
    13: (f'{_GATE}::test_a_late_disposition_executes_the_subset_it_names',),
    14: (f'{_GATE}::test_a_recon_stage_late_call_stamps_children_but_not_the_terminal_parent',),
    15: (
        f'{_E2E}::test_a_compliant_cancel_through_the_tool_leaves_nothing_for_the_backstop',
        f'{_BACKSTOP}::test_a_compliant_cancel_files_no_residue',
    ),
    16: (f'{_BACKSTOP}::test_a_bypassed_cancel_files_one_residue_record',),
    17: (f'{_BACKSTOP}::test_a_review_followup_with_nothing_on_main_is_mooted_late',),
    18: (f'{_BACKSTOP}::test_an_int_spawned_from_child_is_enumerated',),
    19: (f'{_BACKSTOP}::test_a_dead_orchestrator_blocks_dependents_and_still_files_the_record',),
    20: (
        f'{_ABANDON_E2E}::test_an_undispositioned_abandon_is_refused_before_the_record_closes',
        f'{_PREFLIGHT}::TestRefusedBeforeAnyWrite::'
        'test_an_undispositioned_live_child_refuses_under_enforce',
        f'{_RESOLVE}::TestPreflightRefusal::test_a_refusal_is_returned_verbatim_and_writes_nothing',
    ),
    21: (
        f'{_ABANDON_E2E}::test_an_abandon_with_a_map_cancels_through_the_gate',
        f'{_RESOLVE}::TestPreflightPasses::test_the_record_persists_what_the_human_decided',
        f'{_DISPATCH}::TestAbandonCarriesItsDispositions::'
        'test_the_cancel_carries_the_records_map_and_superseders',
    ),
    22: (
        f'{_ABANDON_E2E}::test_a_cascade_abandon_gives_each_parent_its_own_keys',
        f'{_ABANDON_E2E}::'
        'test_a_cascade_key_outside_every_family_is_refused_before_any_record_closes',
        f'{_DISPATCH}::TestAbandonCascadeOrder::test_each_cancel_carries_only_its_own_keys',
        f'{_PREFLIGHT}::TestRefusedBeforeAnyWrite::test_a_key_no_cascade_task_lists_is_unknown',
    ),
    23: (
        f'{_ABANDON_E2E}::test_a_dependent_landing_after_the_preflight_is_refiled_for_a_human',
        f'{_DISPATCH}::TestAbandonCarriesItsDispositions::test_a_refused_cancel_is_refiled_for_a_human',
    ),
    24: (
        f'{_RESOLVE}::TestNoOrchestrator::test_an_abandon_says_it_cancels_nothing_and_keeps_the_map',
    ),
    25: (
        f'{_DISPOSITIONS}::test_the_rules_name_the_read_tool_the_skill_and_every_caller_action',
        f'{_STAGES}::TestProactiveSampling::test_stage2_prompt_carries_the_cancel_children_rules',
        f'{_SKILL}::test_the_skill_decision_table_is_the_shared_render',
    ),
    26: (
        f'{_METADATA}::TestParseMetadataFailurePolicy::test_cancel_with_children_keys_are_known',
        f'{_METADATA}::TestParseMetadataFailurePolicy::test_superseded_by_tier_b_alias_still_warns',
        f'{_METADATA}::TestParseMetadataFailurePolicy::'
        'test_x_prefixed_unknown_key_silent_zero_warnings',
    ),
    27: (
        f'{_E2E}::test_a_bare_cancel_under_enforcement_is_refused_and_nothing_is_swept',
        f'{_GATE}::test_a_bare_cancel_of_a_parent_with_live_children_is_undispositioned',
    ),
    28: (f'{_GATE}::test_a_late_call_does_not_hold_the_project_write_lock',),
    29: (f'{_GATE}::test_a_concurrent_identical_retry_waits_and_replays',),
    30: (f'{_GATE}::test_a_large_family_is_capped_in_the_refusal_but_never_in_the_map',),
    31: (
        f'{_GATE}::test_a_reload_carrying_a_retired_cancel_children_setting_leaves_the_gate_enforcing',
        f'{_ABANDON_VERDICT}::TestUndispositioned::'
        'test_an_undispositioned_child_is_refused_whatever_the_view_says_of_enforce',
    ),
    32: (
        f'{_E2E}::test_a_compliant_cancel_through_the_tool_leaves_nothing_for_the_backstop',
        f'{_BACKSTOP}::test_a_fold_or_moot_cause_does_not_re_enter_the_sweep',
    ),
    33: (
        f'{_ABANDON_E2E}::test_abandoning_the_residue_record_of_a_cancelled_parent_is_refused',
        f'{_PREFLIGHT}::TestRefusedBeforeAnyWrite::'
        'test_a_parent_already_cancelled_refuses_its_dispositions',
    ),
    34: (
        f'{_ABANDON_E2E}::test_a_cascade_member_on_a_child_lands_before_its_parent',
        f'{_DISPATCH}::TestAbandonCascadeOrder::'
        'test_a_member_that_is_a_child_is_cancelled_first_and_co_cancelled',
    ),
    35: (
        f'{_E2E}::test_a_co_cancelled_child_whose_cancel_is_lost_is_one_residue_record',
        f'{_BACKSTOP}::test_a_co_cancelled_child_whose_cancel_failed_is_residue',
    ),
}


def _class_body(body: list[ast.stmt], class_name: str) -> list[ast.stmt]:
    for node in body:
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            return node.body
    return []


def _defined(node_id: str) -> bool:
    """Whether *node_id* ('path::test' or 'path::Class::test') names a def in its file."""
    path, *classes, test = node_id.split('::')
    source = _REPO_ROOT / path
    if not source.is_file():
        return False
    body = ast.parse(source.read_text(encoding='utf-8')).body
    for class_name in classes:
        body = _class_body(body, class_name)
    return any(
        isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == test
        for node in body
    )


def test_every_row_from_1_to_35_is_indexed() -> None:
    assert sorted(SECTION_6_ROWS) == list(range(1, 36))


def test_a_renamed_test_class_or_file_is_not_found() -> None:
    assert _defined(f'{_DISPATCH}::TestAbandonCascadeOrder::test_each_cancel_carries_only_its_own_keys')
    assert not _defined(f'{_DISPATCH}::TestAbandonCascadeOrder::test_no_such_test')
    assert not _defined(f'{_DISPATCH}::NoSuchClass::test_each_cancel_carries_only_its_own_keys')
    assert not _defined(f'{_DISPATCH}::test_each_cancel_carries_only_its_own_keys')
    assert not _defined('fused-memory/tests/no_such_file.py::test_anything')


def test_every_indexed_test_exists() -> None:
    missing = [
        f'row {row}: {node_id}'
        for row, node_ids in sorted(SECTION_6_ROWS.items())
        for node_id in node_ids
        if not _defined(node_id)
    ]

    assert missing == [], '\n'.join(missing)
