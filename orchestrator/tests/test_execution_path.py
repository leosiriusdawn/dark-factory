"""The pure dispatch-time execution-path selector (task 5372).

``orchestrator.execution_path.select_execution_path`` picks one of the three
paths for a dispatch from plain task dicts and config values; no workflow is
built here. The equivalence guard pins the selector to the SIMPLE_TASK gate it
replaces for every task that does not declare the leaf-owner path.
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest
from shared.defects import (
    DEFECTS_METADATA_KEY,
    DefectDeclaration,
    DefectOrigin,
    DefectStatus,
    mint_human_ref,
)
from shared.execution_path import ExecutionPath, declares_leaf_owner
from shared.task_metadata import RoutingState

from orchestrator.agents.roles import ROLES, SIMPLE_TASK
from orchestrator.defect_tests import PlanCheckSite, declared_defects, vetoes_single_session_path
from orchestrator.defect_tests_config import DefectTestsMode
from orchestrator.execution_path import (
    PathSelection,
    SelectionReason,
    select_execution_path,
    single_session_spec,
)
from orchestrator.leaf_owner_path_config import LeafOwnerPathConfig, TrialArms
from orchestrator.simple_task_gate import is_declared_simple_task

_EVEN_ID = '5372'
_ODD_ID = '5373'

_SIMPLE: dict[str, Any] = {'complexity': 'simple'}
_LEAF: dict[str, Any] = {'execution_path': 'leaf_owner'}
_PARITY = LeafOwnerPathConfig(trial_arms=TrialArms.TASK_ID_PARITY)
_DISABLED = LeafOwnerPathConfig(enabled=False)


def _open_defect_entry() -> dict[str, Any]:
    """An open human-origin declaration as ``metadata.defects`` stores it."""
    declared_at = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    return DefectDeclaration(
        ref=mint_human_ref(datetime(2026, 12, 1, 11, 0, tzinfo=UTC), 'farewell crashes'),
        origin=DefectOrigin.HUMAN,
        summary='farewell crashes',
        declared_at=declared_at,
        declared_by='leo',
        status=DefectStatus.OPEN,
    ).model_dump(mode='json')


_OPEN_DEFECT: dict[str, Any] = {DEFECTS_METADATA_KEY: [_open_defect_entry()]}


def _saturated(flag: str) -> dict[str, Any]:
    return {'routing': {flag: True}}


@dataclass(frozen=True)
class Case:
    """One dispatch: the selector's inputs and the selection it must return."""

    id: str
    metadata: object
    path: ExecutionPath
    reason: SelectionReason | None = None
    arm: ExecutionPath | None = None
    task_id: object = _EVEN_ID
    description: str = 'Rename a helper.'
    has_initial_plan: bool = False
    simple_task_enabled: bool = True
    leaf_owner_path: LeafOwnerPathConfig = field(default_factory=LeafOwnerPathConfig)
    defect_tests_mode: DefectTestsMode = DefectTestsMode.OFF

    def task(self) -> dict[str, Any]:
        return {'id': self.task_id, 'description': self.description, 'metadata': self.metadata}

    def select(self) -> PathSelection:
        return select_execution_path(
            self.task(),
            has_initial_plan=self.has_initial_plan,
            simple_task_enabled=self.simple_task_enabled,
            leaf_owner_path=self.leaf_owner_path,
            defect_tests_mode=self.defect_tests_mode,
        )


_PIPE, _SIMPLE_PATH, _LEAF_PATH = ExecutionPath.PIPELINE, ExecutionPath.SIMPLE_TASK, ExecutionPath.LEAF_OWNER
_R = SelectionReason

CASES: tuple[Case, ...] = (
    # (1)-(5): the simple declaration and its existing gate terms.
    Case('undeclared', {}, _PIPE, _R.UNDECLARED),
    Case('simple', dict(_SIMPLE), _SIMPLE_PATH, _R.DECLARED),
    Case('simple-saturated', {**_SIMPLE, **_saturated('simple_saturated')}, _PIPE, _R.SATURATED),
    Case('simple-hard-blocker', dict(_SIMPLE), _PIPE, _R.UNDECLARED, description='Add a schema migration.'),
    Case('simple-disabled', dict(_SIMPLE), _PIPE, simple_task_enabled=False),
    # (6)-(8): the leaf-owner declaration.
    Case('leaf', dict(_LEAF), _LEAF_PATH, _R.DECLARED),
    Case('leaf-and-simple', {**_LEAF, **_SIMPLE}, _LEAF_PATH, _R.DECLARED),
    Case('leaf-saturated', {**_LEAF, **_saturated('leaf_owner_saturated')}, _PIPE, _R.SATURATED),
    Case(
        'leaf-saturated-simple-flag-only', {**_LEAF, **_saturated('simple_saturated')},
        _LEAF_PATH, _R.DECLARED,
    ),
    # (9)-(12): trial arms by task-id parity.
    Case('parity-even', dict(_LEAF), _LEAF_PATH, _R.DECLARED, _LEAF_PATH, leaf_owner_path=_PARITY),
    Case(
        'parity-even-int', dict(_LEAF), _LEAF_PATH, _R.DECLARED, _LEAF_PATH,
        task_id=5372, leaf_owner_path=_PARITY,
    ),
    Case(
        'parity-odd', dict(_LEAF), _PIPE, _R.TRIAL_CONTROL, _PIPE,
        task_id=_ODD_ID, leaf_owner_path=_PARITY,
    ),
    Case(
        'parity-odd-int', dict(_LEAF), _PIPE, _R.TRIAL_CONTROL, _PIPE,
        task_id=5373, leaf_owner_path=_PARITY,
    ),
    Case(
        'parity-odd-also-simple', {**_LEAF, **_SIMPLE}, _PIPE, _R.TRIAL_CONTROL, _PIPE,
        task_id=_ODD_ID, leaf_owner_path=_PARITY,
    ),
    Case(
        'parity-even-saturated', {**_LEAF, **_saturated('leaf_owner_saturated')}, _PIPE, _R.SATURATED,
        _LEAF_PATH, leaf_owner_path=_PARITY,
    ),
    Case(
        'parity-non-integer-id', dict(_LEAF), _LEAF_PATH, _R.DECLARED, None,
        task_id='eval-7', leaf_owner_path=_PARITY,
    ),
    Case(
        'parity-odd-simple-only', dict(_SIMPLE), _SIMPLE_PATH, _R.DECLARED, None,
        task_id=_ODD_ID, leaf_owner_path=_PARITY,
    ),
    # (13): the leaf-owner path switched off.
    Case('leaf-disabled-and-simple', {**_LEAF, **_SIMPLE}, _SIMPLE_PATH, _R.DECLARED, leaf_owner_path=_DISABLED),
    Case('leaf-disabled', dict(_LEAF), _PIPE, _R.UNDECLARED, leaf_owner_path=_DISABLED),
    # (14): runtime vetoes override whatever is declared.
    *(
        Case(f'{veto}-{name}', {**declared, **extra}, _PIPE, _R.RUNTIME_VETO, None,
             has_initial_plan=initial_plan, leaf_owner_path=_PARITY)
        for veto, extra, initial_plan in (
            ('initial-plan', {}, True),
            ('force-full-path', {'force_full_path': True}, False),
            ('auto-eval-redo', {'auto_eval_redo': True}, False),
        )
        for name, declared in (('undeclared', {}), ('simple', _SIMPLE), ('leaf', _LEAF))
    ),
    # (15): enforce keeps a task with an open defect off both single-session paths.
    Case(
        'defect-enforce-simple', {**_SIMPLE, **_OPEN_DEFECT}, _PIPE, _R.RUNTIME_VETO,
        defect_tests_mode=DefectTestsMode.ENFORCE,
    ),
    Case(
        'defect-enforce-leaf', {**_LEAF, **_OPEN_DEFECT}, _PIPE, _R.RUNTIME_VETO,
        defect_tests_mode=DefectTestsMode.ENFORCE,
    ),
    *(
        Case(f'defect-{mode}-{name}', {**declared, **_OPEN_DEFECT}, path, _R.DECLARED, defect_tests_mode=mode)
        for mode in (DefectTestsMode.SHADOW, DefectTestsMode.OFF)
        for name, declared, path in (('simple', _SIMPLE, _SIMPLE_PATH), ('leaf', _LEAF, _LEAF_PATH))
    ),
    # (16): missing or malformed metadata never raises.
    Case('metadata-none', None, _PIPE, _R.UNDECLARED),
    Case('metadata-string', 'complexity=simple', _PIPE, _R.UNDECLARED),
    Case('metadata-list', [('execution_path', 'leaf_owner')], _PIPE, _R.UNDECLARED),
)


@pytest.mark.parametrize('case', CASES, ids=lambda case: case.id)
def test_selects_the_expected_path(case: Case):
    selection = case.select()

    assert selection.path is case.path
    if case.reason is not None:
        assert selection.reason is case.reason
    assert selection.trial_arm is case.arm


def _old_simple_task_gate(case: Case) -> bool:
    """The replaced ``TaskWorkflow._should_run_simple_task`` conjunction, from its documented terms."""
    task = case.task()
    metadata = task.get('metadata') or {}
    return (
        not case.has_initial_plan
        and case.simple_task_enabled
        and not metadata.get('auto_eval_redo')
        and not metadata.get('force_full_path')
        and is_declared_simple_task(task)
        and not RoutingState.from_metadata(metadata).simple_saturated
        and not vetoes_single_session_path(case.defect_tests_mode, declared_defects(metadata))
    )


# The old gate raised on a truthy non-dict metadata, so it has no answer to compare.
_EQUIVALENCE_CASES = tuple(
    case for case in CASES
    if (case.metadata is None or isinstance(case.metadata, dict)) and not declares_leaf_owner(case.metadata)
)


@pytest.mark.parametrize('case', _EQUIVALENCE_CASES, ids=lambda case: case.id)
def test_without_a_leaf_owner_declaration_the_simple_path_matches_the_old_gate(case: Case):
    assert (case.select().path is ExecutionPath.SIMPLE_TASK) is _old_simple_task_gate(case)


def test_the_equivalence_guard_covers_both_answers():
    answers = {_old_simple_task_gate(case) for case in _EQUIVALENCE_CASES}
    assert answers == {True, False}


def test_a_selection_is_immutable():
    selection = Case('leaf', dict(_LEAF), _LEAF_PATH).select()

    with pytest.raises(dataclasses.FrozenInstanceError):
        selection.path = ExecutionPath.PIPELINE  # type: ignore[misc]


class TestSingleSessionSpec:
    def test_the_leaf_owner_path_runs_the_leaf_owner_role_at_its_own_plan_check_site(self):
        spec = single_session_spec(ExecutionPath.LEAF_OWNER)

        assert spec.role is ROLES['leaf_owner']
        assert spec.plan_check_site is PlanCheckSite.LEAF_OWNER

    def test_the_simple_path_runs_the_simple_task_role_at_its_own_plan_check_site(self):
        spec = single_session_spec(ExecutionPath.SIMPLE_TASK)

        assert spec.role is SIMPLE_TASK
        assert spec.plan_check_site is PlanCheckSite.SIMPLE_TASK

    def test_the_pipeline_has_no_single_session_spec(self):
        with pytest.raises(ValueError, match='pipeline'):
            single_session_spec(ExecutionPath.PIPELINE)

    def test_a_spec_is_immutable(self):
        spec = single_session_spec(ExecutionPath.SIMPLE_TASK)

        with pytest.raises(dataclasses.FrozenInstanceError):
            spec.role = ROLES['leaf_owner']  # type: ignore[misc]
