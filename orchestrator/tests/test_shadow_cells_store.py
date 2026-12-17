"""Tests for the ``shadow_cells`` record and store (plans/live-shadow-eval-prd.md C1)."""

from __future__ import annotations

import copy
import dataclasses
import sqlite3
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from orchestrator.run_store import (
    CellChange,
    RunStore,
    ShadowCell,
    ShadowCellInputs,
    ShadowCellQuery,
)
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_scoring import ShadowReference
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    ShadowSubject,
)

_OPENED_AT = datetime(2026, 10, 19, 12, 0, tzinfo=UTC)
_RAN = {
    'state': ShadowCellState.AWAITING_REFERENCE,
    'running_at': _OPENED_AT + timedelta(minutes=5),
    'run_ended_at': _OPENED_AT + timedelta(minutes=50),
}


def _cell(**overrides) -> ShadowCell:
    fields = {
        'cell_id': '01JCELLAAAAAAAAAAAAAAAAAAA',
        'project_id': 'dark_factory',
        'task_id': '5382',
        'shape': ShadowShape.IMPLEMENTER,
        'candidate': 'glm-5.3-endpoint',
        'incumbent': 'claude-opus-high',
        'stratum': ('df', 'feature', 'full'),
        'base_sha': 'a' * 40,
        'state': ShadowCellState.OPENED,
        'cost_basis': CostBasis.METERED,
        'configured_model': 'MiniMax-M3.1-Flash',
        'opened_at': _OPENED_AT,
        'settle_deadline': _OPENED_AT + timedelta(hours=168),
    }
    fields.update(overrides)
    return ShadowCell(**fields)


class TestShadowCellInvariants:
    """C1's per-row invariants, refused at construction with an informative message."""

    def test_a_valid_cell_constructs(self):
        cell = _cell()
        assert cell.state is ShadowCellState.OPENED

    @pytest.mark.parametrize(
        'state',
        [ShadowCellState.FAILED, ShadowCellState.EXPIRED, ShadowCellState.CAP_EXCLUDED],
    )
    @pytest.mark.parametrize('reason', [None, '', '   '])
    def test_non_settled_terminal_state_requires_a_reason(self, state, reason):
        with pytest.raises(ValueError) as excinfo:
            _cell(state=state, reason=reason)
        message = str(excinfo.value)
        assert '01JCELLAAAAAAAAAAAAAAAAAAA' in message
        assert state.value in message
        assert 'reason' in message

    def test_settled_needs_no_reason(self):
        assert _cell(state=ShadowCellState.SETTLED, reason=None).reason is None

    @pytest.mark.parametrize(
        'field',
        [
            'owner', 'cell_id', 'project_id', 'task_id', 'candidate', 'incumbent', 'base_sha',
            'configured_model',
        ],
    )
    def test_empty_identity_string_is_refused(self, field):
        with pytest.raises(ValueError, match=field):
            _cell(**{field: ''})

    @pytest.mark.parametrize('served_model', ['', '  '])
    def test_a_blank_served_model_is_refused(self, served_model):
        with pytest.raises(ValueError, match='served_model must be None or non-blank'):
            _cell(served_model=served_model, **_RAN)

    def test_a_cell_whose_run_ended_carries_its_served_model(self):
        assert _cell(served_model='glm-5.3', **_RAN).served_model == 'glm-5.3'

    @pytest.mark.parametrize(
        'run_times',
        [{}, {'running_at': _RAN['running_at']}, {'run_ended_at': _RAN['run_ended_at']}],
        ids=['never_ran', 'still_running', 'ended_without_starting'],
    )
    def test_a_served_model_needs_a_run_that_started_and_ended(self, run_times):
        with pytest.raises(ValueError, match='served_model.*running_at.*run_ended_at'):
            _cell(served_model='glm-5.3', **run_times)

    @pytest.mark.parametrize('field', ['opened_at', 'settle_deadline', 'running_at', 'settled_at'])
    def test_naive_timestamp_is_refused(self, field):
        naive = {
            'opened_at': datetime(2026, 10, 19, 12, 0),
            'settle_deadline': datetime(2026, 10, 26, 12, 0),
            'running_at': datetime(2026, 10, 19, 12, 5),
            'settled_at': datetime(2026, 10, 20, 12, 0),
        }[field]
        with pytest.raises(ValueError, match=field):
            _cell(**{field: naive})

    @pytest.mark.parametrize('offset', [timedelta(0), timedelta(seconds=-1)])
    def test_settle_deadline_must_lie_ahead_of_opened_at(self, offset):
        with pytest.raises(ValueError, match='settle_deadline'):
            _cell(settle_deadline=_OPENED_AT + offset)

    @pytest.mark.parametrize('field', ['cost_usd', 'cost_credits'])
    def test_negative_cost_is_refused(self, field):
        overrides = {field: -0.01, 'cost_basis': CostBasis.SUBSCRIPTION}
        with pytest.raises(ValueError, match=field):
            _cell(**overrides)

    def test_a_metered_arm_never_carries_credits(self):
        with pytest.raises(ValueError, match='cost_credits'):
            _cell(cost_basis=CostBasis.METERED, cost_credits=1.0)

    def test_a_subscription_arm_carries_credits_and_an_imputed_cost(self):
        cell = _cell(cost_basis=CostBasis.SUBSCRIPTION, cost_credits=1234.5, cost_usd=0.42)
        assert (cell.cost_credits, cell.cost_usd) == (1234.5, 0.42)

    def test_a_cell_is_never_its_own_parent(self):
        with pytest.raises(ValueError, match='parent_cell_id'):
            _cell(parent_cell_id='01JCELLAAAAAAAAAAAAAAAAAAA')

    @pytest.mark.parametrize(
        'stratum',
        [
            ('df', '', 'full'),
            ('df', 'feat×ure', 'full'),
            ('df', 'feature'),
            ('df', 'feature', 'full', 'extra'),
        ],
    )
    def test_malformed_stratum_is_refused(self, stratum):
        with pytest.raises(ValueError, match='stratum'):
            _cell(stratum=stratum)

    @pytest.mark.parametrize('field_name', ['state', 'reason', 'settled_at'])
    def test_the_record_is_frozen(self, field_name):
        cell = _cell()
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(cell, field_name, None)

    def test_defaults(self):
        cell = _cell()
        assert cell.owner == 'shadow_coordinator'
        assert cell.cost_usd == 0.0
        assert cell.cost_credits == 0.0
        assert cell.served_model is None
        assert cell.attempts == 1
        assert cell.abandoned_cost_usd == 0.0
        assert cell.abandoned_cost_credits == 0.0

    @pytest.mark.parametrize('attempts', [0, -1, True])
    def test_attempts_below_one_or_a_bool_is_refused(self, attempts):
        with pytest.raises(ValueError, match='attempts') as excinfo:
            _cell(attempts=attempts)
        assert repr(attempts) in str(excinfo.value)

    @pytest.mark.parametrize(
        'field,value',
        [
            ('abandoned_cost_usd', 0.5),
            ('abandoned_cost_usd', None),
            ('abandoned_cost_credits', 10.0),
            ('abandoned_cost_credits', None),
        ],
    )
    def test_a_first_attempt_abandoned_nothing(self, field, value):
        with pytest.raises(ValueError, match=field):
            _cell(cost_basis=CostBasis.SUBSCRIPTION, **{field: value})

    def test_a_first_attempt_lost_to_restarts_may_leave_its_spend_unmeasured(self):
        cell = _cell(
            state=ShadowCellState.FAILED, reason=CellEndReason.LOST_TO_RESTARTS.value,
            run_ended_at=_OPENED_AT + timedelta(hours=1),
            abandoned_cost_usd=None, abandoned_cost_credits=None,
        )
        assert (cell.attempts, cell.abandoned_cost_usd) == (1, None)

    def test_a_first_attempt_failed_otherwise_abandoned_nothing(self):
        with pytest.raises(ValueError, match='abandoned_cost_usd'):
            _cell(
                state=ShadowCellState.FAILED, reason='runner_raised:OSError',
                run_ended_at=_OPENED_AT + timedelta(hours=1),
                abandoned_cost_usd=None, abandoned_cost_credits=None,
            )

    @pytest.mark.parametrize('value', [None, 0.0, 1.25])
    def test_a_re_run_cell_accepts_an_unmeasured_or_non_negative_abandoned_cost(self, value):
        cell = _cell(
            attempts=2, cost_basis=CostBasis.SUBSCRIPTION,
            abandoned_cost_usd=value, abandoned_cost_credits=value,
        )
        assert (cell.abandoned_cost_usd, cell.abandoned_cost_credits) == (value, value)

    @pytest.mark.parametrize('field', ['abandoned_cost_usd', 'abandoned_cost_credits'])
    def test_a_negative_abandoned_cost_is_refused(self, field):
        with pytest.raises(ValueError, match=field):
            _cell(attempts=2, cost_basis=CostBasis.SUBSCRIPTION, **{field: -0.01})

    def test_a_metered_arm_never_abandons_credits(self):
        with pytest.raises(ValueError, match='abandoned_cost_credits'):
            _cell(attempts=2, cost_basis=CostBasis.METERED, abandoned_cost_credits=3.0)

    def test_a_metered_re_run_may_leave_its_abandoned_credits_unmeasured(self):
        cell = _cell(
            attempts=3, cost_basis=CostBasis.METERED,
            abandoned_cost_usd=None, abandoned_cost_credits=None,
        )
        assert cell.abandoned_cost_credits is None

    def test_an_aware_non_utc_timestamp_is_accepted(self):
        plus_two = timezone(timedelta(hours=2))
        cell = _cell(opened_at=_OPENED_AT.astimezone(plus_two))
        assert cell.opened_at == _OPENED_AT


_PARENT_ID = '01JPARENTAAAAAAAAAAAAAAAAA'
_CHILD_ID = '01JCHILDAAAAAAAAAAAAAAAAAA'


@pytest.fixture
def db_path(tmp_path) -> Path:
    return tmp_path / 'runs.db'


@pytest.fixture
def store(db_path) -> RunStore:
    return RunStore(db_path)


def _parent() -> ShadowCell:
    return _cell(cell_id=_PARENT_ID, shape=ShadowShape.ARCHITECT)


def _child(**overrides) -> ShadowCell:
    fields = {
        'cell_id': _CHILD_ID,
        'shape': ShadowShape.ARCHITECT_CONSEQUENCE,
        'parent_cell_id': _PARENT_ID,
        'worktree_path': Path('/tmp/eval-worktrees/shadow_5382_child'),
        'plan_source': PlanSource.CANDIDATE,
        'cost_basis': CostBasis.SUBSCRIPTION,
        'cost_credits': 1234.5,
        'cost_usd': 0.37,
        'run_id': 'run-abc123',
        'state': ShadowCellState.RUNNING,
        'running_at': _OPENED_AT + timedelta(minutes=5),
    }
    fields.update(overrides)
    return _cell(**fields)


def _raw_row(db_path: Path, cell_id: str) -> sqlite3.Row:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute('SELECT * FROM shadow_cells WHERE cell_id = ?', (cell_id,)).fetchone()
    finally:
        conn.close()


def _row_count(db_path: Path) -> int:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute('SELECT COUNT(*) FROM shadow_cells').fetchone()[0]
    finally:
        conn.close()


class TestShadowCellsTable:
    """The shadow_cells table through a real RunStore on a tmp runs.db."""

    def test_columns_are_exactly_the_record_fields(self, store, db_path):
        conn = sqlite3.connect(db_path)
        try:
            columns = {row[1] for row in conn.execute('PRAGMA table_info(shadow_cells)')}
        finally:
            conn.close()
        assert columns == {f.name for f in dataclasses.fields(ShadowCell)}

    def test_a_child_cell_round_trips_with_its_parent_edge(self, store):
        parent, child = _parent(), _child()
        store.insert_shadow_cell(parent)
        store.insert_shadow_cell(child)

        read_back = store.get_shadow_cell(_CHILD_ID)

        assert read_back == child
        assert read_back is not None
        assert read_back.parent_cell_id == _PARENT_ID
        assert read_back.worktree_path == Path('/tmp/eval-worktrees/shadow_5382_child')
        assert read_back.cost_credits == 1234.5
        assert read_back.cost_basis is CostBasis.SUBSCRIPTION

    def test_a_terminal_cell_with_every_optional_column_round_trips(self, store):
        cell = _cell(
            state=ShadowCellState.SETTLED,
            reference_kind=ReferenceKind.LANDED,
            reference_sha='b' * 40,
            result_path=Path('/tmp/results/shadow.json'),
            plan_source=PlanSource.PRODUCTION,
            settled_at=_OPENED_AT + timedelta(hours=3),
        )
        store.insert_shadow_cell(cell)
        assert store.get_shadow_cell(cell.cell_id) == cell

    def test_a_minimal_all_defaults_cell_round_trips(self, store):
        cell = _cell()
        store.insert_shadow_cell(cell)
        assert store.get_shadow_cell(cell.cell_id) == cell

    def test_both_model_columns_round_trip(self, store):
        served = _cell(configured_model='gpt-6.1-terra', served_model='gpt-6.1-terra', **_RAN)
        unobserved = _cell(cell_id='01JCELLBBBBBBBBBBBBBBBBBBB', candidate='kimi-endpoint')
        store.insert_shadow_cell(served)
        store.insert_shadow_cell(unobserved)

        assert store.get_shadow_cell(served.cell_id) == served
        read_back = store.get_shadow_cell(unobserved.cell_id)
        assert read_back is not None
        assert read_back.served_model is None

    def test_an_unknown_cell_reads_none(self, store):
        assert store.get_shadow_cell('01JNOSUCHCELL') is None

    def test_a_re_run_cell_with_unmeasured_abandoned_spend_round_trips(self, store):
        cell = _cell(attempts=3, abandoned_cost_usd=None, abandoned_cost_credits=None)
        store.insert_shadow_cell(cell)
        assert store.get_shadow_cell(cell.cell_id) == cell

    def test_a_duplicate_cell_id_is_refused_and_the_row_kept(self, store):
        original = _cell()
        store.insert_shadow_cell(original)
        with pytest.raises(sqlite3.IntegrityError):
            store.insert_shadow_cell(_cell(candidate='another-candidate'))
        assert store.get_shadow_cell(original.cell_id) == original

    def test_a_parent_that_does_not_exist_is_refused(self, store, db_path):
        with pytest.raises(ValueError) as excinfo:
            store.insert_shadow_cell(_child())
        assert _CHILD_ID in str(excinfo.value)
        assert _PARENT_ID in str(excinfo.value)
        assert _row_count(db_path) == 0

    @pytest.mark.parametrize(
        'field,value',
        [('project_id', 'reify'), ('task_id', '9999'), ('base_sha', 'c' * 40)],
    )
    def test_a_parent_from_another_task_or_base_is_refused(self, store, db_path, field, value):
        store.insert_shadow_cell(_parent())
        with pytest.raises(ValueError) as excinfo:
            store.insert_shadow_cell(_child(**{field: value}))
        message = str(excinfo.value)
        assert _CHILD_ID in message
        assert _PARENT_ID in message
        assert field in message
        assert _row_count(db_path) == 1

    def test_reconstructing_the_store_keeps_the_rows(self, store, db_path):
        cell = _cell()
        store.insert_shadow_cell(cell)
        assert RunStore(db_path).get_shadow_cell(cell.cell_id) == cell

    def test_a_pre_shadow_runs_db_gains_the_table(self, db_path):
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                'CREATE TABLE task_results (run_id TEXT NOT NULL, task_id TEXT NOT NULL, '
                'project_id TEXT NOT NULL, outcome TEXT NOT NULL, completed_at TEXT)'
            )
            conn.commit()
        finally:
            conn.close()

        store = RunStore(db_path)
        cell = _cell()
        store.insert_shadow_cell(cell)
        assert store.get_shadow_cell(cell.cell_id) == cell

    def test_stored_text_forms_are_bare_values_and_utc_iso(self, store, db_path):
        plus_two = timezone(timedelta(hours=2))
        store.insert_shadow_cell(_cell(opened_at=_OPENED_AT.astimezone(plus_two)))

        row = _raw_row(db_path, '01JCELLAAAAAAAAAAAAAAAAAAA')

        assert row['stratum'] == 'df×feature×full'
        assert row['shape'] == 'implementer'
        assert row['state'] == 'opened'
        assert row['cost_basis'] == 'metered'
        assert row['opened_at'] == '2026-10-19T12:00:00+00:00'
        assert row['settle_deadline'] == '2026-10-26T12:00:00+00:00'


# Columns task 11773 added; a db built to an older shape lacks them.
_ATTEMPT_COLUMNS = ('attempts', 'abandoned_cost_usd', 'abandoned_cost_credits')

_PLAN = {
    'task_id': '5382',
    'steps': [{'id': 'step-1', 'type': 'test', 'status': 'pending', 'description': 'red'}],
    'prerequisites': [],
}
_TASK = {
    'id': '5382',
    'title': 'Shadow-eval cell store',
    'description': 'Freeze what a cell was handed at open.',
    'metadata': {'branch_base_sha': 'a' * 40},
}


class TestFrozenInputs:
    """What a cell was handed at open, frozen at insert so a re-run runs the same copies (task 11773)."""

    def test_inserted_inputs_read_back_equal_and_detached(self, store):
        task, plan = copy.deepcopy(_TASK), copy.deepcopy(_PLAN)
        store.insert_shadow_cell(_cell(), inputs=ShadowCellInputs(task=task, plan=plan))

        task['metadata']['branch_base_sha'] = 'b' * 40
        plan['steps'][0]['status'] = 'done'
        plan['prerequisites'].append({'id': 'pre-1'})

        assert store.shadow_cell_inputs(_cell().cell_id) == ShadowCellInputs(task=_TASK, plan=_PLAN)

    def test_inputs_with_no_plan_read_back_with_plan_none(self, store):
        store.insert_shadow_cell(_cell(), inputs=ShadowCellInputs(task=_TASK))

        assert store.shadow_cell_inputs(_cell().cell_id) == ShadowCellInputs(task=_TASK, plan=None)

    def test_a_cell_inserted_without_inputs_reads_none(self, store):
        store.insert_shadow_cell(_cell())
        assert store.shadow_cell_inputs(_cell().cell_id) is None

    def test_an_unknown_cell_reads_no_inputs(self, store):
        assert store.shadow_cell_inputs('01JNOSUCHCELL') is None

    def test_a_duplicate_insert_writes_no_inputs_and_keeps_the_first(self, store):
        first = ShadowCellInputs(task=_TASK, plan=_PLAN)
        store.insert_shadow_cell(_cell(), inputs=first)
        with pytest.raises(sqlite3.IntegrityError):
            store.insert_shadow_cell(
                _cell(candidate='another'),
                inputs=ShadowCellInputs(task={'id': 'other'}, plan={'steps': ['other']}),
            )
        assert store.shadow_cell_inputs(_cell().cell_id) == first

    def test_an_insert_refused_for_its_parent_writes_no_inputs(self, store):
        with pytest.raises(ValueError):
            store.insert_shadow_cell(_child(), inputs=ShadowCellInputs(task=_TASK, plan=_PLAN))
        assert store.shadow_cell_inputs(_CHILD_ID) is None

    def test_a_db_predating_the_inputs_table_gains_it(self, db_path):
        columns = [f.name for f in dataclasses.fields(ShadowCell)]
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(f'CREATE TABLE shadow_cells ({", ".join(columns)})')
            conn.commit()
        finally:
            conn.close()

        store = RunStore(db_path)
        inputs = ShadowCellInputs(task=_TASK, plan=_PLAN)
        store.insert_shadow_cell(_cell(), inputs=inputs)

        assert store.shadow_cell_inputs(_cell().cell_id) == inputs

    @pytest.mark.parametrize('task', [None, ['id', '5382']], ids=['none', 'list'])
    def test_a_task_that_is_not_a_mapping_is_refused(self, task):
        with pytest.raises(ValueError, match=rf'task.*{type(task).__name__}'):
            ShadowCellInputs(task=task)

    @pytest.mark.parametrize('plan', [['step-1'], 'plan'], ids=['list', 'str'])
    def test_a_plan_that_is_neither_none_nor_a_mapping_is_refused(self, plan):
        with pytest.raises(ValueError, match=rf'plan.*{type(plan).__name__}'):
            ShadowCellInputs(task=_TASK, plan=plan)


_RAW_COLUMNS = (
    'cell_id', 'parent_cell_id', 'project_id', 'task_id', 'shape', 'candidate', 'incumbent',
    'stratum', 'base_sha', 'state', 'reason', 'cost_basis', 'cost_usd', 'cost_credits',
    'configured_model', 'served_model', 'opened_at', 'settle_deadline', 'owner',
)


def _raw_values(**overrides) -> dict[str, object]:
    values: dict[str, object] = {
        'cell_id': '01JRAW',
        'parent_cell_id': None,
        'project_id': 'dark_factory',
        'task_id': '5382',
        'shape': 'implementer',
        'candidate': 'c',
        'incumbent': 'i',
        'stratum': 'df×feature×full',
        'base_sha': 'a' * 40,
        'state': 'opened',
        'reason': None,
        'cost_basis': 'metered',
        'cost_usd': 0,
        'cost_credits': 0,
        'configured_model': 'c-model',
        'served_model': None,
        'opened_at': '2026-10-19T12:00:00+00:00',
        'settle_deadline': '2026-10-26T12:00:00+00:00',
        'owner': 'shadow_coordinator',
    }
    values.update(overrides)
    return values


def _raw_insert(db_path: Path, **overrides) -> None:
    """Insert the base raw columns plus any further column an override names."""
    values = _raw_values(**overrides)
    columns = (*_RAW_COLUMNS, *(name for name in overrides if name not in _RAW_COLUMNS))
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            f'INSERT INTO shadow_cells ({", ".join(columns)}) '
            f'VALUES ({", ".join("?" for _ in columns)})',
            [values[c] for c in columns],
        )
        conn.commit()
    finally:
        conn.close()


class TestShadowCellsSchemaRedundancy:
    """A raw writer bypassing ShadowCell meets the DDL's NOT NULL, reason, cost, owner, model
    and self-parent rules; enum membership is refused only on read."""

    @pytest.mark.parametrize(
        'overrides',
        [
            {'owner': None},
            {'settle_deadline': None},
            {'cost_basis': None},
            {'state': 'failed', 'reason': None},
            {'state': 'failed', 'reason': ''},
            {'state': 'cap_excluded', 'reason': '  '},
            {'cost_basis': 'metered', 'cost_credits': 5.0},
            {'cost_basis': 'subscription', 'cost_usd': -1.0},
            {'cost_basis': 'subscription', 'cost_credits': -1.0},
            {'owner': ''},
            {'parent_cell_id': '01JRAW'},
            {'configured_model': None},
            {'configured_model': '  '},
            {'served_model': ''},
            {'attempts': 0},
            {'abandoned_cost_usd': -1.0},
        ],
        ids=lambda o: ','.join(f'{k}={v!r}' for k, v in o.items()),
    )
    def test_a_raw_insert_violating_c1_is_refused(self, store, db_path, overrides):
        with pytest.raises(sqlite3.IntegrityError):
            _raw_insert(db_path, **overrides)
        assert _row_count(db_path) == 0

    def test_a_raw_update_to_expired_without_reason_is_refused(self, store, db_path):
        store.insert_shadow_cell(_cell())
        conn = sqlite3.connect(db_path)
        try:
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "UPDATE shadow_cells SET state = 'expired', reason = NULL WHERE cell_id = ?",
                    ('01JCELLAAAAAAAAAAAAAAAAAAA',),
                )
        finally:
            conn.close()

    def test_settled_without_reason_is_accepted(self, store, db_path):
        _raw_insert(db_path, state='settled', reason=None)
        assert _row_count(db_path) == 1

    def test_an_unknown_stored_enum_value_is_refused_on_read(self, store, db_path):
        _raw_insert(db_path, shape='reviewer')
        with pytest.raises(ValueError) as excinfo:
            store.get_shadow_cell('01JRAW')
        message = str(excinfo.value)
        assert '01JRAW' in message
        assert 'shape' in message
        assert 'reviewer' in message


_ESCALATION_ID = 'esc-5382-1'
_SETTLED = {
    **_RAN,
    'state': ShadowCellState.SETTLED,
    'settled_at': _OPENED_AT + timedelta(hours=2),
}


def _steward_cell(**overrides) -> ShadowCell:
    fields = {
        'cell_id': '01JSTEWARDAAAAAAAAAAAAAAAA',
        'shape': ShadowShape.STEWARD,
        'candidate': 'resume',
        'incumbent': 'fresh_per_l0',
        'escalation_id': _ESCALATION_ID,
    }
    fields.update(overrides)
    return _cell(**fields)


class TestShadowCellSubjectInvariant:
    """A cell carries an escalation key iff it shadows an L0, and settles in its subject's kinds."""

    def test_a_steward_cell_keyed_by_its_l0_constructs(self):
        assert _steward_cell().escalation_id == _ESCALATION_ID

    def test_a_phase_cell_defaults_to_no_escalation_key(self):
        assert _cell().escalation_id is None

    @pytest.mark.parametrize('escalation_id', [None, '', '   '], ids=['none', 'empty', 'blank'])
    def test_a_steward_cell_without_an_escalation_key_is_refused(self, escalation_id):
        with pytest.raises(ValueError) as excinfo:
            _steward_cell(escalation_id=escalation_id)
        message = str(excinfo.value)
        assert 'escalation_id' in message
        assert repr(escalation_id) in message

    @pytest.mark.parametrize(
        'shape', [s for s in ShadowShape if s.subject is ShadowSubject.PHASE], ids=lambda s: s.value,
    )
    def test_a_phase_cell_carrying_an_escalation_key_is_refused(self, shape):
        with pytest.raises(ValueError) as excinfo:
            _cell(shape=shape, escalation_id=_ESCALATION_ID)
        message = str(excinfo.value)
        assert 'escalation_id' in message
        assert repr(_ESCALATION_ID) in message

    def test_a_steward_cell_settled_against_a_landing_is_refused(self):
        with pytest.raises(ValueError, match='reference_kind'):
            _steward_cell(**_SETTLED, reference_kind=ReferenceKind.LANDED, reference_sha='b' * 40)

    def test_an_implementer_cell_settled_against_an_l0_kind_is_refused(self):
        with pytest.raises(ValueError, match='reference_kind'):
            _cell(**_SETTLED, reference_kind=ReferenceKind.L0_RESOLVED)

    @pytest.mark.parametrize(
        'kind', sorted(ShadowSubject.L0.reference_kinds), ids=lambda k: k.value,
    )
    def test_a_steward_cell_settles_against_each_l0_kind(self, kind):
        assert _steward_cell(**_SETTLED, reference_kind=kind).reference_kind is kind


class TestL0ReferenceCoherence:
    """An l0 reference never carries a sha: ``carries_sha`` decides for every kind."""

    @pytest.mark.parametrize(
        'kind', sorted(ShadowSubject.L0.reference_kinds), ids=lambda k: k.value,
    )
    def test_a_settled_change_accepts_an_l0_kind_without_a_sha(self, kind):
        change = CellChange(state=ShadowCellState.SETTLED, at=_OPENED_AT, reference_kind=kind)
        assert change.reference_kind is kind

    @pytest.mark.parametrize(
        'kind', sorted(ShadowSubject.L0.reference_kinds), ids=lambda k: k.value,
    )
    def test_a_settled_change_refuses_an_l0_kind_with_a_sha(self, kind):
        with pytest.raises(ValueError, match='reference_sha'):
            CellChange(
                state=ShadowCellState.SETTLED, at=_OPENED_AT, reference_kind=kind,
                reference_sha='b' * 40,
            )

    @pytest.mark.parametrize(
        'kind', sorted(ShadowSubject.L0.reference_kinds), ids=lambda k: k.value,
    )
    def test_a_scoring_reference_accepts_an_l0_kind_without_a_sha(self, kind):
        assert ShadowReference(kind).sha is None

    @pytest.mark.parametrize(
        'kind', sorted(ShadowSubject.L0.reference_kinds), ids=lambda k: k.value,
    )
    def test_a_scoring_reference_refuses_an_l0_kind_with_a_sha(self, kind):
        with pytest.raises(ValueError, match='sha'):
            ShadowReference(kind, 'b' * 40)


class TestPerL0Key:
    """The unique key is (project, task, shape, candidate, escalation_id)."""

    def test_two_l0s_of_one_task_each_get_a_cell(self, store):
        store.insert_shadow_cell(_steward_cell())
        store.insert_shadow_cell(_steward_cell(cell_id='01JSTEWARDBBBBBBBBBBBBBBBB', escalation_id='esc-5382-2'))
        query = ShadowCellQuery(project_id='dark_factory', shape=ShadowShape.STEWARD)
        assert {c.escalation_id for c in store.find_shadow_cells(query)} == {
            _ESCALATION_ID, 'esc-5382-2',
        }

    def test_the_same_l0_twice_collides(self, store):
        store.insert_shadow_cell(_steward_cell())
        with pytest.raises(sqlite3.IntegrityError):
            store.insert_shadow_cell(_steward_cell(cell_id='01JSTEWARDBBBBBBBBBBBBBBBB'))

    def test_two_implementer_cells_of_one_task_still_collide(self, store):
        store.insert_shadow_cell(_cell())
        with pytest.raises(sqlite3.IntegrityError):
            store.insert_shadow_cell(_cell(cell_id='01JCELLBBBBBBBBBBBBBBBBBBB'))

    def test_a_query_by_escalation_id_reads_only_that_l0s_cells(self, store):
        store.insert_shadow_cell(_cell())
        store.insert_shadow_cell(_steward_cell())
        store.insert_shadow_cell(_steward_cell(cell_id='01JSTEWARDBBBBBBBBBBBBBBBB', escalation_id='esc-5382-2'))

        found = store.find_shadow_cells(
            ShadowCellQuery(project_id='dark_factory', escalation_id='esc-5382-2'),
        )

        assert [c.cell_id for c in found] == ['01JSTEWARDBBBBBBBBBBBBBBBB']
        assert len(store.find_shadow_cells(ShadowCellQuery(project_id='dark_factory'))) == 3


_PRE_5820_COLUMNS = tuple(
    f.name for f in dataclasses.fields(ShadowCell)
    if f.name not in ('escalation_id', 'tip_sha', *_ATTEMPT_COLUMNS)
)


def _pre_5820_runs_db(db_path: Path) -> None:
    """A runs.db whose shadow_cells predates task 5820: no escalation key, the triple index."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(f'CREATE TABLE shadow_cells ({", ".join(_PRE_5820_COLUMNS)})')
        conn.execute(
            'CREATE UNIQUE INDEX idx_shadow_cells_one_per_triple '
            'ON shadow_cells(project_id, task_id, shape, candidate)'
        )
        conn.commit()
    finally:
        conn.close()
    _raw_insert(db_path)


def _index_names(db_path: Path) -> set[str]:
    conn = sqlite3.connect(db_path)
    try:
        return {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'shadow_cells'"
            )
        }
    finally:
        conn.close()


class TestEscalationKeyMigration:
    """A pre-5820 runs.db gains the escalation key and trades the triple index for the per-L0 key."""

    def test_the_old_row_reads_no_escalation_key(self, db_path):
        _pre_5820_runs_db(db_path)
        RunStore(db_path)
        assert dict(_raw_row(db_path, '01JRAW')).get('escalation_id', 'absent') is None

    def test_the_triple_index_gives_way_to_the_per_l0_key(self, db_path):
        _pre_5820_runs_db(db_path)
        RunStore(db_path)
        indexes = _index_names(db_path)
        assert 'idx_shadow_cells_one_per_triple' not in indexes
        assert 'idx_shadow_cells_one_per_key' in indexes

    def test_the_migrated_db_admits_two_l0_cells_of_one_task(self, db_path):
        _pre_5820_runs_db(db_path)
        store = RunStore(db_path)
        store.insert_shadow_cell(_steward_cell())
        store.insert_shadow_cell(_steward_cell(cell_id='01JSTEWARDBBBBBBBBBBBBBBBB', escalation_id='esc-5382-2'))
        assert len(store.find_shadow_cells(ShadowCellQuery(project_id='dark_factory', task_id='5382'))) == 3

    def test_reopening_the_migrated_db_never_recreates_the_triple_index(self, db_path):
        _pre_5820_runs_db(db_path)
        store = RunStore(db_path)
        store.insert_shadow_cell(_steward_cell())
        store.insert_shadow_cell(_steward_cell(cell_id='01JSTEWARDBBBBBBBBBBBBBBBB', escalation_id='esc-5382-2'))

        RunStore(db_path)
        RunStore(db_path)

        assert 'idx_shadow_cells_one_per_triple' not in _index_names(db_path)

    def test_a_fresh_db_carries_only_the_per_l0_key(self, store, db_path):
        indexes = _index_names(db_path)
        assert 'idx_shadow_cells_one_per_key' in indexes
        assert 'idx_shadow_cells_one_per_triple' not in indexes


_TIP_SHA = 'c' * 40
_RUNNING = {'state': ShadowCellState.RUNNING, 'running_at': _OPENED_AT + timedelta(minutes=5)}
_RUN_ENDED_AT = _OPENED_AT + timedelta(hours=1)


class TestTipSha:
    """A workflow cell's final tip, kept so its ref stays discoverable from the row (task 11768)."""

    @pytest.mark.parametrize(
        'ended',
        [
            {'state': ShadowCellState.AWAITING_REFERENCE},
            {'state': ShadowCellState.CAP_EXCLUDED, 'reason': CellEndReason.STUCK.value},
        ],
        ids=lambda ended: ended['state'].value,
    )
    def test_a_run_ending_change_persists_the_tip(self, store, ended):
        store.insert_shadow_cell(_cell(**_RUNNING))
        change = CellChange(at=_RUN_ENDED_AT, tip_sha=_TIP_SHA, **ended)

        updated = store.advance_shadow_cell(
            _cell().cell_id, expected=ShadowCellState.RUNNING, change=change,
        )

        assert updated is not None
        assert updated.tip_sha == _TIP_SHA
        assert store.get_shadow_cell(updated.cell_id) == updated

    def test_a_change_that_ends_no_run_carries_no_tip(self):
        with pytest.raises(ValueError, match='tip_sha'):
            CellChange(state=ShadowCellState.OPENED, at=_OPENED_AT, tip_sha=_TIP_SHA)

    @pytest.mark.parametrize('tip_sha', ['', '   '], ids=['empty', 'blank'])
    def test_a_blank_tip_is_refused(self, tip_sha):
        with pytest.raises(ValueError, match='tip_sha'):
            CellChange(state=ShadowCellState.AWAITING_REFERENCE, at=_RUN_ENDED_AT, tip_sha=tip_sha)

    def test_an_existing_runs_db_without_the_column_gains_it_and_reads_no_tip(self, db_path):
        _pre_11768_runs_db(db_path)

        store = RunStore(db_path)

        assert dict(_raw_row(db_path, '01JRAW')).get('tip_sha', 'absent') is None
        stored = store.get_shadow_cell('01JRAW')
        assert stored is not None
        assert stored.tip_sha is None


def _pre_11768_runs_db(db_path: Path) -> None:
    """A runs.db whose shadow_cells predates task 11768: no tip_sha, nor any later column."""
    later = {'tip_sha', *_ATTEMPT_COLUMNS}
    columns = [f.name for f in dataclasses.fields(ShadowCell) if f.name not in later]
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(f'CREATE TABLE shadow_cells ({", ".join(columns)})')
        conn.commit()
    finally:
        conn.close()
    _raw_insert(db_path)
