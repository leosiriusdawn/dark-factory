"""The /api/v2/dashboard/tasks wire encoder: dashboard.data.tasks_wire::snapshot_entry.

The fixture rows carry every key ``active_tasks._build_task_row`` gives a row,
plus the ``started`` and ``deps`` an active row adds, because the encoder
refuses a row lacking a defaulted key.
"""

from __future__ import annotations

import copy
from datetime import UTC, datetime
from typing import Any

import pytest
from _task_units import measured_unit
from _tasks_wire_node import expand_tasks_snapshot

from dashboard.data.active_tasks import IN_PROCESS_ROW_FIELDS, shape_terminal_rows, wire_rows
from dashboard.data.task_snapshot import (
    SnapshotFailure,
    TaskSnapshot,
    unmeasured_snapshot,
    withhold_rows,
)
from dashboard.data.tasks_wire import ROW_DEFAULTS, snapshot_entry

_NOW = datetime(2026, 1, 1, tzinfo=UTC)

_SNAPSHOT_KEYS = {'census', 'rows', 'in_progress_live', 'in_progress_stranded', 'skew_seconds'}
"""The five keys ``TaskSnapshot.to_wire`` renders."""

_DATUM_KEYS = ('as_of', 'state', 'reason', 'freshness_bound_seconds')


def _row(task_id: int, *, project: str = 'alpha', **overrides: Any) -> dict[str, Any]:
    """A complete active row with every defaulted key at its default, then *overrides*."""
    row: dict[str, Any] = {
        'id': f'{project}/{task_id}',
        'project': project,
        'title': f'task {task_id}',
        'status': 'pending',
        'agent': None,
        'loops': 0,
        'attempts': 0,
        'lane': None,
        'phase': None,
        'lane_state': None,
        'runtime_offline': False,
        'runtime_status': 'ok',
        'queued_work': None,
        'claimant_run_id': None,
        'heartbeat_at': None,
        'stranded': False,
        'created_at': '2026-11-12T09:10:17.253Z',
        'created_at_source': 'stamped',
        'meta_files': ['src/alpha/core.py'],
        'train': None,
        'external_deps': [],
        'prd': None,
        'started': 0,
        'deps': [{'id': f'{project}/1', 'done': False}],
    }
    row.update(overrides)
    return row


def _busy_row() -> dict[str, Any]:
    """An in-progress row on an offline runtime probe: every runtime key off its default."""
    return _row(
        7,
        status='in-progress',
        agent='claude-task-7',
        loops=2,
        attempts=3,
        lane='_lane-7',
        phase='EXECUTE',
        lane_state='assigned',
        runtime_offline=True,
        runtime_status='unreachable',
        queued_work={'files': ['a.py']},
        claimant_run_id='run-1/sess-1/pid=42',
        heartbeat_at='2026-01-01T00:00:00+00:00',
        stranded=True,
        created_at_source=None,
        train={'id': 'T1', 'order': 2},
        external_deps=[{'id': 'reify:12', 'status': 'unknown'}],
        prd='plans/x-prd.md',
        started=14,
    )


def _served_rows(entry: dict[str, object]) -> list[dict[str, Any]]:
    rows = entry['rows']
    assert isinstance(rows, dict)
    value = rows['value']
    assert isinstance(value, list)
    return value


class TestRowDefaults:
    def test_a_row_list_entry_carries_the_five_keys_and_the_project_s_defaults(self):
        entry = snapshot_entry('alpha', measured_unit([_row(1)], as_of=_NOW))

        assert set(entry) == _SNAPSHOT_KEYS | {'row_defaults'}
        assert entry['row_defaults'] == {**dict(ROW_DEFAULTS), 'project': 'alpha'}

    def test_the_defaults_are_the_eighteen_dominant_values(self):
        assert dict(ROW_DEFAULTS) == {
            'status': 'pending', 'agent': None, 'loops': 0, 'attempts': 0,
            'lane': None, 'phase': None, 'lane_state': None,
            'runtime_offline': False, 'runtime_status': 'ok', 'queued_work': None,
            'claimant_run_id': None, 'heartbeat_at': None, 'stranded': False,
            'created_at_source': 'stamped', 'train': None, 'external_deps': [],
            'prd': None, 'started': 0,
        }


class TestOmission:
    def test_a_row_at_every_default_serves_only_its_per_row_keys(self):
        entry = snapshot_entry('alpha', measured_unit([_row(1)], as_of=_NOW))

        assert _served_rows(entry) == [{
            'id': 'alpha/1',
            'title': 'task 1',
            'created_at': '2026-11-12T09:10:17.253Z',
            'deps': [{'id': 'alpha/1', 'done': False}],
        }]

    def test_every_value_off_its_default_is_kept(self):
        busy = _busy_row()
        entry = snapshot_entry('alpha', measured_unit([busy], as_of=_NOW))

        expected = {k: v for k, v in busy.items() if k not in {'project', 'meta_files'}}
        assert _served_rows(entry) == [expected]

    @pytest.mark.parametrize(
        ('key', 'value'),
        [('loops', False), ('attempts', False), ('started', False), ('stranded', 0),
         ('runtime_offline', 0), ('loops', 0.0)],
    )
    def test_the_equality_is_type_strict(self, key, value):
        entry = snapshot_entry('alpha', measured_unit([_row(1, **{key: value})], as_of=_NOW))

        served = _served_rows(entry)[0]
        assert key in served
        assert served[key] is value

    def test_a_row_of_another_project_keeps_its_own_project(self):
        entry = snapshot_entry('alpha', measured_unit([_row(1, project='beta')], as_of=_NOW))

        assert _served_rows(entry)[0]['project'] == 'beta'

    def test_a_deferral_key_is_served_whether_it_holds_a_record_or_none(self):
        recorded = _row(2, status='deferred', deferral={'kind': 'held_by_session'})
        unrecorded = _row(3, status='deferred', deferral=None)
        entry = snapshot_entry('alpha', measured_unit([recorded, unrecorded], as_of=_NOW))

        first, second = _served_rows(entry)
        assert first['deferral'] == {'kind': 'held_by_session'}
        assert 'deferral' in second
        assert second['deferral'] is None

    def test_no_served_row_carries_an_in_process_field(self):
        entry = snapshot_entry('alpha', measured_unit([_row(1), _busy_row()], as_of=_NOW))

        assert IN_PROCESS_ROW_FIELDS
        for served in _served_rows(entry):
            assert not IN_PROCESS_ROW_FIELDS & served.keys()


class TestRefusal:
    def test_a_row_lacking_a_defaulted_key_is_refused_naming_project_row_and_keys(self):
        partial = _row(5)
        del partial['stranded']
        del partial['created_at_source']

        with pytest.raises(ValueError, match='alpha') as refused:
            snapshot_entry('alpha', measured_unit([_row(1), partial], as_of=_NOW))

        message = str(refused.value)
        assert "'alpha/5'" in message
        assert "['created_at_source', 'stranded']" in message

    def test_a_row_lacking_its_project_is_refused(self):
        partial = _row(5)
        del partial['project']

        with pytest.raises(ValueError, match="'project'"):
            snapshot_entry('alpha', measured_unit([partial], as_of=_NOW))


class TestRowlessUnits:
    @pytest.mark.parametrize(
        'unit',
        [
            pytest.param(
                unmeasured_snapshot('alpha', now=_NOW, reason='test', failure=SnapshotFailure.UNREACHABLE),
                id='unmeasured',
            ),
            pytest.param(withhold_rows(measured_unit([_row(1)], as_of=_NOW)), id='census-projection'),
        ],
    )
    def test_a_unit_without_a_row_list_serves_exactly_its_five_keys(self, unit: TaskSnapshot):
        entry = snapshot_entry('alpha', unit)

        assert unit.rows.value is None
        assert set(entry) == _SNAPSHOT_KEYS
        assert entry == unit.to_wire()


class TestIsolation:
    def test_neither_the_rows_nor_the_unit_is_mutated(self):
        rows = [_row(1), _busy_row()]
        pristine = copy.deepcopy(rows)
        unit = measured_unit(rows, as_of=_NOW)
        wire_before = copy.deepcopy(unit.to_wire())

        snapshot_entry('alpha', unit)

        assert unit.rows.value == pristine
        assert unit.to_wire() == wire_before

    def test_the_entry_s_defaults_are_its_own(self):
        before = copy.deepcopy(dict(ROW_DEFAULTS))
        entry = snapshot_entry('alpha', measured_unit([_row(1)], as_of=_NOW))

        defaults = entry['row_defaults']
        assert isinstance(defaults, dict)
        defaults['external_deps'].append({'id': 'x', 'status': 'unknown'})
        defaults['status'] = 'done'

        assert dict(ROW_DEFAULTS) == before
        again = snapshot_entry('alpha', measured_unit([_row(1)], as_of=_NOW))
        assert again['row_defaults'] == {**before, 'project': 'alpha'}


class TestPreservation:
    def test_the_datum_and_row_identity_keys_cross_unchanged(self):
        rows = [_row(1), _busy_row()]
        unit = measured_unit(rows, as_of=_NOW)
        entry = snapshot_entry('alpha', unit)
        wire = unit.to_wire()

        for key in _SNAPSHOT_KEYS - {'rows'}:
            assert entry[key] == wire[key]
        served_datum = entry['rows']
        wire_datum = wire['rows']
        assert isinstance(served_datum, dict)
        assert isinstance(wire_datum, dict)
        for key in _DATUM_KEYS:
            assert served_datum[key] == wire_datum[key]
        for served, row in zip(_served_rows(entry), rows, strict=True):
            assert (served['id'], served['title'], served['deps']) == (row['id'], row['title'], row['deps'])


class TestRoundTrip:
    """The lossless property: the client's inverse restores exactly what was omitted."""

    @staticmethod
    def _units() -> dict[str, TaskSnapshot]:
        terminal = shape_terminal_rows(
            'gamma',
            [{'id': 4, 'title': 'finished', 'status': 'done', 'updated_at': '2026-01-01T00:00:00+00:00'}],
            now=_NOW,
        )
        return {
            'alpha': measured_unit(
                [
                    _row(1),
                    _busy_row(),
                    _row(2, status='deferred', deferral={'kind': 'held_by_session', 'holder': 'sess-1'}),
                    _row(3, status='deferred', deferral=None),
                    _row(8, loops=False, stranded=0),
                ],
                as_of=_NOW,
            ),
            'beta': measured_unit(
                [_row(1, project='beta', runtime_offline=True, runtime_status='not_configured',
                      loops=None, attempts=None, started=None)],
                as_of=_NOW,
            ),
            'gamma': measured_unit(terminal, as_of=_NOW),
            'delta': unmeasured_snapshot('delta', now=_NOW, reason='test', failure=SnapshotFailure.BUDGET),
            'epsilon': withhold_rows(measured_unit([_row(1, project='epsilon')], as_of=_NOW)),
        }

    @pytest.mark.large
    def test_the_expanded_snapshot_is_the_served_rows_in_full(self):
        units = self._units()
        compact = {label: snapshot_entry(label, unit) for label, unit in units.items()}

        expected = {}
        for label, unit in units.items():
            wire = unit.to_wire()
            if unit.rows.value is not None:
                rows = wire['rows']
                assert isinstance(rows, dict)
                wire['rows'] = {**rows, 'value': wire_rows(unit.rows.value)}
            expected[label] = wire

        assert expand_tasks_snapshot(compact) == expected

    @pytest.mark.large
    def test_deferral_s_absence_and_presence_both_survive(self):
        units = self._units()
        compact = {label: snapshot_entry(label, unit) for label, unit in units.items()}

        alpha = expand_tasks_snapshot(compact)['alpha']['rows']['value']
        assert [('deferral' in row, row.get('deferral')) for row in alpha] == [
            (False, None),
            (False, None),
            (True, {'kind': 'held_by_session', 'holder': 'sess-1'}),
            (True, None),
            (False, None),
        ]
