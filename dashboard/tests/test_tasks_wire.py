"""The /api/v2/dashboard/tasks wire encoder: dashboard.data.tasks_wire::snapshot_entry.

The fixture rows carry every key ``active_tasks._build_task_row`` gives a row,
plus the ``started`` and ``deps`` an active row adds, because the encoder
refuses a row lacking a defaulted key.
"""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime
from typing import Any

import pytest
from _task_rows import complete_task_row
from _task_units import measured_unit
from _tasks_wire_node import expand_tasks_snapshot
from _tasks_wire_read import held_rows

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
    return complete_task_row(
        f'{project}/{task_id}',
        project,
        **{
            'title': f'task {task_id}',
            'created_at': '2026-11-12T09:10:17.253Z',
            'meta_files': ['src/alpha/core.py'],
            'deps': [{'id': f'{project}/1', 'done': False}],
            **overrides,
        },
    )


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


_TIMED_OUT_PROBE = {
    'loops': None, 'attempts': None, 'started': None,
    'runtime_offline': True, 'runtime_status': 'deadline_exceeded',
}
"""The runtime keys of every row of a project whose ``get_task_runtime_state`` probe timed out."""


def _served_rows(entry: dict[str, object]) -> list[dict[str, Any]]:
    rows = entry['rows']
    assert isinstance(rows, dict)
    value = rows['value']
    assert isinstance(value, list)
    return value


def _as_json(value: object) -> str:
    """*value* as canonical JSON text, which keeps ``False`` and ``0`` apart."""
    return json.dumps(value, sort_keys=True)


class TestRowDefaults:
    def test_a_row_list_entry_carries_the_five_keys_and_the_project_s_defaults(self):
        entry = snapshot_entry('alpha', measured_unit([_row(1)], as_of=_NOW))

        assert set(entry) == _SNAPSHOT_KEYS | {'row_defaults'}
        assert entry['row_defaults'] == {**dict(ROW_DEFAULTS), 'project': 'alpha'}

    def test_a_timed_out_probe_s_reading_crosses_once_for_the_whole_project(self):
        rows = [_row(n, **_TIMED_OUT_PROBE) for n in (1, 2, 3)]
        entry = snapshot_entry('alpha', measured_unit(rows, as_of=_NOW))

        assert entry['row_defaults'] == {**dict(ROW_DEFAULTS), **_TIMED_OUT_PROBE, 'project': 'alpha'}
        for served in _served_rows(entry):
            assert set(served) == {'id', 'title', 'created_at', 'deps'}

    def test_the_value_most_rows_share_is_the_default_and_the_odd_row_keeps_its_own(self):
        rows = [
            _row(1, status='in-progress', created_at_source=None),
            _row(2, status='in-progress'),
            _row(3, created_at_source=None),
        ]
        entry = snapshot_entry('alpha', measured_unit(rows, as_of=_NOW))

        defaults = entry['row_defaults']
        assert isinstance(defaults, dict)
        assert (defaults['status'], defaults['created_at_source']) == ('in-progress', None)
        kept = [
            {key: row[key] for key in ('status', 'created_at_source') if key in row}
            for row in _served_rows(entry)
        ]
        assert kept == [{}, {'created_at_source': 'stamped'}, {'status': 'pending'}]

    @pytest.mark.parametrize(('odd_value', 'shared'), [(False, 0), (0, False)])
    def test_a_default_is_derived_type_strictly(self, odd_value, shared):
        rows = [_row(1, loops=odd_value), _row(2, loops=shared), _row(3, loops=shared)]
        entry = snapshot_entry('alpha', measured_unit(rows, as_of=_NOW))

        defaults = entry['row_defaults']
        assert isinstance(defaults, dict)
        assert defaults['loops'] is shared
        odd, *rest = _served_rows(entry)
        assert odd['loops'] is odd_value
        assert all('loops' not in row for row in rest)

    def test_equal_lists_are_never_hoisted(self):
        deps = [{'id': 'reify:12', 'status': 'unknown'}]
        rows = [_row(n, external_deps=copy.deepcopy(deps)) for n in (1, 2)]
        entry = snapshot_entry('alpha', measured_unit(rows, as_of=_NOW))

        defaults = entry['row_defaults']
        assert isinstance(defaults, dict)
        assert defaults['external_deps'] == []
        assert [row['external_deps'] for row in _served_rows(entry)] == [deps, deps]

    def test_a_key_only_some_rows_carry_is_never_hoisted(self):
        rows = [_row(1), *(_row(n, status='deferred', deferral=None) for n in (2, 3))]
        entry = snapshot_entry('alpha', measured_unit(rows, as_of=_NOW))

        defaults = entry['row_defaults']
        assert isinstance(defaults, dict)
        assert 'deferral' not in defaults
        assert ['deferral' in row for row in _served_rows(entry)] == [False, True, True]

    def test_the_project_default_is_the_label_whatever_the_rows_name(self):
        rows = [_row(1), _row(2, project='beta'), _row(3, project='beta')]
        entry = snapshot_entry('alpha', measured_unit(rows, as_of=_NOW))

        defaults = entry['row_defaults']
        assert isinstance(defaults, dict)
        assert defaults['project'] == 'alpha'
        assert [row.get('project') for row in _served_rows(entry)] == [None, 'beta', 'beta']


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
            'zeta': measured_unit(
                [*(_row(n, project='zeta', **_TIMED_OUT_PROBE) for n in (1, 2, 3)), {**_busy_row(), 'project': 'zeta'}],
                as_of=_NOW,
            ),
            'delta': unmeasured_snapshot('delta', now=_NOW, reason='test', failure=SnapshotFailure.BUDGET),
            'epsilon': withhold_rows(measured_unit([_row(1, project='epsilon')], as_of=_NOW)),
        }

    def test_the_gate_s_reader_restores_the_served_rows_in_full(self):
        for label, unit in self._units().items():
            if unit.rows.value is not None:
                held = held_rows(snapshot_entry(label, unit))
                assert _as_json(held) == _as_json(wire_rows(unit.rows.value)), label

    @pytest.mark.large
    def test_the_expanded_snapshot_is_the_served_rows_in_full(self):
        """Compared as JSON text, because Python's ``==`` would let a decoded ``0`` stand in for a served ``False``."""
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

        assert _as_json(expand_tasks_snapshot(compact)) == _as_json(expected)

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
