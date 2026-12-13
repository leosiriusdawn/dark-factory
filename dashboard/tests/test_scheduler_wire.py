"""The /api/v2/dashboard/scheduler wire codec: dashboard.data.scheduler_wire::compact_scheduler.

The fixtures are legacy rows, modules and pins in the shapes the collector in
dashboard/src/dashboard/data/scheduler.py emits: _compose_rows and
_stranded_park_rows for rows, _module_contention_counts for modules.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest
from _scheduler_wire_node import expand_scheduler_wire

from dashboard.data.scheduler_wire import (
    MODULE_DEFAULTS,
    ROW_DEFAULTS,
    CompactionMemo,
    compact_scheduler,
)

ALPHA_ROOT = '/srv/projects/alpha'
BETA_ROOT = '/srv/projects/beta'
SHARED_PATH = 'src/shared/util'
ALPHA_PATH = 'src/alpha/core'
GHOST_PATH = 'src/ghost/gone'


def _row(task_id: str, project: str, root: str, **fields: Any) -> dict[str, Any]:
    """A _compose_rows row: every field at the value a task with no scheduler state gets."""
    return {
        'task_id': task_id,
        'title': f'Task {task_id} of {project}',
        'declared_priority': None,
        'effective_priority': None,
        'priority_differs': False,
        'skip_count': 0,
        'park_state': None,
        'age_seconds': 0,
        'lock_set': [],
        'pinned': False,
        'reserve_now': False,
        'boost_tier': None,
        'ttl_until': None,
        'project': project,
        'project_root': root,
        **fields,
    }


def _module(path: str, project: str, **fields: Any) -> dict[str, Any]:
    """A _module_contention_counts entry for a free, unparked module."""
    return {
        'path': path,
        'holders': [],
        'holder': None,
        'at_holder_limit': False,
        'contention': 0,
        'project': project,
        'holder_project': None,
        'holder_live': None,
        'parked_by': None,
        'parked_by_project': None,
        'parked_owner_live': False,
        'park_stack': [],
        'has_dead_park': False,
        **fields,
    }


def _plain_row() -> dict[str, Any]:
    """(a) Every override field at its default, a non-empty lock set, an effective priority."""
    return _row(
        '101', 'alpha', ALPHA_ROOT,
        effective_priority='high', priority_differs=True,
        lock_set=[SHARED_PATH, ALPHA_PATH],
    )


def _pinned_row() -> dict[str, Any]:
    """(b) Pinned, boosted, skipped and parked, with an empty lock set."""
    return _row(
        '102', 'alpha', ALPHA_ROOT,
        pinned=True, boost_tier='urgent', ttl_until='2026-12-14T00:00:00+00:00',
        skip_count=3, age_seconds=420,
        park_state={'modules': [ALPHA_PATH], 'installed_at': '2026-12-13T20:00:00+00:00'},
    )


def _stranded_row() -> dict[str, Any]:
    """(c) A dead park owner's synthetic row, parked on a path no module entry names."""
    return _row(
        '909', 'beta', BETA_ROOT,
        title='(stranded park)',
        park_state={'modules': [GHOST_PATH], 'installed_at': '2026-12-13T19:00:00+00:00'},
        age_seconds=3600,
        lock_set=[GHOST_PATH],
        stranded=True,
        parked_owner_live=False,
    )


def _beta_row() -> dict[str, Any]:
    """(d) A beta task wanting the path an alpha module also carries."""
    return _row('201', 'beta', BETA_ROOT, lock_set=[SHARED_PATH])


def _held_module() -> dict[str, Any]:
    """(e) A module two alpha tasks want, held to its limit by one of them."""
    return _module(
        SHARED_PATH, 'alpha',
        holders=['101'], holder='101', at_holder_limit=True, contention=2,
        holder_project='alpha', holder_live=True,
    )


def _parked_module() -> dict[str, Any]:
    """(e) A module parked by a live owner over a dead shadowed one."""
    return _module(
        ALPHA_PATH, 'alpha',
        contention=1,
        parked_by='150', parked_by_project='alpha', parked_owner_live=True,
        park_stack=[
            {'owner': '140', 'installed_at': '2026-12-13T18:00:00+00:00', 'live': False},
            {'owner': '150', 'installed_at': '2026-12-13T18:30:00+00:00', 'live': True},
        ],
        has_dead_park=True,
    )


def _beta_shared_module() -> dict[str, Any]:
    """(d) Beta's own entry for the path alpha's held module also names."""
    return _module(SHARED_PATH, 'beta', contention=1)


def _pins() -> list[dict[str, Any]]:
    """(f) One pin per project."""
    return [
        {'task_id': '102', 'order': 0, 'project': 'alpha', 'project_root': ALPHA_ROOT},
        {'task_id': '201', 'order': 1, 'project': 'beta', 'project_root': BETA_ROOT},
    ]


def _rows() -> list[dict[str, Any]]:
    return [_plain_row(), _pinned_row(), _stranded_row(), _beta_row()]


def _modules() -> list[dict[str, Any]]:
    return [_held_module(), _parked_module(), _beta_shared_module()]


def _compact(rows=None, modules=None, pin_queue=None) -> dict[str, Any]:
    return compact_scheduler(
        rows=_rows() if rows is None else rows,
        modules=_modules() if modules is None else modules,
        pin_queue=_pins() if pin_queue is None else pin_queue,
    )


def _by_task(wire: dict[str, Any], task_id: str) -> dict[str, Any]:
    (row,) = [row for row in wire['rows'] if row['task_id'] == task_id]
    return row


def _paths_of(wire: dict[str, Any], indices: list[int]) -> list[str]:
    return [wire['paths'][i] for i in indices]


def test_the_wire_carries_exactly_the_compact_keys():
    assert set(_compact()) == {
        'rows', 'modules', 'pin_queue', 'paths', 'project_roots', 'row_defaults', 'module_defaults',
    }


# -- 1. Default-valued keys are omitted; the defaults cross once ---------------


def test_a_row_with_every_override_at_its_default_omits_those_keys():
    row = _by_task(_compact(), '101')

    assert {k: v for k, v in row.items() if k != 'lock_ix'} == {
        'task_id': '101',
        'title': 'Task 101 of alpha',
        'effective_priority': 'high',
        'priority_differs': True,
        'project': 'alpha',
    }


def test_a_row_keeps_every_non_default_value_verbatim():
    row = _by_task(_compact(), '102')

    assert row == {
        'task_id': '102',
        'title': 'Task 102 of alpha',
        'skip_count': 3,
        'park_state': {'modules': [ALPHA_PATH], 'installed_at': '2026-12-13T20:00:00+00:00'},
        'age_seconds': 420,
        'pinned': True,
        'boost_tier': 'urgent',
        'ttl_until': '2026-12-14T00:00:00+00:00',
        'project': 'alpha',
    }


def test_a_stranded_row_keeps_its_markers_though_they_are_falsy():
    row = _by_task(_compact(), '909')

    assert row['stranded'] is True
    assert row['parked_owner_live'] is False
    assert row['title'] == '(stranded park)'


def test_a_module_omits_its_default_valued_keys_and_keeps_the_rest():
    wire = _compact()
    held, parked, beta_shared = wire['modules']

    assert {k: v for k, v in held.items() if k != 'path_ix'} == {
        'holders': ['101'], 'holder': '101', 'at_holder_limit': True, 'contention': 2,
        'project': 'alpha', 'holder_project': 'alpha', 'holder_live': True,
    }
    assert {k: v for k, v in parked.items() if k != 'path_ix'} == {
        'contention': 1, 'project': 'alpha',
        'parked_by': '150', 'parked_by_project': 'alpha', 'parked_owner_live': True,
        'park_stack': _parked_module()['park_stack'], 'has_dead_park': True,
    }
    assert {k: v for k, v in beta_shared.items() if k != 'path_ix'} == {
        'contention': 1, 'project': 'beta',
    }


def test_the_defaults_cross_once_and_equal_the_constants():
    wire = _compact()

    assert wire['row_defaults'] == dict(ROW_DEFAULTS)
    assert wire['module_defaults'] == dict(MODULE_DEFAULTS)


def test_the_shipped_defaults_are_not_the_constants_own_containers():
    wire = _compact()
    wire['row_defaults']['lock_ix'].append(0)
    wire['module_defaults']['holders'].append('x')

    assert ROW_DEFAULTS['lock_ix'] == []
    assert MODULE_DEFAULTS['holders'] == []


# -- 2. Each path crosses once ------------------------------------------------


def test_each_path_crosses_once():
    paths = _compact()['paths']

    assert len(paths) == len(set(paths))
    assert set(paths) == {SHARED_PATH, ALPHA_PATH, GHOST_PATH}


def test_lock_ix_rebuilds_each_rows_lock_set_in_order():
    wire = _compact()

    for legacy in _rows():
        row = _by_task(wire, legacy['task_id'])
        assert _paths_of(wire, row.get('lock_ix', [])) == legacy['lock_set']


def test_path_ix_names_each_modules_path():
    wire = _compact()

    assert [wire['paths'][m['path_ix']] for m in wire['modules']] == [m['path'] for m in _modules()]


def test_no_compacted_entry_carries_lock_set_or_path():
    wire = _compact()

    assert not [row for row in wire['rows'] if 'lock_set' in row]
    assert not [module for module in wire['modules'] if 'path' in module]


def test_an_empty_lock_set_is_omitted():
    assert ROW_DEFAULTS['lock_ix'] == []
    assert 'lock_ix' not in _by_task(_compact(), '102')


# -- 3. project_root crosses once per project ---------------------------------


def test_project_root_crosses_once_per_project():
    wire = _compact()

    assert not [entry for entry in wire['rows'] + wire['pin_queue'] if 'project_root' in entry]
    assert wire['project_roots'] == {'alpha': ALPHA_ROOT, 'beta': BETA_ROOT}


def test_pins_keep_everything_but_their_root():
    assert _compact()['pin_queue'] == [
        {'task_id': '102', 'order': 0, 'project': 'alpha'},
        {'task_id': '201', 'order': 1, 'project': 'beta'},
    ]


# -- 4. Pure: inputs untouched, repeatable ------------------------------------


def test_the_inputs_are_not_mutated():
    rows, modules, pins = _rows(), _modules(), _pins()
    before = copy.deepcopy((rows, modules, pins))

    compact_scheduler(rows=rows, modules=modules, pin_queue=pins)

    assert (rows, modules, pins) == before


def test_compacting_the_same_inputs_twice_gives_equal_results():
    rows, modules, pins = _rows(), _modules(), _pins()

    first = compact_scheduler(rows=rows, modules=modules, pin_queue=pins)
    second = compact_scheduler(rows=rows, modules=modules, pin_queue=pins)

    assert first == second


# -- 4b. One compaction per snapshot -----------------------------------------


def test_the_memo_compacts_the_same_input_lists_once():
    memo = CompactionMemo()
    rows, modules, pins = _rows(), _modules(), _pins()

    first = memo.compact(rows=rows, modules=modules, pin_queue=pins)
    second = memo.compact(rows=rows, modules=modules, pin_queue=pins)

    assert first == compact_scheduler(rows=rows, modules=modules, pin_queue=pins)
    assert all(a is b for a, b in zip(first['rows'], second['rows'], strict=True))
    assert all(a is b for a, b in zip(first['modules'], second['modules'], strict=True))


def test_the_memo_compacts_again_when_any_input_is_a_different_list():
    memo = CompactionMemo()
    rows, modules, pins = _rows(), _modules(), _pins()
    memo.compact(rows=rows, modules=modules, pin_queue=pins)

    assert memo.compact(rows=[_beta_row()], modules=modules, pin_queue=pins)['rows'] == [
        _by_task(_compact(), '201'),
    ]
    assert memo.compact(rows=rows, modules=[], pin_queue=pins)['modules'] == []
    assert memo.compact(rows=rows, modules=[], pin_queue=[])['pin_queue'] == []


def test_the_memo_hands_each_call_its_own_top_level_containers():
    memo = CompactionMemo()
    rows, modules, pins = _rows(), _modules(), _pins()
    first = memo.compact(rows=rows, modules=modules, pin_queue=pins)
    for value in first.values():
        if isinstance(value, list):
            value.append('sentinel')
        else:
            value['sentinel'] = True

    assert memo.compact(rows=rows, modules=modules, pin_queue=pins) == _compact()


# -- 5. Invariants refused loudly ---------------------------------------------


def test_one_label_with_two_roots_is_refused_naming_the_label_and_both_roots():
    rows = [_plain_row(), _row('103', 'alpha', '/elsewhere/alpha')]

    with pytest.raises(ValueError, match='alpha') as excinfo:
        _compact(rows=rows)

    assert ALPHA_ROOT in str(excinfo.value)
    assert '/elsewhere/alpha' in str(excinfo.value)


def test_a_pin_whose_root_disagrees_with_its_projects_rows_is_refused():
    pins = [{'task_id': '102', 'order': 0, 'project': 'alpha', 'project_root': '/elsewhere/alpha'}]

    with pytest.raises(ValueError, match='/elsewhere/alpha'):
        _compact(pin_queue=pins)


def test_a_row_missing_a_defaulted_key_is_refused_naming_the_row_and_the_keys():
    row = _plain_row()
    del row['skip_count'], row['ttl_until']

    with pytest.raises(ValueError) as excinfo:
        _compact(rows=[row])

    message = str(excinfo.value)
    for expected in ('alpha', '101', 'skip_count', 'ttl_until'):
        assert expected in message


def test_a_row_missing_its_lock_set_is_refused():
    row = _plain_row()
    del row['lock_set']

    with pytest.raises(ValueError, match='lock_set'):
        _compact(rows=[row])


def test_a_module_missing_a_defaulted_key_is_refused_naming_the_module_and_the_keys():
    module = _held_module()
    del module['holder_live']

    with pytest.raises(ValueError) as excinfo:
        _compact(modules=[module])

    message = str(excinfo.value)
    for expected in ('alpha', SHARED_PATH, 'holder_live'):
        assert expected in message


@pytest.mark.parametrize('project', [None, 7])
def test_a_row_whose_project_is_not_a_str_is_refused_naming_it(project):
    row = _plain_row()
    row['project'] = project

    with pytest.raises(ValueError, match=repr(project)):
        _compact(rows=[row])


@pytest.mark.parametrize('project', [None, 7])
def test_a_pin_whose_project_is_not_a_str_is_refused_naming_it(project):
    pins = [{'task_id': '102', 'order': 0, 'project': project, 'project_root': ALPHA_ROOT}]

    with pytest.raises(ValueError, match=repr(project)):
        _compact(pin_queue=pins)


# -- Round trip through the client's decoder ----------------------------------


@pytest.mark.large
def test_the_client_decoder_restores_the_legacy_rows_modules_and_pins_exactly():
    rows, modules, pins = _rows(), _modules(), _pins()

    expanded = expand_scheduler_wire(compact_scheduler(rows=rows, modules=modules, pin_queue=pins))

    assert expanded['rows'] == rows
    assert expanded['modules'] == modules
    assert expanded['pin_queue'] == pins
