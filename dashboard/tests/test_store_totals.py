"""Tests for dashboard.data.memory::store_total_datum, a get_status answer as one store's total.

The fixtures below are get_status answers in the shape
``fused-memory/src/fused_memory/services/memory_service.py::get_status``
serves them: per-backend ``{connected[, error]}`` blocks, and
``projects[pid] = {graphiti_nodes, mem0_memories}`` where -1 marks a failed
count. Project ids are words that no reason's own prose contains, so a reason
naming a project is checked by substring.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from dashboard.data.datum import Datum, DatumState, unknown_datum, validate_datum
from dashboard.data.memory import (
    GRAPHITI_NODES,
    MEM0_MEMORIES,
    MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
    StoreCount,
    store_total_datum,
)

MEASURED_AT = datetime(2026, 10, 3, 12, 0, tzinfo=UTC)

_CONNECTED = {'connected': True}
_STATUS_CONNECTED_PROJECTS = {
    'graphiti': _CONNECTED,
    'mem0': _CONNECTED,
    'projects': {
        'alpha': {'graphiti_nodes': 10, 'mem0_memories': 5},
        'bravo': {'graphiti_nodes': 1, 'mem0_memories': 0},
    },
}
_STATUS_ONE_FAILED_PROJECT_EACH = {
    'graphiti': _CONNECTED,
    'mem0': _CONNECTED,
    'projects': {
        'alpha': {'graphiti_nodes': 10, 'mem0_memories': -1},
        'bravo': {'graphiti_nodes': -1, 'mem0_memories': 3},
    },
}
_STATUS_GRAPHITI_DISCONNECTED = {
    'graphiti': {'connected': False, 'error': 'falkordb down'},
    'mem0': _CONNECTED,
    'projects': {'alpha': {'graphiti_nodes': 0, 'mem0_memories': 5}},
}
_STATUS_GRAPHITI_DISCONNECTED_WITHOUT_AN_ERROR = {
    **_STATUS_GRAPHITI_DISCONNECTED, 'graphiti': {'connected': False},
}
_STATUS_GRAPHITI_CONNECTIVITY_UNREPORTED = {
    **_STATUS_GRAPHITI_DISCONNECTED, 'graphiti': {},
}
_STATUS_GRAPHITI_BLOCK_NOT_AN_OBJECT = {
    **_STATUS_GRAPHITI_DISCONNECTED, 'graphiti': 'falkordb down',
}
_STATUS_EVERY_GRAPHITI_COUNT_FAILED = {
    'graphiti': _CONNECTED,
    'mem0': _CONNECTED,
    'projects': {
        'alpha': {'graphiti_nodes': -1, 'mem0_memories': 2},
        'bravo': {'graphiti_nodes': -1, 'mem0_memories': 3},
    },
}
_STATUS_MALFORMED_PROJECT_ENTRIES = {
    'graphiti': _CONNECTED,
    'mem0': _CONNECTED,
    'projects': {
        'alpha': {'graphiti_nodes': 3},
        'bravo': 'garbage',
        'charlie': {},
    },
}
_STATUS_BOOL_COUNT = {
    'graphiti': _CONNECTED,
    'mem0': _CONNECTED,
    'projects': {
        'alpha': {'graphiti_nodes': True},
        'bravo': {'graphiti_nodes': 2},
    },
}
_STATUS_NO_PROJECTS = {'graphiti': _CONNECTED, 'mem0': _CONNECTED, 'projects': {}}
_STATUS_PROJECTS_UNSERVED = {'graphiti': _CONNECTED, 'mem0': _CONNECTED}

_COUNTS = pytest.mark.parametrize(
    'count', [GRAPHITI_NODES, MEM0_MEMORIES], ids=['graphiti', 'mem0'],
)


def _total(status, count: StoreCount) -> Datum[int]:
    return store_total_datum(status, count, measured_at=MEASURED_AT)


@_COUNTS
def test_offline_status_is_unknown_with_the_verbatim_error(count):
    datum = _total({'offline': True, 'error': 'X'}, count)

    assert datum == unknown_datum('X', MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS)


def test_offline_status_without_an_error_still_says_why():
    datum = _total({'offline': True}, GRAPHITI_NODES)

    assert datum.state is DatumState.UNKNOWN
    assert 'get_status' in (datum.reason or '')


def test_a_disconnected_backend_total_is_a_hole_not_its_zero_filled_counts():
    """get_status zero-fills a disconnected backend's per-project counts,
    so that 0 is not a measurement."""
    graphiti = _total(_STATUS_GRAPHITI_DISCONNECTED, GRAPHITI_NODES)
    mem0 = _total(_STATUS_GRAPHITI_DISCONNECTED, MEM0_MEMORIES)

    assert graphiti.state is DatumState.UNKNOWN
    assert graphiti.value is None
    assert 'falkordb down' in (graphiti.reason or '')
    assert mem0.state is DatumState.FRESH
    assert mem0.value == 5


def test_a_disconnected_backend_without_an_error_is_still_a_hole_naming_the_store():
    datum = _total(_STATUS_GRAPHITI_DISCONNECTED_WITHOUT_AN_ERROR, GRAPHITI_NODES)

    assert datum.state is DatumState.UNKNOWN
    assert datum.value is None
    assert 'graphiti' in (datum.reason or '')


def test_unreported_connectivity_is_a_hole_naming_the_store():
    datum = _total(_STATUS_GRAPHITI_CONNECTIVITY_UNREPORTED, GRAPHITI_NODES)

    assert datum.state is DatumState.UNKNOWN
    assert 'graphiti' in (datum.reason or '')


def test_a_backend_block_that_is_not_an_object_is_unreported_connectivity():
    """A block it cannot read reports no connectivity: one hole, not a raise
    that takes the whole /memory answer down with it."""
    graphiti = _total(_STATUS_GRAPHITI_BLOCK_NOT_AN_OBJECT, GRAPHITI_NODES)
    mem0 = _total(_STATUS_GRAPHITI_BLOCK_NOT_AN_OBJECT, MEM0_MEMORIES)

    assert graphiti == _total(_STATUS_GRAPHITI_CONNECTIVITY_UNREPORTED, GRAPHITI_NODES)
    assert mem0.state is DatumState.FRESH
    assert mem0.value == 5


def test_connected_backends_total_their_measured_project_counts():
    graphiti = _total(_STATUS_CONNECTED_PROJECTS, GRAPHITI_NODES)
    mem0 = _total(_STATUS_CONNECTED_PROJECTS, MEM0_MEMORIES)

    assert graphiti == Datum(
        11, MEASURED_AT, DatumState.FRESH, None, MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
    )
    assert mem0.state is DatumState.FRESH
    assert mem0.value == 5


def test_a_failed_project_count_makes_the_total_a_lower_bound_naming_it():
    graphiti = _total(_STATUS_ONE_FAILED_PROJECT_EACH, GRAPHITI_NODES)
    mem0 = _total(_STATUS_ONE_FAILED_PROJECT_EACH, MEM0_MEMORIES)

    assert graphiti.state is DatumState.LOWER_BOUND
    assert graphiti.value == 10
    assert 'bravo' in (graphiti.reason or '')
    assert 'alpha' not in (graphiti.reason or ''), 'a measured project is not a failure'
    assert mem0.state is DatumState.LOWER_BOUND
    assert mem0.value == 3
    assert 'alpha' in (mem0.reason or '')
    assert 'bravo' not in (mem0.reason or '')


def test_a_malformed_project_entry_counts_as_failed():
    """An entry that is not a mapping, or lacks the store's count, measured nothing."""
    datum = _total(_STATUS_MALFORMED_PROJECT_ENTRIES, GRAPHITI_NODES)

    assert datum.state is DatumState.LOWER_BOUND
    assert datum.value == 3
    assert 'bravo' in (datum.reason or '')
    assert 'charlie' in (datum.reason or '')
    assert 'alpha' not in (datum.reason or '')


def test_a_bool_count_is_not_a_measurement():
    """True is an int to isinstance; summed, it would quietly count as 1."""
    datum = _total(_STATUS_BOOL_COUNT, GRAPHITI_NODES)

    assert datum.state is DatumState.LOWER_BOUND
    assert datum.value == 2
    assert 'alpha' in (datum.reason or '')
    assert 'bravo' not in (datum.reason or '')


def test_every_project_count_failed_is_a_hole_not_a_vacuous_floor():
    datum = _total(_STATUS_EVERY_GRAPHITI_COUNT_FAILED, GRAPHITI_NODES)

    assert datum.state is DatumState.UNKNOWN
    assert datum.value is None
    assert 'alpha' in (datum.reason or '')
    assert 'bravo' in (datum.reason or '')


def test_a_connected_store_with_no_projects_is_a_measured_zero():
    datum = _total(_STATUS_NO_PROJECTS, GRAPHITI_NODES)

    assert datum.state is DatumState.FRESH
    assert datum.value == 0


def test_unserved_per_project_counts_are_a_hole():
    datum = _total(_STATUS_PROJECTS_UNSERVED, MEM0_MEMORIES)

    assert datum.state is DatumState.UNKNOWN
    assert datum.value is None


@_COUNTS
@pytest.mark.parametrize(
    'status',
    [
        {'offline': True, 'error': 'X'},
        {'offline': True},
        _STATUS_GRAPHITI_DISCONNECTED,
        _STATUS_GRAPHITI_DISCONNECTED_WITHOUT_AN_ERROR,
        _STATUS_GRAPHITI_CONNECTIVITY_UNREPORTED,
        _STATUS_CONNECTED_PROJECTS,
        _STATUS_ONE_FAILED_PROJECT_EACH,
        _STATUS_EVERY_GRAPHITI_COUNT_FAILED,
        _STATUS_MALFORMED_PROJECT_ENTRIES,
        _STATUS_BOOL_COUNT,
        _STATUS_NO_PROJECTS,
        _STATUS_PROJECTS_UNSERVED,
    ],
    ids=[
        'offline', 'offline-no-error', 'disconnected', 'disconnected-no-error',
        'connectivity-unreported', 'connected', 'one-failed-each', 'every-graphiti-failed',
        'malformed-entries', 'bool-count', 'no-projects', 'projects-unserved',
    ],
)
def test_result_passes_the_datum_contract(status, count):
    validate_datum(_total(status, count), MEASURED_AT)
