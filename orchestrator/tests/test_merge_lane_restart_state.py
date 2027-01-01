"""Every piece of merge-lane state has a restart disposition in the register (INV-15).

The register is ``orchestrator/src/orchestrator/merge_lane/restart_state.py``.
This guard reads the lane's code for the names it holds, plus the fields of
``MergeRequest`` and the attributes of ``verify_runner.py::HostAllocator``.
A name the code holds with no entry fails, and so does an entry naming
nothing, a name entered twice, and a restored or rebuilt entry whose restart
test does not exist.  The reader and its controls are
``_restart_register_scan.py`` and ``test_restart_register_scan.py``.
"""
from __future__ import annotations

import sys
import textwrap

import pytest
from _restart_register_scan import (
    STATE_FACTS,
    GapKind,
    RegisterGap,
    StateScope,
    by_file,
    facts_of_source,
    found_state,
    of_kind,
    owner_disagreements,
    register_gaps,
    undeclared_detail,
)
from _tree_scan import REPO_ROOT, TREE_PASS_XDIST_GROUP, TreePass
from shared.governed_exceptions import Debt, Policy, TaskRef, governed_exceptions

from orchestrator.merge_lane import restart_state
from orchestrator.restart_register import StateName, dropped

sys.path.insert(0, str(REPO_ROOT / 'scripts'))

import governed_list_agreement

DROPPED_LANE_STATE = governed_exceptions(
    'orchestrator.merge_lane.restart_state.dropped',
    'Merge-lane scheduling state an orchestrator restart drops: each entry is owned by a live task or '
    'ticket that will make it survive, or is dropped by design under a ratification row.',
    sorted(dropped(restart_state.ENTRIES)),
    default=Policy('inv12-merge-lane-restart-drops-by-design'),
    default_covers=60,
    dispositions={
        'orchestrator/src/orchestrator/merge_lane/gates.py::_QUEUE_VERIFIED_MAIN_TIPS': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/halt.py::HaltState._lane_halt (main-health hold)': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/halt.py::HaltState._lane_halt_owner (main-health hold)': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyCounters._dead_verify_aborts': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyCounters._verify_attempts': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake._redispatch': Debt(TaskRef(10217)),
        'orchestrator/src/orchestrator/merge_lane/types.py::MainHealthAutoHealRegistry._attempts': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/types.py::MergeRequest.merge_first_enqueued_at': Debt(TaskRef(5623)),
        'orchestrator/src/orchestrator/merge_lane/types.py::MergeRequest.submitted_by_settle': Debt(TaskRef(5623)),
        'orchestrator/src/orchestrator/merge_lane/verify_dispatch.py::VerifyDispatcher._counters': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::MergeMetrics._landings': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._free_at_trip': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._landings_at_trip': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._samples': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::NoLandingsCircuitBreaker._tripped': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._contended_lease_first_defer_at': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._contended_lease_last_defer_at': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._contended_lease_requeues': Debt(TaskRef(15541)),
        'orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker.auto_heal_registry': Debt(TaskRef(9176)),
        'orchestrator/src/orchestrator/merge_lane/host_quarantine.py::HostQuarantine._unproven_since': Policy('inv12-merge-lane-restart-drops-by-design'),
        'orchestrator/src/orchestrator/merge_lane/host_quarantine.py::HostQuarantine._unresolved_cancels': Policy('inv12-merge-lane-restart-drops-by-design'),
        'orchestrator/src/orchestrator/verify_runner.py::HostAllocator._draining': Policy('inv12-merge-lane-restart-drops-by-design'),
        'orchestrator/src/orchestrator/verify_runner.py::HostAllocator._parked_at': Policy('inv12-merge-lane-restart-drops-by-design'),
    },
)

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

LANE_DIRECTORY = 'orchestrator/src/orchestrator/merge_lane/'
LANE_REGISTER = LANE_DIRECTORY + 'restart_state.py'
VERIFY_RUNNER = 'orchestrator/src/orchestrator/verify_runner.py'

LANE_SCOPE = StateScope(
    directories=(LANE_DIRECTORY,),
    classes_alone=frozenset({(VERIFY_RUNNER, 'HostAllocator')}),
    dataclass_fields_of=frozenset({(LANE_DIRECTORY + 'types.py', 'MergeRequest')}),
)

TREE_ANALYSES = (STATE_FACTS,)


@pytest.fixture(scope='module')
def live_register_gaps(tree_pass: TreePass) -> tuple[RegisterGap, ...]:
    found = found_state(tree_pass.facts(STATE_FACTS).values(), LANE_SCOPE)
    return register_gaps(found, restart_state.ENTRIES, register=LANE_REGISTER, repo_root=REPO_ROOT)


def test_the_pass_saw_the_lane_s_sources(tree_pass: TreePass) -> None:
    facts = {file.path: file for file in tree_pass.facts(STATE_FACTS).values()}

    assert facts[LANE_DIRECTORY + 'worker.py'].class_attributes
    assert ('HostAllocator', '_slots') in facts[VERIFY_RUNNER].class_attributes


def test_every_name_the_code_holds_has_a_register_entry(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.UNDECLARED)

    assert not gaps, f'{len(gaps)} name(s) the merge lane holds have no restart disposition; {undeclared_detail(LANE_REGISTER)}:\n{by_file(gaps)}'


def test_no_register_entry_names_state_the_code_no_longer_holds(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.STALE)

    assert not gaps, 'remove the entries naming state the code no longer holds:\n' + by_file(gaps)


def test_no_name_is_registered_twice(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.DUPLICATE)

    assert not gaps, '\n'.join(gap.render() for gap in gaps)


def test_every_restored_or_rebuilt_entry_names_a_restart_test_that_exists(live_register_gaps: tuple[RegisterGap, ...]) -> None:
    gaps = of_kind(live_register_gaps, GapKind.MISSING_RESTART_TEST)

    assert not gaps, '\n'.join(gap.render() for gap in gaps)


def test_the_register_reads_every_declaration_here_as_it_evaluates() -> None:
    governed_list_agreement.assert_register_reads_as_evaluated(__file__, globals())


def test_every_dropped_entry_s_owner_agrees_with_its_declaration() -> None:
    assert owner_disagreements(dropped(restart_state.ENTRIES), DROPPED_LANE_STATE) == ()


def lane_names_in(path: str, source: str) -> frozenset[StateName]:
    return found_state([facts_of_source(path, textwrap.dedent(source))], LANE_SCOPE)


VERIFY_RUNNER_SOURCE = """
    REGISTRY = {}

    class HostAllocator:
        def __init__(self):
            self._slots = {}
            self._claimants = set()

    class Other:
        def __init__(self):
            self._x = 1
"""

TYPES_SOURCE = """
    import typing
    from dataclasses import dataclass, field
    from typing import ClassVar

    @dataclass
    class MergeRequest:
        task_id: str
        lane: str = field(default='normal')
        KIND: ClassVar[str] = 'merge'
        PLAIN: typing.ClassVar = 'x'

    @dataclass
    class Other:
        unscoped: int
"""


def test_verify_runner_contributes_host_allocator_alone() -> None:
    assert lane_names_in(VERIFY_RUNNER, VERIFY_RUNNER_SOURCE) == {
        StateName(VERIFY_RUNNER, 'HostAllocator', '_slots'),
        StateName(VERIFY_RUNNER, 'HostAllocator', '_claimants'),
    }


def test_merge_request_contributes_its_dataclass_fields_but_not_a_class_var() -> None:
    path = LANE_DIRECTORY + 'types.py'

    assert lane_names_in(path, TYPES_SOURCE) == {
        StateName(path, 'MergeRequest', 'task_id'),
        StateName(path, 'MergeRequest', 'lane'),
    }
