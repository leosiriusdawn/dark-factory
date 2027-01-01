"""Every piece of scheduler state has a restart disposition in the register (INV-15).

The register is ``orchestrator/src/orchestrator/scheduler_restart_state.py``.
This guard reads the code of the scheduler and its collaborators for the names
they hold.  A name the code holds with no entry fails, and so does an entry
naming nothing, a name entered twice, and a restored or rebuilt entry whose
restart test does not exist.  The reader and its controls are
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
    facts_of_source,
    found_state,
    of_kind,
    owner_disagreements,
    register_gaps,
)
from _tree_scan import REPO_ROOT, TREE_PASS_XDIST_GROUP, TreePass
from shared.governed_exceptions import Debt, Policy, TaskRef, governed_exceptions

from orchestrator import scheduler_restart_state
from orchestrator.restart_register import StateName, dropped

sys.path.insert(0, str(REPO_ROOT / 'scripts'))

import governed_list_agreement

DROPPED_SCHEDULER_STATE = governed_exceptions(
    'orchestrator.scheduler_restart_state.dropped',
    'Scheduler state an orchestrator restart drops: each entry is owned by a live task that will make it '
    'survive, or is dropped by design under a ratification row.',
    sorted(dropped(scheduler_restart_state.ENTRIES)),
    default=Policy('inv12-scheduler-restart-drops-by-design'),
    default_covers=37,
    dispositions={
        'orchestrator/src/orchestrator/lock_table.py::ModuleLockTable._held (mid-work hold)': Debt(TaskRef(13856)),
        'orchestrator/src/orchestrator/lock_table.py::ModuleLockTable._parked (reserve_now park)': Debt(TaskRef(15761)),
        'orchestrator/src/orchestrator/scheduler.py::Scheduler._requeue_counts': Debt(TaskRef(15762)),
        'orchestrator/src/orchestrator/scheduler.py::Scheduler._transient_requeue_counts': Debt(TaskRef(15762)),
    },
)

# The family marker and shared group: shared/src/shared/whole_tree_guard_family.py::WHOLE_TREE_GUARD_MARKER, _tree_scan.py.
pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.xdist_group(TREE_PASS_XDIST_GROUP),
    pytest.mark.medium,
]

ORCHESTRATOR = 'orchestrator/src/orchestrator/'
SCHEDULER = ORCHESTRATOR + 'scheduler.py'
SCHEDULER_REGISTER = ORCHESTRATOR + 'scheduler_restart_state.py'
RECOVERY_EMISSION = ORCHESTRATOR + 'recovery_emission.py'
QUEUED_WORK_SETTLE = ORCHESTRATOR + 'queued_work_settle.py'

SCHEDULER_SCOPE = StateScope(
    files=frozenset(ORCHESTRATOR + name for name in (
        'age_anchors.py',
        'anchor_coverage_gate.py',
        'attempt_register.py',
        'delivered_check_premise_warn.py',
        'eligibility_clock.py',
        'held_key_index.py',
        'hold_history.py',
        'hold_report.py',
        'lock_table.py',
        'park_refusal.py',
        'passed_over.py',
        'pause_holds.py',
        'pin_journal.py',
        'pin_reservation.py',
        'queued_work_claim.py',
        'queued_work_later_start.py',
        'queued_work_main_conflicts.py',
        'queued_work_settle.py',
        'recovered_merge_holds.py',
        'requeue_ledger.py',
        'restored_hold.py',
        'resume_record.py',
        'resume_row_faults.py',
        'scheduler.py',
        'scheduler_priority_lookup.py',
        'starvation_state.py',
        'streaks.py',
        'tip_checks.py',
        'work_product.py',
    )),
    classes_alone=frozenset({(RECOVERY_EMISSION, 'RecoveryVetoStreakTracker')}),
    dataclass_fields_of=frozenset({(QUEUED_WORK_SETTLE, '_SettleRun')}),
)

TREE_ANALYSES = (STATE_FACTS,)


@pytest.fixture(scope='module')
def scheduler_state(tree_pass: TreePass) -> frozenset[StateName]:
    return found_state(tree_pass.facts(STATE_FACTS).values(), SCHEDULER_SCOPE)


@pytest.fixture(scope='module')
def live_register_gaps(scheduler_state: frozenset[StateName]) -> tuple[RegisterGap, ...]:
    return register_gaps(
        scheduler_state, scheduler_restart_state.ENTRIES, register=SCHEDULER_REGISTER, repo_root=REPO_ROOT,
    )


def test_the_pass_read_every_file_the_scope_names(tree_pass: TreePass) -> None:
    read = {file.path for file in tree_pass.facts(STATE_FACTS).values()}

    assert SCHEDULER_SCOPE.files <= read


def test_the_scope_finds_the_scheduler_and_each_class_it_names(scheduler_state: frozenset[StateName]) -> None:
    owners = {(name.path, name.owner) for name in scheduler_state}

    assert {(SCHEDULER, 'Scheduler'), *SCHEDULER_SCOPE.classes_alone, *SCHEDULER_SCOPE.dataclass_fields_of} <= owners


COMPONENT_NOTE = (
    'an undeclared attribute that holds a component whose file SCHEDULER_SCOPE does not list needs that file '
    "added to the scope, so the component's own state is declared too"
)


@pytest.mark.parametrize('kind', GapKind)
def test_the_register_agrees_with_the_code(live_register_gaps: tuple[RegisterGap, ...], kind: GapKind) -> None:
    gaps = of_kind(live_register_gaps, kind)
    notes = [COMPONENT_NOTE] if kind is GapKind.UNDECLARED else []

    assert not gaps, '\n'.join([f'{len(gaps)} gap(s):', *(gap.render() for gap in gaps), *notes])


def test_the_static_register_reads_every_declaration_here_as_it_evaluates() -> None:
    governed_list_agreement.assert_register_reads_as_evaluated(__file__, globals())


def test_every_dropped_entry_s_owner_agrees_with_its_declaration() -> None:
    assert owner_disagreements(dropped(scheduler_restart_state.ENTRIES), DROPPED_SCHEDULER_STATE) == ()


RECOVERY_EMISSION_SOURCE = """
    _EMITTED = {}

    class RecoveryVetoStreakTracker:
        def __init__(self):
            self._streaks = {}

    class Other:
        def __init__(self):
            self._x = 1
"""

QUEUED_WORK_SETTLE_SOURCE = """
    from dataclasses import dataclass, field

    @dataclass
    class _SettleRun:
        unknown_streak: int = 0
        alarm_ids: list[str] = field(default_factory=list)

    @dataclass(frozen=True)
    class Settled:
        verdict: str
"""


def scheduler_names_in(path: str, source: str) -> frozenset[StateName]:
    return found_state([facts_of_source(path, textwrap.dedent(source))], SCHEDULER_SCOPE)


def test_recovery_emission_contributes_the_veto_streak_tracker_alone() -> None:
    assert scheduler_names_in(RECOVERY_EMISSION, RECOVERY_EMISSION_SOURCE) == {
        StateName(RECOVERY_EMISSION, 'RecoveryVetoStreakTracker', '_streaks'),
    }


def test_the_settle_run_contributes_its_dataclass_fields() -> None:
    assert scheduler_names_in(QUEUED_WORK_SETTLE, QUEUED_WORK_SETTLE_SOURCE) == {
        StateName(QUEUED_WORK_SETTLE, '_SettleRun', 'unknown_streak'),
        StateName(QUEUED_WORK_SETTLE, '_SettleRun', 'alarm_ids'),
    }
