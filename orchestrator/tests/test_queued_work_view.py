"""The operator view of a start on queued work (plans/start-on-queued-work-prd.md 5.2, 5.6).

Driven through ``queued_work_view``'s public functions with a real attempt
register, real lock-table edges and the scheduler state's ``HolderRoles``.
No I/O.
"""

from __future__ import annotations

import collections.abc
import typing

from shared.built_on_edge import EdgeKind
from shared.scheduler_state import HolderRoles
from shared.task_runtime_state import BuiltOnAttempt

from orchestrator.attempt_register import AttemptOrigin, AttemptRegister, AttemptState
from orchestrator.lock_table import Edge
from orchestrator.queued_work_view import (
    LOCK_VIEW_READ_TRIES,
    BuiltOnView,
    merge_entry_waits,
    queued_work_lookup,
    queued_work_view,
    read_lock_views,
)
from orchestrator.workflow_types import WorkflowState


class _Scene:
    """N built on S (lock, sealed) and P (dependency, working)."""

    def __init__(self) -> None:
        self.register = AttemptRegister()
        self.s = self.register.create('S', AttemptOrigin.CLAIM)
        self.register.seal(self.s)
        self.p = self.register.create('P', AttemptOrigin.CLAIM)
        self.n = self.register.create('N', AttemptOrigin.CLAIM)
        self.edges = (
            Edge(attempt=self.n, built_on=self.s, kind=EdgeKind.LOCK),
            Edge(attempt=self.n, built_on=self.p, kind=EdgeKind.DEPENDENCY),
        )

    def view(
        self,
        *,
        phase: WorkflowState | None = WorkflowState.EXECUTE,
        holder_roles=None,
        held_keys=(),
    ):
        return queued_work_view(
            'N',
            phase=phase,
            attempts=self.register,
            edges=self.edges,
            holder_roles=holder_roles or {},
            held_keys=held_keys,
        )


class TestBuiltOn:
    def test_one_entry_per_edge_in_edge_order_with_the_attempts_state(self):
        scene = _Scene()
        view = scene.view()
        assert view is not None
        assert view.built_on == (
            BuiltOnView(task_id='S', attempt=scene.s.serial, kind=EdgeKind.LOCK, state=AttemptState.SEALED),
            BuiltOnView(task_id='P', attempt=scene.p.serial, kind=EdgeKind.DEPENDENCY, state=AttemptState.WORKING),
        )


class TestSealedHolders:
    def test_lists_other_sealed_holders_of_held_keys_only(self):
        scene = _Scene()
        roles = {
            'a.py': HolderRoles(writers=('N',), sealed=('S',)),
            'b.py': HolderRoles(writers=(), sealed=('N',)),
            'c.py': HolderRoles(writers=('N', 'P'), sealed=()),
            'd.py': HolderRoles(writers=(), sealed=('N', 'Q', 'S')),
            'e.py': HolderRoles(writers=(), sealed=('S',)),
        }
        view = scene.view(holder_roles=roles, held_keys=('a.py', 'b.py', 'c.py', 'd.py'))
        assert view is not None
        assert dict(view.sealed_holders) == {'a.py': ('S',), 'd.py': ('Q', 'S')}

    def test_sealed_holders_are_immutable(self):
        scene = _Scene()
        view = scene.view(
            holder_roles={'a.py': HolderRoles(sealed=('S',))}, held_keys=('a.py',),
        )
        assert view is not None
        assert not isinstance(view.sealed_holders, collections.abc.MutableMapping)


class TestMergeEntryWait:
    def test_empty_outside_merge(self):
        scene = _Scene()
        for phase in (None, WorkflowState.PLAN, WorkflowState.EXECUTE, WorkflowState.REVIEW):
            view = scene.view(phase=phase)
            assert view is not None
            assert view.merge_entry_wait == ()

    def test_in_merge_lists_the_live_built_on_attempts(self):
        scene = _Scene()
        view = scene.view(phase=WorkflowState.MERGE)
        assert view is not None
        assert [b.task_id for b in view.merge_entry_wait] == ['S', 'P']

    def test_an_ended_attempt_drops_out_of_the_wait(self):
        scene = _Scene()
        scene.register.end(scene.s)
        view = scene.view(phase=WorkflowState.MERGE)
        assert view is not None
        assert view.merge_entry_wait == (
            BuiltOnView(task_id='P', attempt=scene.p.serial, kind=EdgeKind.DEPENDENCY, state=AttemptState.WORKING),
        )
        assert view.built_on[0].state is AttemptState.ENDED


class TestNothingToShow:
    def test_no_edges_no_sealed_co_holder_no_wait_is_none(self):
        register = AttemptRegister()
        register.create('N', AttemptOrigin.CLAIM)
        assert queued_work_view(
            'N',
            phase=WorkflowState.MERGE,
            attempts=register,
            edges=(),
            holder_roles={'a.py': HolderRoles(writers=('N',), sealed=())},
            held_keys=('a.py',),
        ) is None


class TestMergeEntryWaits:
    def test_live_edges_in_merge(self):
        scene = _Scene()
        assert merge_entry_waits(WorkflowState.MERGE, scene.register, scene.edges) == scene.edges

    def test_nothing_in_any_other_phase(self):
        scene = _Scene()
        for phase in WorkflowState:
            if phase is WorkflowState.MERGE:
                continue
            assert merge_entry_waits(phase, scene.register, scene.edges) == ()
        assert merge_entry_waits(None, scene.register, scene.edges) == ()

    def test_nothing_when_every_edge_has_ended(self):
        scene = _Scene()
        scene.register.end(scene.s)
        scene.register.end(scene.p)
        assert merge_entry_waits(WorkflowState.MERGE, scene.register, scene.edges) == ()


class TestWireContract:
    def test_wire_state_vocabulary_equals_attempt_state(self):
        wire = set(typing.get_args(BuiltOnAttempt.model_fields['state'].annotation))
        assert wire == {s.value for s in AttemptState}

    def test_view_values_validate_into_the_wire_model(self):
        """No ValidationError is the whole claim; the escalation suite drives the real projection
        (escalation/tests/test_task_runtime_state_tool.py::TestQueuedWorkFacet)."""
        scene = _Scene()
        view = scene.view()
        assert view is not None
        for built_on in view.built_on:
            BuiltOnAttempt.model_validate({
                'task_id': built_on.task_id,
                'attempt': built_on.attempt,
                'kind': built_on.kind,
                'state': str(built_on.state),
            })


class _LockTable:
    """The lock table's two views; the first *broken* reads raise as a concurrent mutation does."""

    def __init__(self, roles, held, *, broken: int = 0) -> None:
        self.roles = roles
        self.held = held
        self.broken = broken
        self.reads = 0

    def snapshot_holder_roles(self):
        self.reads += 1
        if self.broken:
            self.broken -= 1
            raise RuntimeError('dictionary changed size during iteration')
        return dict(self.roles)

    def snapshot_held_by_task(self):
        return dict(self.held)


class TestReadLockViews:
    def test_reads_both_views(self):
        table = _LockTable({'a.py': (('N',), ('S',))}, {'N': ('a.py',), 'S': ('a.py',)})
        views = read_lock_views(table)
        assert views is not None
        assert dict(views.holder_roles) == {'a.py': HolderRoles(writers=('N',), sealed=('S',))}
        assert dict(views.held_by_task) == {'N': ('a.py',), 'S': ('a.py',)}

    def test_a_read_broken_by_a_concurrent_mutation_is_retried(self):
        table = _LockTable({'a.py': ((), ('S',))}, {'S': ('a.py',)}, broken=LOCK_VIEW_READ_TRIES - 1)
        views = read_lock_views(table)
        assert views is not None
        assert table.reads == LOCK_VIEW_READ_TRIES
        assert dict(views.held_by_task) == {'S': ('a.py',)}

    def test_every_try_broken_is_none(self):
        table = _LockTable({}, {}, broken=LOCK_VIEW_READ_TRIES)
        assert read_lock_views(table) is None
        assert table.reads == LOCK_VIEW_READ_TRIES


class TestQueuedWorkLookup:
    def test_answers_each_tasks_facet_from_one_lock_table_read(self):
        scene = _Scene()
        table = _LockTable({'a.py': (('N',), ('S',))}, {'N': ('a.py',), 'S': ('a.py',)})
        lookup = queued_work_lookup(
            table,
            attempts=scene.register,
            built_on_of=lambda task_id: scene.edges if task_id == 'N' else (),
            phase_of=lambda task_id: WorkflowState.MERGE if task_id == 'N' else None,
        )
        assert lookup is not None
        view = lookup('N')
        assert view is not None
        assert dict(view.sealed_holders) == {'a.py': ('S',)}
        assert [b.task_id for b in view.merge_entry_wait] == ['S', 'P']
        assert lookup('S') is None
        assert table.reads == 1

    def test_an_unreadable_lock_table_is_no_lookup(self):
        scene = _Scene()
        lookup = queued_work_lookup(
            _LockTable({}, {}, broken=LOCK_VIEW_READ_TRIES),
            attempts=scene.register,
            built_on_of=lambda _task_id: scene.edges,
            phase_of=lambda _task_id: None,
        )
        assert lookup is None
