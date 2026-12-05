"""The scheduler's decision of whether, and on what attempts, a pending task may start on queued work.

``plans/start-on-queued-work-prd.md`` sections 5.3 and 5.4, decided on plain
values: attempts from a real register, and the holder, dependency and check
facts the scheduler gathers at its claim and its read step.
"""

from __future__ import annotations

import pytest

from orchestrator.attempt_register import AttemptId, AttemptOrigin, AttemptRegister, AttemptState
from orchestrator.delivered_checks import ChecksAtCommit
from orchestrator.lock_table import Edge, EdgeKind
from orchestrator.queued_work_claim import (
    BuiltOnPlan,
    ClaimFacts,
    PlannedEdge,
    QueuedWorkRefusal,
    SealedHolder,
    UnfinishedDependency,
    dependency_start_refusal,
    plan_built_on,
)

LOCK, DEPENDENCY = EdgeKind.LOCK, EdgeKind.DEPENDENCY
SEALED, WORKING = AttemptState.SEALED, AttemptState.WORKING
Refusal = QueuedWorkRefusal


class _Attempts:
    """A real register whose attempts are claimed in the order they are asked for."""

    def __init__(self) -> None:
        self.register = AttemptRegister()

    def __call__(self, task_id: str) -> AttemptId:
        return self.register.create(task_id, AttemptOrigin.CLAIM)


def _holder(attempt: AttemptId, *, leads_to_requester: bool = False) -> SealedHolder:
    return SealedHolder(attempt=attempt, leads_to_requester=leads_to_requester)


def _dependency(
    attempt: AttemptId | None,
    *,
    task_id: str | None = None,
    state: AttemptState | None = SEALED,
    leads_to_requester: bool = False,
) -> UnfinishedDependency:
    return UnfinishedDependency(
        task_id=task_id or (attempt.task_id if attempt else 'P'),
        attempt=attempt,
        state=state if attempt else None,
        leads_to_requester=leads_to_requester,
    )


class TestPlanBuiltOn:
    def test_nothing_sealed_and_no_dependency_is_an_ordinary_plan(self):
        plan = plan_built_on(ClaimFacts('N'))

        assert isinstance(plan, BuiltOnPlan)
        assert plan.ordinary
        assert plan.edges == ()
        assert plan.attempts == frozenset()

    def test_two_sealed_holders_give_two_lock_edges_ordered_by_attempt(self):
        attempt = _Attempts()
        first, second = attempt('S1'), attempt('S2')

        plan = plan_built_on(ClaimFacts('N', sealed_holders=(_holder(second), _holder(first))))

        assert plan == BuiltOnPlan((PlannedEdge(first, LOCK), PlannedEdge(second, LOCK)))
        assert isinstance(plan, BuiltOnPlan)
        assert not plan.ordinary
        assert plan.attempts == frozenset({first, second})

    def test_a_sealed_dependency_gives_a_dependency_edge(self):
        p = _Attempts()('P')

        plan = plan_built_on(ClaimFacts('D', dependencies=(_dependency(p),)))

        assert plan == BuiltOnPlan((PlannedEdge(p, DEPENDENCY),))

    def test_a_dependency_that_also_holds_a_requested_key_gives_one_dependency_edge(self):
        p = _Attempts()('P')

        plan = plan_built_on(ClaimFacts('D', sealed_holders=(_holder(p),), dependencies=(_dependency(p),)))

        assert plan == BuiltOnPlan((PlannedEdge(p, DEPENDENCY),))

    def test_a_dependency_and_a_sealed_holder_give_one_edge_of_each_kind(self):
        attempt = _Attempts()
        p, s = attempt('P'), attempt('S')

        plan = plan_built_on(ClaimFacts('D', sealed_holders=(_holder(s),), dependencies=(_dependency(p),)))

        assert plan == BuiltOnPlan((PlannedEdge(p, DEPENDENCY), PlannedEdge(s, LOCK)))

    @pytest.mark.parametrize('live', [False, True], ids=['no-live-attempt', 'working'])
    def test_a_dependency_that_is_not_sealed_refuses(self, live):
        p = _Attempts()('P') if live else None

        facts = ClaimFacts('D', dependencies=(_dependency(p, task_id='P', state=WORKING),))

        assert plan_built_on(facts) is Refusal.DEPENDENCY_NOT_SEALED

    def test_a_holder_whose_edges_lead_to_the_requester_refuses(self):
        n = _Attempts()('N')

        facts = ClaimFacts('S', sealed_holders=(_holder(n, leads_to_requester=True),))

        assert plan_built_on(facts) is Refusal.BUILT_ON_REQUESTER

    def test_a_dependency_whose_edges_lead_to_the_requester_refuses(self):
        p = _Attempts()('P')

        facts = ClaimFacts('D', dependencies=(_dependency(p, leads_to_requester=True),))

        assert plan_built_on(facts) is Refusal.BUILT_ON_REQUESTER

    @pytest.mark.parametrize(
        ('facts_kwargs', 'refusal'),
        [
            ({'train_member': True}, Refusal.TRAIN_MEMBER),
            ({'holds_keys': True}, Refusal.HOLDS_KEYS),
            ({'escaped': True}, Refusal.STORM_ESCAPE),
        ],
        ids=['train-member', 'holds-keys', 'escaped'],
    )
    def test_a_start_on_queued_work_is_refused(self, facts_kwargs, refusal):
        s = _Attempts()('S')

        facts = ClaimFacts('N', sealed_holders=(_holder(s),), **facts_kwargs)

        assert plan_built_on(facts) is refusal

    def test_a_remembered_refusal_of_the_planned_set_refuses(self):
        attempt = _Attempts()
        p, s = attempt('P'), attempt('S')
        asked: list[frozenset[AttemptId]] = []

        def remembered(attempts: frozenset[AttemptId]) -> bool:
            asked.append(attempts)
            return True

        facts = ClaimFacts('D', sealed_holders=(_holder(s),), dependencies=(_dependency(p),))

        assert plan_built_on(facts, remembered=remembered) is Refusal.REMEMBERED_REFUSAL
        assert asked == [frozenset({p, s})]

    def test_an_ordinary_plan_is_never_refused_for_train_keys_escape_or_memory(self):
        facts = ClaimFacts('N', holds_keys=True, train_member=True, escaped=True)

        plan = plan_built_on(facts, remembered=lambda _attempts: True)

        assert isinstance(plan, BuiltOnPlan) and plan.ordinary

    def test_edges_from_builds_lock_table_edges_from_the_requesters_attempt(self):
        attempt = _Attempts()
        p, s = attempt('P'), attempt('S')
        plan = plan_built_on(ClaimFacts('D', sealed_holders=(_holder(s),), dependencies=(_dependency(p),)))
        assert isinstance(plan, BuiltOnPlan)
        d = attempt('D')

        edges = plan.edges_from(d)

        assert edges == (Edge(d, p, DEPENDENCY), Edge(d, s, LOCK))
        assert all(edge.built_on < edge.attempt for edge in edges)

    def test_a_requester_cannot_be_built_on_itself(self):
        n = _Attempts()('N')

        with pytest.raises(ValueError, match="'N'"):
            ClaimFacts('N', sealed_holders=(_holder(n),))


def _task(*, deterministic: bool = False, milestone: bool = False, train: bool = False) -> dict:
    metadata: dict = {}
    if deterministic:
        metadata['task_kind'] = 'deterministic'
    if milestone:
        metadata['milestone'] = {'kind': 'dated', 'not_before': '2027-01-01T00:00:00Z'}
    if train:
        metadata['train'] = {'id': 'train-1'}
    return {'id': 'D', 'metadata': metadata}


class TestDependencyStartRefusal:
    def test_every_sealed_dependency_passing_at_its_tip_is_no_refusal(self):
        checks = {'P1': ChecksAtCommit.PASSED, 'P2': ChecksAtCommit.PASSED}

        assert dependency_start_refusal(_task(), frozenset({'P1', 'P2'}), checks, deterministic=False) is None

    @pytest.mark.parametrize(
        ('task', 'deterministic', 'refusal'),
        [
            (_task(deterministic=True, milestone=True, train=True), True, Refusal.NOT_CODE_TASK),
            (_task(milestone=True, train=True), False, Refusal.HAS_MILESTONE),
            (_task(train=True), False, Refusal.TRAIN_MEMBER),
        ],
        ids=['not-code-task', 'has-milestone', 'train-member'],
    )
    def test_the_task_itself_refuses_first(self, task, deterministic, refusal):
        checks = {'P': ChecksAtCommit.SCRIPT_KIND}

        assert dependency_start_refusal(task, frozenset({'P'}), checks, deterministic=deterministic) is refusal

    @pytest.mark.parametrize(
        ('checks', 'refusal'),
        [
            (
                {'P1': ChecksAtCommit.ERRORED, 'P2': ChecksAtCommit.FAILED, 'P3': ChecksAtCommit.SCRIPT_KIND},
                Refusal.DEPENDENCY_SCRIPT_CHECK,
            ),
            ({'P1': ChecksAtCommit.ERRORED, 'P2': ChecksAtCommit.FAILED, 'P3': ChecksAtCommit.PASSED},
             Refusal.DEPENDENCY_CHECK_FAILED),
            ({'P1': ChecksAtCommit.ERRORED, 'P2': ChecksAtCommit.PASSED, 'P3': ChecksAtCommit.PASSED},
             Refusal.DEPENDENCY_CHECK_UNREAD),
            ({'P1': ChecksAtCommit.PASSED, 'P2': ChecksAtCommit.PASSED}, Refusal.DEPENDENCY_CHECK_UNREAD),
        ],
        ids=['script-kind', 'failed', 'errored', 'absent'],
    )
    def test_the_dependencies_checks_refuse_in_order(self, checks, refusal):
        sealed = frozenset({'P1', 'P2', 'P3'})

        assert dependency_start_refusal(_task(), sealed, checks, deterministic=False) is refusal

    def test_the_wire_values(self):
        assert {refusal.value for refusal in QueuedWorkRefusal} == {
            'dependency_not_sealed', 'dependency_script_check', 'dependency_check_failed',
            'dependency_check_unread', 'not_code_task', 'has_milestone', 'train_member',
            'built_on_requester', 'holds_keys', 'storm_escape', 'remembered_refusal',
        }
