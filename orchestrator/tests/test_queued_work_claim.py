"""The scheduler's decision of whether, and on what attempts, a pending task may start on queued work.

``plans/start-on-queued-work-prd.md`` sections 5.3 and 5.4, decided on plain
values: attempts from a real register, and the holder, dependency and check
facts the scheduler gathers at its claim and its read step.
"""

from __future__ import annotations

from enum import StrEnum

import pytest

from orchestrator.attempt_register import AttemptId, AttemptOrigin, AttemptRegister, AttemptState
from orchestrator.delivered_checks import ChecksAtCommit
from orchestrator.lock_table import Edge, EdgeKind
from orchestrator.queued_work_claim import (
    BuiltOnPlan,
    ClaimFacts,
    PlannedEdge,
    QueuedWorkRefusal,
    RememberedRefusals,
    RequeueStreaks,
    SealedHolder,
    StormEscapes,
    UnfinishedDependency,
    dependency_start_refusal,
    plan_built_on,
    storm_escape_l1,
    storm_escape_sentinel,
    storm_escape_task,
)
from orchestrator.sentinel_l1 import SentinelL1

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
            ({'ordinary_only': Refusal.STORM_ESCAPE}, Refusal.STORM_ESCAPE),
            ({'ordinary_only': Refusal.MAIN_REPLAY_CONFLICT}, Refusal.MAIN_REPLAY_CONFLICT),
        ],
        ids=['train-member', 'holds-keys', 'storm-escape', 'main-replay-conflict'],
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

    @pytest.mark.parametrize('beside_sealed_holder', [False, True], ids=['ordinary', 'beside-a-sealed-holder'])
    def test_a_requester_whose_own_attempt_counts_as_sealed_is_refused(self, beside_sealed_holder):
        holders = (_holder(_Attempts()('S')),) if beside_sealed_holder else ()

        facts = ClaimFacts('N', sealed_holders=holders, requester_sealed=True)

        assert plan_built_on(facts) is Refusal.OWN_ATTEMPT_SEALED

    @pytest.mark.parametrize('ordinary_only', [Refusal.STORM_ESCAPE, Refusal.MAIN_REPLAY_CONFLICT])
    def test_an_ordinary_plan_is_never_refused_for_train_keys_ordinary_only_or_memory(
        self, ordinary_only,
    ):
        facts = ClaimFacts('N', holds_keys=True, train_member=True, ordinary_only=ordinary_only)

        plan = plan_built_on(facts, remembered=lambda _attempts: True)

        assert isinstance(plan, BuiltOnPlan) and plan.ordinary

    def test_a_main_replay_conflict_leaves_an_ordinary_plan_unchanged(self):
        facts = ClaimFacts('N', ordinary_only=Refusal.MAIN_REPLAY_CONFLICT)

        assert plan_built_on(facts) == BuiltOnPlan()

    @pytest.mark.parametrize(
        ('facts_kwargs', 'refusal'),
        [
            ({'switch_on': False}, Refusal.EARLY_START_OFF),
            ({'paused': True}, Refusal.EARLY_START_PAUSED),
            ({'train_member': True}, Refusal.TRAIN_MEMBER),
            ({'holds_keys': True}, Refusal.HOLDS_KEYS),
        ],
        ids=['switch-off', 'paused', 'train-member', 'holds-keys'],
    )
    def test_earlier_reasons_answer_ahead_of_a_main_replay_conflict(self, facts_kwargs, refusal):
        facts = ClaimFacts(
            'N', sealed_holders=(_holder(_Attempts()('S')),),
            ordinary_only=Refusal.MAIN_REPLAY_CONFLICT, **facts_kwargs,
        )

        assert plan_built_on(facts) is refusal

    def test_a_main_replay_conflict_answers_ahead_of_a_remembered_refusal(self):
        facts = ClaimFacts(
            'N', sealed_holders=(_holder(_Attempts()('S')),),
            ordinary_only=Refusal.MAIN_REPLAY_CONFLICT,
        )

        assert plan_built_on(facts, remembered=lambda _attempts: True) is Refusal.MAIN_REPLAY_CONFLICT

    def test_ordinary_only_names_a_reason_that_restricts_to_ordinary_starts(self):
        with pytest.raises(ValueError, match='holds_keys'):
            ClaimFacts('N', ordinary_only=Refusal.HOLDS_KEYS)

    def test_with_the_switch_off_an_ordinary_plan_is_still_given(self):
        plan = plan_built_on(ClaimFacts('N', switch_on=False))

        assert plan == BuiltOnPlan()

    @pytest.mark.parametrize('built_on', ['sealed-holder', 'sealed-dependency'])
    def test_with_the_switch_off_a_start_on_queued_work_is_refused(self, built_on):
        attempt = _Attempts()('P')
        if built_on == 'sealed-holder':
            facts = ClaimFacts('N', sealed_holders=(_holder(attempt),), switch_on=False)
        else:
            facts = ClaimFacts('N', dependencies=(_dependency(attempt),), switch_on=False)

        assert plan_built_on(facts) is Refusal.EARLY_START_OFF

    def test_the_switch_off_refuses_ahead_of_every_other_start_refusal(self):
        facts = ClaimFacts(
            'N', sealed_holders=(_holder(_Attempts()('S')),),
            train_member=True, holds_keys=True, ordinary_only=Refusal.STORM_ESCAPE, switch_on=False,
        )

        assert plan_built_on(facts, remembered=lambda _attempts: True) is Refusal.EARLY_START_OFF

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

    @pytest.mark.parametrize('ordinary_only', [Refusal.STORM_ESCAPE, Refusal.MAIN_REPLAY_CONFLICT])
    def test_an_ordinary_only_task_is_refused_once_everything_else_passes(self, ordinary_only):
        sealed = frozenset({'P'})
        passed, failed = {'P': ChecksAtCommit.PASSED}, {'P': ChecksAtCommit.FAILED}

        assert dependency_start_refusal(
            _task(), sealed, passed, deterministic=False, ordinary_only=ordinary_only,
        ) is ordinary_only
        assert dependency_start_refusal(
            _task(), sealed, failed, deterministic=False, ordinary_only=ordinary_only,
        ) is Refusal.DEPENDENCY_CHECK_FAILED

    @pytest.mark.parametrize(
        ('task', 'deterministic', 'refusal'),
        [
            (_task(), True, Refusal.NOT_CODE_TASK),
            (_task(milestone=True), False, Refusal.HAS_MILESTONE),
        ],
        ids=['not-code-task', 'has-milestone'],
    )
    def test_the_task_itself_refuses_ahead_of_a_main_replay_conflict(self, task, deterministic, refusal):
        passed = {'P': ChecksAtCommit.PASSED}

        assert dependency_start_refusal(
            task, frozenset({'P'}), passed, deterministic=deterministic,
            ordinary_only=Refusal.MAIN_REPLAY_CONFLICT,
        ) is refusal

    def test_ordinary_only_names_a_reason_that_restricts_to_ordinary_starts(self):
        with pytest.raises(ValueError, match='holds_keys'):
            dependency_start_refusal(
                _task(), frozenset({'P'}), {'P': ChecksAtCommit.PASSED}, deterministic=False,
                ordinary_only=Refusal.HOLDS_KEYS,
            )

    def test_the_wire_values(self):
        assert {refusal.value for refusal in QueuedWorkRefusal} == {
            'dependency_not_sealed', 'dependency_script_check', 'dependency_check_failed',
            'dependency_check_unread', 'not_code_task', 'has_milestone', 'train_member',
            'built_on_requester', 'holds_keys', 'own_attempt_sealed', 'storm_escape',
            'main_replay_conflict', 'remembered_refusal', 'early_start_off', 'early_start_paused',
        }


class _Reason(StrEnum):
    """A reason of the recorder's own, as T5 records its base refusals."""

    BASE_CONFLICT = 'base_conflict'


class TestRememberedRefusals:
    def _sealed(self, register: AttemptRegister, *task_ids: str) -> frozenset[AttemptId]:
        attempts = frozenset(register.create(task_id, AttemptOrigin.CLAIM) for task_id in task_ids)
        for attempt in attempts:
            register.seal(attempt)
        return attempts

    def test_a_refusal_holds_while_every_attempt_stays_sealed(self):
        register = AttemptRegister()
        attempts = self._sealed(register, 'S1', 'S2')
        memory = RememberedRefusals()
        memory.remember('N', attempts, _Reason.BASE_CONFLICT, moment=register.moment)

        assert memory.refusal('N', attempts, register=register, now=0.0) is _Reason.BASE_CONFLICT
        assert memory.refusal('N', attempts, register=register, now=1e9) is _Reason.BASE_CONFLICT

    def test_a_resubmitted_attempt_voids_it(self):
        register = AttemptRegister()
        attempts = self._sealed(register, 'S1', 'S2')
        memory = RememberedRefusals()
        memory.remember('N', attempts, Refusal.REMEMBERED_REFUSAL, moment=register.moment)
        s1 = min(attempts)

        register.work(s1)
        assert memory.refusal('N', attempts, register=register, now=0.0) is None
        register.seal(s1)
        assert memory.refusal('N', attempts, register=register, now=0.0) is None

    def test_an_ended_attempt_voids_it(self):
        register = AttemptRegister()
        attempts = self._sealed(register, 'S')
        memory = RememberedRefusals()
        memory.remember('N', attempts, _Reason.BASE_CONFLICT, moment=register.moment)

        register.end(min(attempts))

        assert memory.refusal('N', attempts, register=register, now=0.0) is None

    def test_a_different_set_of_attempts_is_a_different_start(self):
        register = AttemptRegister()
        both = self._sealed(register, 'S1', 'S2')
        memory = RememberedRefusals()
        memory.remember('N', frozenset({min(both)}), _Reason.BASE_CONFLICT, moment=register.moment)

        assert memory.refusal('N', both, register=register, now=0.0) is None
        assert memory.refusal('M', frozenset({min(both)}), register=register, now=0.0) is None

    def test_a_transient_refusal_lapses_at_its_retry_time(self):
        register = AttemptRegister()
        attempts = self._sealed(register, 'S')
        memory = RememberedRefusals()
        memory.remember('N', attempts, _Reason.BASE_CONFLICT, moment=register.moment, retry_at=100.0)

        assert memory.refusal('N', attempts, register=register, now=99.0) is _Reason.BASE_CONFLICT
        assert memory.refusal('N', attempts, register=register, now=100.0) is None

    def test_forget_drops_the_tasks_entries(self):
        register = AttemptRegister()
        attempts = self._sealed(register, 'S')
        memory = RememberedRefusals()
        memory.remember('N', attempts, _Reason.BASE_CONFLICT, moment=register.moment)
        memory.remember('M', attempts, _Reason.BASE_CONFLICT, moment=register.moment)

        memory.forget('N')

        assert memory.refusal('N', attempts, register=register, now=0.0) is None
        assert memory.refusal('M', attempts, register=register, now=0.0) is _Reason.BASE_CONFLICT

    def test_a_stale_entry_is_dropped_when_found(self):
        register = AttemptRegister()
        attempts = self._sealed(register, 'S')
        memory = RememberedRefusals()
        memory.remember('N', attempts, _Reason.BASE_CONFLICT, moment=register.moment)
        register.end(min(attempts))
        assert memory.refusal('N', attempts, register=register, now=0.0) is None

        assert len(memory) == 0


class TestRequeueStreaks:
    def test_the_threshold_th_uncounted_requeue_in_a_row_trips_once(self):
        streaks = RequeueStreaks()

        assert [streaks.note('N', 3) for _ in range(5)] == [False, False, True, False, False]
        assert streaks.escaped('N')
        assert not streaks.escaped('M')

    def test_a_counted_requeue_breaks_the_row(self):
        streaks = RequeueStreaks()
        streaks.note('N', 3)
        streaks.note('N', 3)

        streaks.break_row('N')

        assert [streaks.note('N', 3) for _ in range(3)] == [False, False, True]

    def test_a_counted_requeue_does_not_end_an_escape(self):
        streaks = RequeueStreaks()
        for _ in range(3):
            streaks.note('N', 3)

        streaks.break_row('N')

        assert streaks.escaped('N')

    def test_a_start_ends_an_escape_and_clears_the_count(self):
        streaks = RequeueStreaks()
        for _ in range(3):
            streaks.note('N', 3)

        assert streaks.started('N') is True
        assert not streaks.escaped('N')
        assert streaks.started('N') is False
        assert [streaks.note('N', 3) for _ in range(3)] == [False, False, True]

    def test_a_start_while_not_escaped_keeps_the_row(self):
        streaks = RequeueStreaks()
        streaks.note('N', 3)

        assert streaks.started('N') is False
        assert streaks.streak('N') == 1
        assert not streaks.escaped('N')

    def test_starts_between_uncounted_requeues_do_not_break_the_row(self):
        streaks = RequeueStreaks()

        notes = [streaks.note('N', 3)]
        streaks.started('N')
        notes.append(streaks.note('N', 3))
        streaks.started('N')
        notes.append(streaks.note('N', 3))

        assert notes == [False, False, True]
        assert streaks.escaped('N')
        assert streaks.streak('N') == 3

    def test_a_threshold_lowered_below_the_count_trips_on_the_next_note(self):
        streaks = RequeueStreaks()
        for _ in range(4):
            assert not streaks.note('N', 9)

        assert streaks.note('N', 2) is True
        assert streaks.escaped('N')

    def test_streak_reads_the_current_rows_count(self):
        streaks = RequeueStreaks()
        streaks.note('N', 9)
        streaks.note('N', 9)

        assert streaks.streak('N') == 2
        streaks.break_row('N')
        assert streaks.streak('N') == 0
        assert streaks.streak('M') == 0

    def test_forget_drops_the_tasks_streak(self):
        streaks = RequeueStreaks()
        for _ in range(3):
            streaks.note('N', 3)
        streaks.note('M', 3)

        assert streaks.forget('N') is True
        assert streaks.forget('M') is False
        assert streaks.forget('X') is False

        assert not streaks.escaped('N')
        assert streaks.streak('M') == 0
        assert [streaks.note('N', 3) for _ in range(3)] == [False, False, True]

    def test_escaped_tasks_lists_exactly_the_escaped_ids(self):
        streaks = RequeueStreaks()
        for task_id in ('N', 'M'):
            for _ in range(3):
                streaks.note(task_id, 3)
        streaks.note('R', 3)
        streaks.started('M')

        assert streaks.escaped_tasks == frozenset({'N'})


class _Queue:
    """Records what a storm escape files and resolves, in order."""

    def __init__(self) -> None:
        self.filed: list[SentinelL1] = []
        self.resolved: list[tuple[str, str]] = []

    def escalate(self, l1: SentinelL1) -> None:
        self.filed.append(l1)

    def resolve(self, sentinel: str, resolution: str) -> None:
        self.resolved.append((sentinel, resolution))

    def escapes(self) -> StormEscapes:
        return StormEscapes(escalate=self.escalate, resolve=self.resolve)


def _escaped(escapes: StormEscapes, *task_ids: str) -> None:
    for task_id in task_ids:
        for _ in range(3):
            escapes.note(task_id, 3)


class TestStormEscapes:
    def test_the_threshold_th_note_escalates_once(self):
        queue = _Queue()
        escapes = queue.escapes()

        for _ in range(5):
            escapes.note('N', 3)

        assert queue.filed == [storm_escape_l1('N', 3)]
        assert escapes.escaped('N')

    def test_a_start_ends_an_escape_and_resolves_its_escalation_once(self):
        queue = _Queue()
        escapes = queue.escapes()
        _escaped(escapes, 'N')

        escapes.started('N')
        escapes.started('N')

        assert not escapes.escaped('N')
        assert [sentinel for sentinel, _ in queue.resolved] == [storm_escape_sentinel('N')]

    def test_a_start_while_not_escaped_resolves_nothing_and_keeps_the_row(self):
        queue = _Queue()
        escapes = queue.escapes()
        escapes.note('N', 3)

        escapes.started('N')

        assert queue.resolved == []
        escapes.note('N', 3)
        escapes.note('N', 3)
        assert queue.filed == [storm_escape_l1('N', 3)]

    def test_forget_resolves_an_escape_with_the_callers_reason(self):
        queue = _Queue()
        escapes = queue.escapes()
        _escaped(escapes, 'N')

        escapes.forget('N', 'requeue history cleared')

        assert queue.resolved == [(storm_escape_sentinel('N'), 'requeue history cleared')]
        assert not escapes.escaped('N')
        _escaped(escapes, 'N')
        assert queue.filed == [storm_escape_l1('N', 3), storm_escape_l1('N', 3)]

    def test_forget_of_an_unescaped_task_resolves_nothing(self):
        queue = _Queue()
        escapes = queue.escapes()
        escapes.note('N', 3)

        escapes.forget('N', 'requeue history cleared')
        escapes.forget('M', 'requeue history cleared')

        assert queue.resolved == []
        _escaped(escapes, 'N')
        assert queue.filed == [storm_escape_l1('N', 3)]

    def test_a_counted_requeue_keeps_an_escape(self):
        queue = _Queue()
        escapes = queue.escapes()
        _escaped(escapes, 'N')

        escapes.break_row('N')

        assert escapes.escaped('N')
        assert queue.resolved == []

    def test_escaped_tasks_lists_the_escaped_ids(self):
        escapes = _Queue().escapes()
        _escaped(escapes, 'N', 'M')
        escapes.note('R', 3)

        assert escapes.escaped_tasks == frozenset({'N', 'M'})

    def test_resolve_orphaned_resolves_only_storm_escalations_of_unescaped_tasks(self):
        queue = _Queue()
        escapes = queue.escapes()
        _escaped(escapes, 'HELD')

        escapes.resolve_orphaned([
            storm_escape_sentinel('ORPHAN'),
            storm_escape_sentinel('HELD'),
            '__fm_read_storm__',
        ])

        assert [sentinel for sentinel, _ in queue.resolved] == [storm_escape_sentinel('ORPHAN')]
        assert escapes.escaped('HELD')


class TestStormEscapeTask:
    def test_it_reads_the_task_back_from_its_sentinel(self):
        assert storm_escape_task(storm_escape_sentinel('N')) == 'N'

    @pytest.mark.parametrize(
        'sentinel',
        ['__fm_read_storm__', storm_escape_sentinel(''), 'x' + storm_escape_sentinel('N')],
        ids=['other-sentinel', 'empty-id', 'prefix-later'],
    )
    def test_any_other_sentinel_names_no_task(self, sentinel):
        assert storm_escape_task(sentinel) is None
