"""How a held attempt and a benched host reach a person, and how they leave the ladder (remote-agent-workers-prd.md §4)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _agent_attempt_fakes import EFFECT, NOW, attempt_spec, record_in, reserved
from _agent_recovery_rig import Ladder
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.task_statuses import TaskStatus

from orchestrator.agent_attempt_state import AttemptRecord, AttemptState, Effect, EffectOutcome
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_recovery_ports import Ruling
from orchestrator.agent_recovery_requests import MalformedRequest, effect_outcomes

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@pytest.fixture
def ladder(tmp_path: Path) -> Ladder:
    return Ladder(EscalationQueue(tmp_path / 'escalations'))


@pytest.fixture
def held() -> AttemptRecord:
    return record_in(AttemptState.HELD)


_BENCHED = HostHealth(
    host='box', failures=3, last_failure='ssh: no route to host', observed_at=NOW, benched_at=NOW)


class TestHandingAHoldOver:
    async def test_blocks_the_task_and_files_one_record_that_says_everything(
        self, ladder: Ladder, held: AttemptRecord,
    ) -> None:
        escalation_id = await ladder.escalations().hand_over(held, 'held too long')

        task = held.identity.task_id
        assert ladder.blocked == [(task, 0)]
        [record] = ladder.open()
        assert (record.id, record.task_id, record.level, record.category) == (escalation_id, task, 1, 'infra_issue')
        assert record.filing_claimant_run_id == 'run-9'
        request, generation = held.ref.request_id, held.ref.generation
        cause = held.require_hold().cause
        for fact in (
            held.identity.project_id, task, str(request), f'generation {generation}', held.host.name, cause.reason.value,
            cause.detail, cause.next_action, 'held too long', 'no worker has answered',
            f'orchestrator agent-host recover --request {request} --generation {generation}',
            f'orchestrator agent-host abandon --request {request} --generation {generation}',
        ):
            assert fact in record.detail

    async def test_names_each_open_call_and_how_to_say_what_it_did(self, ladder: Ladder, held: AttemptRecord) -> None:
        def begun(call_id: str, outcome: EffectOutcome | None) -> Effect:
            return Effect(call=EFFECT.model_copy(update={'call_id': call_id}), begun_at=NOW, outcome=outcome)

        without = ladder.record(await ladder.escalations().hand_over(held, 'held too long')).detail
        later = reserved(attempt_spec(generation=2))
        record = held.model_copy(update={'identity': later.identity, 'pins': later.pins, 'effects': (
            begun('call-1', EffectOutcome.UNKNOWN), begun('call-2', EffectOutcome.APPLIED), begun("it's", None))})

        detail = ladder.record(await ladder.escalations().hand_over(record, 'nobody knows')).detail

        for name, outcome in (('call-1', 'unknown'), ("it's", 'no answer yet')):
            assert f'call {name} to {EFFECT.server}/{EFFECT.tool}, begun {NOW.isoformat()}: {outcome}' in detail
        assert 'call-2' not in detail
        attempt = f'--request {record.ref.request_id} --generation 2'
        said = """--effect call-1=OUTCOME --effect 'it'"'"'s'=OUTCOME"""
        assert f'  orchestrator agent-host recover {attempt} {said}\n' in detail
        assert f'  orchestrator agent-host abandon {attempt} {said} --reason' in detail
        assert 'applied or not_applied' in detail
        with pytest.raises(MalformedRequest):
            effect_outcomes({'call-1': 'OUTCOME'})
        assert '--effect' not in without
        assert 'tool call' not in without

    async def test_is_repeated_without_a_second_record(self, ladder: Ladder, held: AttemptRecord) -> None:
        assert ladder.queue is not None
        task = held.identity.task_id
        unrelated = Escalation(
            id=ladder.queue.make_id(task), task_id=task, agent_role='implementer', severity='blocking',
            category='infra_issue', summary='another thing', level=1)
        ladder.queue.submit(unrelated)

        first = await ladder.escalations().hand_over(held, 'held too long')
        again = await ladder.escalations().hand_over(held, 'still held')

        assert first == again != unrelated.id
        assert len(ladder.open()) == 2
        assert len(ladder.blocked) == 1

    async def test_files_for_every_generation(self, ladder: Ladder, held: AttemptRecord) -> None:
        later = reserved(attempt_spec(generation=2))
        other = held.model_copy(update={'identity': later.identity, 'pins': later.pins})
        ids = {await ladder.escalations().hand_over(record, 'held too long') for record in (held, other)}
        assert len(ids) == 2 == len(ladder.open())

    async def test_files_even_if_the_task_cannot_be_blocked(
        self, ladder: Ladder, held: AttemptRecord, caplog: pytest.LogCaptureFixture,
    ) -> None:
        ladder.blocking_fails = True
        assert ladder.record(await ladder.escalations().hand_over(held, 'held too long')).status == 'pending'
        assert 'the task store is down' in caplog.text

    @pytest.mark.parametrize('status', [TaskStatus.PENDING, TaskStatus.IN_PROGRESS])
    async def test_blocks_a_task_that_its_workflow_gave_up(
        self, ladder: Ladder, held: AttemptRecord, status: TaskStatus,
    ) -> None:
        ladder.status = status
        assert await ladder.escalations().hand_over(held, 'held too long') is not None
        assert [task for task, _ in ladder.blocked] == [held.identity.task_id]

    @pytest.mark.defect('review:15641:a71d003e82ec')
    @pytest.mark.parametrize('status', [
        status for status in TaskStatus if status not in {TaskStatus.PENDING, TaskStatus.IN_PROGRESS}])
    async def test_leaves_a_task_that_somebody_else_decided_on_as_it_is(
        self, ladder: Ladder, held: AttemptRecord, status: TaskStatus,
    ) -> None:
        ladder.status = status
        assert ladder.record(await ladder.escalations().hand_over(held, 'held too long')).status == 'pending'
        assert ladder.blocked == []

    async def test_waits_for_a_queue(self, held: AttemptRecord) -> None:
        escalations = Ladder(None).escalations()
        assert await escalations.hand_over(held, 'held too long') is None
        assert await escalations.ruling_on('esc-1-1') is None
        assert await escalations.raise_bench(_BENCHED) is None
        await escalations.close(held, 'settled')
        await escalations.clear_bench('box')


class TestTheRuling:
    async def test_is_open_until_somebody_closes_it(self, ladder: Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        assert ladder.queue is not None
        assert escalation_id is not None
        assert await escalations.ruling_on(escalation_id) is None
        ladder.queue.park(escalation_id, 'waiting for a new disk', resolved_by='leo')
        assert await escalations.ruling_on(escalation_id) is None

    @pytest.mark.parametrize('dismiss', [False, True])
    async def test_names_who_closed_it_and_how(self, ladder: Ladder, held: AttemptRecord, dismiss: bool) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        assert ladder.queue is not None
        assert escalation_id is not None
        ladder.queue.resolve(escalation_id, 'the laptop is back', dismiss=dismiss, resolved_by='leo')
        assert await escalations.ruling_on(escalation_id) == Ruling(resolver='leo', text='the laptop is back')

    async def test_is_unknown_for_a_record_nobody_can_read(
        self, ladder: Ladder, caplog: pytest.LogCaptureFixture,
    ) -> None:
        assert await ladder.escalations().ruling_on('esc-15638-9') is None
        assert 'esc-15638-9' in caplog.text


def _filed(ladder: Ladder, task: str, **fields: Any) -> Escalation:
    """A record of *task* that somebody else filed."""
    assert ladder.queue is not None
    record = Escalation(**{
        'id': ladder.queue.make_id(task), 'task_id': task, 'agent_role': 'implementer', 'severity': 'blocking',
        'category': 'infra_issue', 'summary': 'another thing', 'level': 1, **fields})
    ladder.queue.submit(record)
    return record


def _wrapper(ladder: Ladder, task: str, escalation_id: str | None) -> Escalation:
    return _filed(
        ladder, task, level=2, agent_role='auto-watcher', members=[str(escalation_id)], root_cause='a dead laptop')


class TestClosing:
    async def test_resumes_the_task_once(self, ladder: Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        note = _filed(ladder, held.identity.task_id, severity='info')

        for _ in range(2):
            await escalations.close(held, 'the attempt settled')

        closed = ladder.record(escalation_id)
        assert (closed.status, closed.resolution, closed.resolution_action) == (
            'resolved', 'the attempt settled', 'resume')
        assert [record.id for record in ladder.open()] == [note.id]

    async def test_resumes_it_with_the_last_record_that_held_it(self, ladder: Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        wrapper = _wrapper(ladder, held.identity.task_id, escalation_id)

        await escalations.close(held, 'the attempt settled')

        assert ladder.record(escalation_id).resolution_action == 'close_only'
        assert ladder.record(wrapper.id).resolution_action == 'resume'
        assert ladder.open() == []

    @pytest.mark.parametrize('level', [1, 2])
    async def test_moves_no_task_that_another_record_still_holds(
        self, ladder: Ladder, held: AttemptRecord, level: int,
    ) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        task = held.identity.task_id
        unrelated = _filed(ladder, task, level=level)
        wrapper = _wrapper(ladder, task, escalation_id)

        await escalations.close(held, 'the attempt settled')

        for closed in (ladder.record(escalation_id), ladder.record(wrapper.id)):
            assert (closed.status, closed.resolution_action) == ('resolved', 'close_only')
        assert [record.id for record in ladder.open()] == [unrelated.id]

    async def test_closes_no_other_attempts_record(self, ladder: Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        await escalations.hand_over(held, 'held too long')
        await escalations.close(reserved(attempt_spec(generation=2)), 'settled')
        assert len(ladder.open()) == 1


class TestABench:
    async def test_has_one_record_per_host_until_it_is_lifted(self, ladder: Ladder) -> None:
        escalations = ladder.escalations()
        first = await escalations.raise_bench(_BENCHED)
        assert await escalations.raise_bench(_BENCHED) == first
        other = await escalations.raise_bench(_BENCHED.model_copy(update={'host': 'tower'}))
        assert len(ladder.open()) == 2
        record = ladder.record(first)
        assert (record.task_id, record.level) == (f'{Sentinel.AGENT_HOST_BENCHED.value}box', 1)
        for fact in ('3', 'ssh: no route to host', 'orchestrator agent-host check --host box'):
            assert fact in record.detail

        for _ in range(2):
            await escalations.clear_bench('box')

        assert ladder.record(first).status == 'resolved'
        assert [record.id for record in ladder.open()] == [other]
        assert ladder.blocked == []

