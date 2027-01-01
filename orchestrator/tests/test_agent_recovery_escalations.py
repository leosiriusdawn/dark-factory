"""How a held attempt and a benched host reach a person, and how they leave the ladder (remote-agent-workers-prd.md §4)."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from _agent_attempt_fakes import NOW, attempt_spec, record_in, reserved
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue

from orchestrator.agent_attempt_state import AttemptRecord, AttemptState
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_recovery import Ruling
from orchestrator.agent_recovery_escalations import AttemptEscalations

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@dataclass
class _Ladder:
    """A real queue, and a task store that remembers the order things were written in."""

    queue: EscalationQueue | None
    status: str | None = 'in-progress'
    blocking_fails: bool = False
    blocked: list[tuple[str, int]] = field(default_factory=list)
    """Each task that was written blocked, with how many records were open then."""

    def escalations(self) -> AttemptEscalations:
        async def status(task_id: str) -> str | None:
            return self.status

        async def block(task_id: str) -> None:
            if self.blocking_fails:
                raise OSError('the task store is down')
            self.blocked.append((task_id, len(self.open())))
            self.status = 'blocked'

        return AttemptEscalations(
            queue=lambda: self.queue, task_status=status, block_task=block, filing_claimant=lambda: 'run-9')

    def open(self) -> list[Escalation]:
        assert self.queue is not None
        return self.queue.get_pending()

    def record(self, escalation_id: str | None) -> Escalation:
        assert self.queue is not None
        assert escalation_id is not None
        found = self.queue.get(escalation_id)
        assert found is not None
        return found


@pytest.fixture
def ladder(tmp_path: Path) -> _Ladder:
    return _Ladder(EscalationQueue(tmp_path / 'escalations'))


@pytest.fixture
def held() -> AttemptRecord:
    return record_in(AttemptState.HELD)


_BENCHED = HostHealth(
    host='box', failures=3, last_failure='ssh: no route to host', observed_at=NOW, benched_at=NOW)


class TestHandingAHoldOver:
    async def test_blocks_the_task_and_files_one_record_that_says_everything(
        self, ladder: _Ladder, held: AttemptRecord,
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

    async def test_is_repeated_without_a_second_record(self, ladder: _Ladder, held: AttemptRecord) -> None:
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

    async def test_files_for_every_generation(self, ladder: _Ladder, held: AttemptRecord) -> None:
        later = reserved(attempt_spec(generation=2))
        other = held.model_copy(update={'identity': later.identity, 'pins': later.pins})
        ids = {await ladder.escalations().hand_over(record, 'held too long') for record in (held, other)}
        assert len(ids) == 2 == len(ladder.open())

    async def test_files_even_if_the_task_cannot_be_blocked(
        self, ladder: _Ladder, held: AttemptRecord, caplog: pytest.LogCaptureFixture,
    ) -> None:
        ladder.blocking_fails = True
        assert ladder.record(await ladder.escalations().hand_over(held, 'held too long')).status == 'pending'
        assert 'the task store is down' in caplog.text

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_leaves_a_task_that_has_ended_as_it_is(
        self, ladder: _Ladder, held: AttemptRecord, status: str,
    ) -> None:
        ladder.status = status
        assert ladder.record(await ladder.escalations().hand_over(held, 'held too long')).status == 'pending'
        assert ladder.blocked == []

    async def test_waits_for_a_queue(self, held: AttemptRecord) -> None:
        escalations = _Ladder(None).escalations()
        assert await escalations.hand_over(held, 'held too long') is None
        assert await escalations.ruling_on('esc-1-1') is None
        assert await escalations.raise_bench(_BENCHED) is None
        await escalations.close(held, 'settled')
        await escalations.clear_bench('box')


class TestTheRuling:
    async def test_is_open_until_somebody_closes_it(self, ladder: _Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        assert ladder.queue is not None
        assert escalation_id is not None
        assert await escalations.ruling_on(escalation_id) is None
        ladder.queue.park(escalation_id, 'waiting for a new disk', resolved_by='leo')
        assert await escalations.ruling_on(escalation_id) is None

    @pytest.mark.parametrize('dismiss', [False, True])
    async def test_names_who_closed_it_and_how(self, ladder: _Ladder, held: AttemptRecord, dismiss: bool) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        assert ladder.queue is not None
        assert escalation_id is not None
        ladder.queue.resolve(escalation_id, 'the laptop is back', dismiss=dismiss, resolved_by='leo')
        assert await escalations.ruling_on(escalation_id) == Ruling(resolver='leo', text='the laptop is back')

    async def test_is_unknown_for_a_record_nobody_can_read(
        self, ladder: _Ladder, caplog: pytest.LogCaptureFixture,
    ) -> None:
        assert await ladder.escalations().ruling_on('esc-15638-9') is None
        assert 'esc-15638-9' in caplog.text


class TestClosing:
    async def test_resumes_the_task_and_touches_nothing_else_on_it(self, ladder: _Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        escalation_id = await escalations.hand_over(held, 'held too long')
        assert ladder.queue is not None
        task = held.identity.task_id
        unrelated = Escalation(
            id=ladder.queue.make_id(task), task_id=task, agent_role='implementer', severity='blocking',
            category='infra_issue', summary='another thing', level=1)
        ladder.queue.submit(unrelated)
        wrapper = dataclasses.replace(
            unrelated, id=ladder.queue.make_id(task), level=2, agent_role='auto-watcher',
            members=[str(escalation_id)], root_cause='a dead laptop')
        ladder.queue.submit(wrapper)

        for _ in range(2):
            await escalations.close(held, 'the attempt settled')

        closed = ladder.record(escalation_id)
        assert (closed.status, closed.resolution, closed.resolution_action) == (
            'resolved', 'the attempt settled', 'resume')
        assert ladder.record(wrapper.id).status == 'resolved'
        assert [record.id for record in ladder.open()] == [unrelated.id]

    async def test_closes_no_other_attempts_record(self, ladder: _Ladder, held: AttemptRecord) -> None:
        escalations = ladder.escalations()
        await escalations.hand_over(held, 'held too long')
        await escalations.close(reserved(attempt_spec(generation=2)), 'settled')
        assert len(ladder.open()) == 1


class TestABench:
    async def test_has_one_record_per_host_until_it_is_lifted(self, ladder: _Ladder) -> None:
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

