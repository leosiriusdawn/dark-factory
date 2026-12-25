"""Production's steward reports each L0 it handles to a shadow sink (task 5820).

The sink hears three things: the L0 about to be handed to the agent
(``notify_steward_l0``, after every guard and before the invocation), each
published conclusion (``notify_steward_concluded``), and the instance's end
(``notify_steward_ended``). A sink never changes what the steward does.
"""

from __future__ import annotations

import asyncio
import copy
import operator
import shutil
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _steward_helpers import _make_escalation, _make_result, _sole_invocation_end_data
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult, CliSubtype

from orchestrator.steward import TaskSteward
from orchestrator.workflow_types import (
    PublishedStewardOutcome,
    StewardBudgetExhausted,
    StewardInterrupted,
    StewardL0,
    StewardOutcome,
    StewardReescalatedL1,
    StewardResolved,
    StewardShadowSink,
)


class _RecordingSink:
    """A StewardShadowSink that records every call, optionally raising from each."""

    def __init__(self, *, raises: bool = False) -> None:
        self.raises = raises
        self.l0s: list[StewardL0] = []
        self.concluded: list[tuple[str, str, StewardOutcome]] = []
        self.ended: list[str] = []

    def notify_steward_l0(self, l0: StewardL0) -> None:
        self.l0s.append(l0)
        if self.raises:
            raise RuntimeError('sink down')

    def notify_steward_concluded(
        self, lineage_id: str, escalation_id: str, outcome: StewardOutcome,
    ) -> None:
        self.concluded.append((lineage_id, escalation_id, outcome))
        if self.raises:
            raise RuntimeError('sink down')

    def notify_steward_ended(self, lineage_id: str) -> None:
        self.ended.append(lineage_id)
        if self.raises:
            raise RuntimeError('sink down')


def _sink_typed(sink: _RecordingSink) -> StewardShadowSink:
    return sink


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


@pytest.fixture
def l0(queue: EscalationQueue) -> Escalation:
    escalation = _make_escalation(id=queue.make_id('42'), summary='a problem')
    queue.submit(escalation)
    return escalation


def _build(
    make_steward, queue: EscalationQueue, sink: _RecordingSink | None, *,
    mode: str = 'fresh_per_l0', event_store=None,
) -> TaskSteward:
    return make_steward(
        escalation_queue=queue, config_overrides={'steward_session_mode': mode},
        event_store=event_store, shadow=None if sink is None else _sink_typed(sink),
    )


def _builder(steward: TaskSteward, name: str) -> AsyncMock:
    """``make_steward``'s mock for one of its briefing builders."""
    builder = getattr(steward.briefing, name)
    assert isinstance(builder, AsyncMock)
    return builder


def _briefed(steward: TaskSteward, name: str) -> Mapping[str, Any]:
    """The keyword arguments *name* was last awaited with."""
    awaited = _builder(steward, name).await_args
    assert awaited is not None
    return awaited.kwargs


class _Agent:
    """Stands in for the agent CLI: resolves the L0 in hand and answers *result*."""

    def __init__(self, queue: EscalationQueue, sink: _RecordingSink | None = None) -> None:
        self.queue = queue
        self.sink = sink
        self.calls = 0
        self.l0s_seen_at_invoke: list[int] = []
        self.result: AgentResult | None = None
        self.handling: str | None = None

    async def invoke_agent(self, **kwargs) -> AgentResult:
        self.calls += 1
        if self.sink is not None:
            self.l0s_seen_at_invoke.append(len(self.sink.l0s))
        assert self.handling is not None
        self.queue.resolve(self.handling, f'handled {self.handling}')
        return self.result or _make_result(session_id=f'sess-{self.calls}')

    async def handle(self, steward: TaskSteward, escalation: Escalation) -> None:
        self.handling = escalation.id
        with patch('orchestrator.steward.invoke_agent', side_effect=self.invoke_agent):
            await steward._handle_escalation(escalation)


def _published(steward: TaskSteward) -> asyncio.Queue[PublishedStewardOutcome]:
    channel: asyncio.Queue[PublishedStewardOutcome] = asyncio.Queue()
    steward.set_outcome_channel(channel)
    return channel


def _drain(channel: asyncio.Queue[PublishedStewardOutcome]) -> list[PublishedStewardOutcome]:
    out = []
    while not channel.empty():
        out.append(channel.get_nowait())
    return out


@pytest.mark.asyncio
class TestNotifyL0:
    @pytest.mark.parametrize('mode', ['fresh_per_l0', 'resume'])
    async def test_a_handled_l0_is_reported_once_before_the_agent_runs(
        self, make_steward, queue, l0, mode,
    ):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink, mode=mode)
        agent = _Agent(queue, sink)
        task_at_handling = copy.deepcopy(steward.task)

        await agent.handle(steward, l0)

        assert agent.l0s_seen_at_invoke == [1]
        [reported] = sink.l0s
        assert reported.task_id == '42'
        assert reported.escalation_id == l0.id
        assert reported.escalation == l0.to_dict()
        assert reported.task == task_at_handling
        assert reported.worktree == steward.worktree
        assert reported.production_mode == mode
        assert reported.lineage_id

    async def test_the_reported_records_are_copies(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        before = l0.to_dict()

        await _Agent(queue, sink).handle(steward, l0)
        l0.summary = 'mutated afterwards'
        steward.task['title'] = 'mutated afterwards'
        briefed = _briefed(steward, 'build_steward_initial_prompt')
        briefed['pending_escalations'][0]['summary'] = 'mutated afterwards'

        [reported] = sink.l0s
        assert reported.escalation == before
        assert reported.task['title'] == 'Test Task'
        assert [dict(r) for r in reported.pending_escalations] == [before]
        for record in reported.pending_escalations:
            pytest.raises(TypeError, operator.setitem, record, 'summary', 'mutated')

    async def test_the_reported_pending_list_is_the_one_productions_briefing_reads(
        self, make_steward, queue, l0,
    ):
        sibling = _make_escalation(id=queue.make_id('42'), summary='a sibling problem')
        queue.submit(sibling)
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink, mode='fresh_per_l0')

        await _Agent(queue, sink).handle(steward, l0)

        [reported] = sink.l0s
        briefed = _briefed(steward, 'build_steward_initial_prompt')
        reported_pending = [dict(r) for r in reported.pending_escalations]
        assert reported_pending == briefed['pending_escalations']
        assert {r['id'] for r in reported_pending} == {l0.id, sibling.id}

    async def test_a_continued_session_still_reports_the_pending_list(
        self, make_steward, queue,
    ):
        first, second, third = (_make_escalation(id=queue.make_id('42')) for _ in range(3))
        for escalation in (first, second, third):
            queue.submit(escalation)
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink, mode='resume')
        agent = _Agent(queue, sink)

        await agent.handle(steward, first)
        await agent.handle(steward, second)

        _builder(steward, 'build_steward_continuation_prompt').assert_awaited_once()
        continued = _briefed(steward, 'build_steward_continuation_prompt')
        assert continued['escalation']['id'] == second.id
        reported = sink.l0s[1]
        assert reported.escalation_id == second.id
        assert {r['id'] for r in reported.pending_escalations} == {second.id, third.id}

    async def test_the_production_mode_is_read_at_each_handling(self, make_steward, queue):
        first = _make_escalation(id=queue.make_id('42'))
        second = _make_escalation(id=queue.make_id('42'))
        queue.submit(first)
        queue.submit(second)
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink, mode='fresh_per_l0')
        agent = _Agent(queue, sink)

        await agent.handle(steward, first)
        steward.config.steward_session_mode = 'resume'
        await agent.handle(steward, second)

        assert [r.production_mode for r in sink.l0s] == ['fresh_per_l0', 'resume']

    async def test_a_capped_escalation_is_not_reported(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        steward._capped_escalations.add(l0.id)

        await _Agent(queue, sink).handle(steward, l0)

        assert sink.l0s == []

    async def test_a_vanished_worktree_is_not_reported(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        shutil.rmtree(steward.worktree)

        await _Agent(queue, sink).handle(steward, l0)

        assert sink.l0s == []

    async def test_a_spent_lifetime_budget_is_not_reported(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        steward.metrics.total_cost_usd = steward.config.steward_lifetime_budget

        await _Agent(queue, sink).handle(steward, l0)

        assert sink.l0s == []

    @pytest.mark.parametrize(
        ('guard', 'limit'),
        [
            ('_retry_counts', 'steward_max_attempts'),
            ('_timeout_counts', 'steward_max_timeouts_per_escalation'),
            ('_empty_output_counts', 'steward_max_empty_outputs_per_escalation'),
        ],
    )
    async def test_a_capped_guard_is_not_reported(self, make_steward, queue, l0, guard, limit):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        getattr(steward, guard)[l0.id] = getattr(steward.config, limit)

        agent = _Agent(queue, sink)
        await agent.handle(steward, l0)

        assert sink.l0s == []
        assert agent.calls == 0


@pytest.mark.asyncio
class TestNotifyConcluded:
    async def test_a_resolution_is_reported_with_its_published_outcome(
        self, make_steward, queue, l0,
    ):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        channel = _published(steward)

        await _Agent(queue, sink).handle(steward, l0)

        [published] = _drain(channel)
        assert isinstance(published.outcome, StewardResolved)
        assert sink.concluded == [(sink.l0s[0].lineage_id, l0.id, published.outcome)]

    async def test_a_reescalation_is_reported(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        steward._empty_output_counts[l0.id] = steward.config.steward_max_empty_outputs_per_escalation
        channel = _published(steward)

        await _Agent(queue, sink).handle(steward, l0)

        [published] = _drain(channel)
        assert isinstance(published.outcome, StewardReescalatedL1)
        [(_, escalation_id, outcome)] = sink.concluded
        assert (escalation_id, outcome) == (l0.id, published.outcome)

    async def test_a_wip_gated_give_up_is_reported(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        steward._retry_counts[l0.id] = steward.config.steward_max_attempts

        async def wip() -> bool:
            return True

        steward.set_wip_probe(wip)
        channel = _published(steward)

        await _Agent(queue, sink).handle(steward, l0)

        outcomes = [p.outcome for p in _drain(channel)]
        assert StewardInterrupted(reason='attempt_cap', wip_commits_present=True) in outcomes
        assert [c[2] for c in sink.concluded] == outcomes

    async def test_a_spent_budget_is_reported(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        steward.metrics.total_cost_usd = steward.config.steward_lifetime_budget

        await _Agent(queue, sink).handle(steward, l0)

        [(_, escalation_id, outcome)] = sink.concluded
        assert escalation_id == l0.id
        assert outcome == StewardBudgetExhausted()


@pytest.mark.asyncio
class TestNotifyEndedAndLineage:
    async def test_stop_reports_the_lineage_end_once(self, make_steward, queue, l0):
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)

        await _Agent(queue, sink).handle(steward, l0)
        await steward.stop()

        assert sink.ended == [sink.l0s[0].lineage_id]

    async def test_one_instance_keeps_one_lineage_id(self, make_steward, queue):
        first = _make_escalation(id=queue.make_id('42'))
        second = _make_escalation(id=queue.make_id('42'))
        queue.submit(first)
        queue.submit(second)
        sink = _RecordingSink()
        steward = _build(make_steward, queue, sink)
        agent = _Agent(queue, sink)

        await agent.handle(steward, first)
        await agent.handle(steward, second)
        await steward.stop()

        lineages = {r.lineage_id for r in sink.l0s} | {c[0] for c in sink.concluded} | set(sink.ended)
        assert len(lineages) == 1

    async def test_two_instances_report_different_lineage_ids(self, make_steward, queue):
        first = _make_escalation(id=queue.make_id('42'))
        second = _make_escalation(id=queue.make_id('42'))
        queue.submit(first)
        queue.submit(second)
        sink = _RecordingSink()

        await _Agent(queue, sink).handle(_build(make_steward, queue, sink), first)
        await _Agent(queue, sink).handle(_build(make_steward, queue, sink), second)

        assert sink.l0s[0].lineage_id != sink.l0s[1].lineage_id


@pytest.mark.asyncio
class TestSinkNeverAffectsProduction:
    async def test_a_raising_sink_leaves_the_l0_handled_and_published(
        self, make_steward, queue, l0,
    ):
        sink = _RecordingSink(raises=True)
        steward = _build(make_steward, queue, sink)
        channel = _published(steward)
        agent = _Agent(queue, sink)

        await agent.handle(steward, l0)
        await steward.stop()

        assert agent.calls == 1
        [published] = _drain(channel)
        assert isinstance(published.outcome, StewardResolved)
        assert queue.get(l0.id).status == 'resolved'
        assert len(sink.l0s) == len(sink.concluded) == len(sink.ended) == 1

    async def test_no_sink_handles_the_l0_as_before(self, make_steward, queue, l0):
        steward = _build(make_steward, queue, None)
        channel = _published(steward)
        agent = _Agent(queue)

        await agent.handle(steward, l0)
        await steward.stop()

        assert agent.calls == 1
        [published] = _drain(channel)
        assert isinstance(published.outcome, StewardResolved)


@pytest.mark.asyncio
class TestInvocationEndData:
    @pytest.mark.parametrize(
        ('subtype', 'killed'), [(CliSubtype.ERROR_MAX_BUDGET_USD, True), (CliSubtype.SUCCESS, False), ('', False)],
    )
    async def test_budget_killed_tracks_the_budget_exhausted_subtype(
        self, make_steward, queue, l0, subtype, killed,
    ):
        events = MagicMock()
        steward = _build(make_steward, queue, None, event_store=events)
        agent = _Agent(queue)
        agent.result = _make_result(subtype=subtype)

        await agent.handle(steward, l0)

        assert _sole_invocation_end_data(events.emit)['budget_killed'] is killed

    @pytest.mark.parametrize('fallbacks', [0, 2])
    async def test_resume_fallbacks_is_the_results_count(
        self, make_steward, queue, l0, fallbacks,
    ):
        # The count is the shared cap-retry loop's own, so the loop is what is faked.
        events = MagicMock()
        steward = _build(make_steward, queue, None, event_store=events)

        async def loop(*args, **kwargs) -> AgentResult:
            queue.resolve(l0.id, 'handled')
            return replace(_make_result(), resume_fallbacks=fallbacks)

        with patch('orchestrator.steward.invoke_with_cap_retry', side_effect=loop):
            await steward._handle_escalation(l0)

        assert _sole_invocation_end_data(events.emit)['resume_fallbacks'] == fallbacks
