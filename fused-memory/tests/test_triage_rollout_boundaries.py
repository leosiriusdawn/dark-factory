"""One write at a time across the write-triage boundaries: decision to writer, receipt to observation, reference to reader.

Each row goes through the public ``add_memory`` and read tools on a live epoch.
The decision rows run on ``_triage_writer_fixtures.writer_rig``, whose live
budget is measured on a hand-moved clock; the others on a
``triage_rollout_harness.World``. The epoch-level rows are in
``tests/test_triage_rollout_integration.py``.
``scripts/check-triage-rollout.py`` runs both files and requires a passing test
for every row.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Awaitable, Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
from _triage_observer_fixtures import PARENT_ID_KEY, sequential_id, throttled
from _triage_rollout_transports import Candidate, ScriptedJudge, WarmRenderer
from _triage_rollout_transports import renderer_fixture as renderer_fixture
from _triage_writer_fixtures import (
    CHILD_TEXT,
    IN_BAND_SCORE,
    PARENT_ID,
    PARENT_TEXT,
    SEPARATE,
    CheckTransport,
    WriterRig,
    once,
    writer_rig,
)
from triage_rollout_harness import Boundary, Polarity, rollout_world
from triage_rollout_harness import evidences_fixture as evidences_fixture

from fused_memory.llm.openai_responses import ResponsesReply
from fused_memory.maintenance.link_heal import KIND_KEY
from fused_memory.server.grouped_read import CONTESTED_METADATA_KEY
from fused_memory.server.triage_candidate import Check, KeepReason
from fused_memory.server.triage_writer import LiveKeep
from fused_memory.services.triage_evidence import Phase

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Decision to writer.
# ---------------------------------------------------------------------------

#: Each check's lowest passing score.
AT_THE_BAR: Mapping[Check, Mapping[str, Any]] = {
    Check.SHARED_CLAIM: {**SEPARATE[Check.SHARED_CLAIM], 'separation': 20},
    Check.INDEPENDENT_SUMMARIES: {**SEPARATE[Check.INDEPENDENT_SUMMARIES], 'separation': 70},
    Check.PROTECT_READER: {**SEPARATE[Check.PROTECT_READER], 'separation': 0},
}
SIBLING_ID = sequential_id(8)
SIBLING_TEXT = 'Draining the queue takes up to ten minutes on the largest worker.'


@dataclass
class OverlappingTransport(CheckTransport):
    """A :class:`CheckTransport` that keeps what each check was asked, and answers the last two only together."""

    asked: list[str] = field(default_factory=list)
    _both_in_flight: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, *, user_content: str, **request: Any) -> ResponsesReply:
        self.asked.append(user_content)
        reply = await super().__call__(**request)
        if len(self.asked) == len(Check):
            self._both_in_flight.set()
        if self.calls[-1] is not Check.SHARED_CLAIM:
            await self._both_in_flight.wait()
        return reply


@contextlib.contextmanager
def judge_answering(verdict: str, candidate_id: str) -> Iterator[None]:
    with patch('openai.AsyncOpenAI', return_value=ScriptedJudge(verdict, candidate_id).client()):
        yield


@pytest.mark.asyncio
async def test_a_veto_at_the_exact_scores_files_one_standalone_beside_the_hoisted_parent(
    tmp_path, mock_config, build_memory_service, evidences,
) -> None:
    evidences(Boundary.DECISION_WRITER, Polarity.POSITIVE)
    transport = OverlappingTransport(AT_THE_BAR)
    async with writer_rig(tmp_path, mock_config, build_memory_service, transport=transport) as rig:
        rig.mem0.put(
            SIBLING_ID, SIBLING_TEXT, category='procedural_knowledge', **{PARENT_ID_KEY: PARENT_ID, KIND_KEY: 'amendment'},
        )
        rig.mem0.score(SIBLING_ID, IN_BAND_SCORE + 0.01)
        with judge_answering('amends', SIBLING_ID):
            ack = await rig.add()

        assert ack['routed'] == 'stored' and 'canonical_id' not in ack
        assert transport.calls[0] is Check.SHARED_CLAIM
        assert set(transport.calls[1:]) == {Check.INDEPENDENT_SUMMARIES, Check.PROTECT_READER}
        assert all(PARENT_TEXT in asked and CHILD_TEXT in asked for asked in transport.asked)
        assert not any(SIBLING_TEXT in asked for asked in transport.asked)
        assert set(rig.mem0.written()) - {SIBLING_ID} == set(ack['memory_ids'])
        (stored_id,) = ack['memory_ids']
        assert not {PARENT_ID_KEY, KIND_KEY, CONTESTED_METADATA_KEY} & rig.mem0.points[stored_id].keys()
        assert rig.writer.status().applied == 1


async def edit_the_parent(rig: WriterRig) -> None:
    rig.mem0.points[PARENT_ID]['data'] = f'{PARENT_TEXT} Edited.'


@dataclass(frozen=True)
class Kept:
    """One reason a treated write keeps its ordinary filing."""

    filed_as: str
    reason: LiveKeep | KeepReason
    #: Answers over :data:`AT_THE_BAR`.
    bodies: Mapping[Check, Mapping[str, Any] | BaseException] = field(default_factory=dict)
    verdict: str = 'amends'
    content: str = CHILD_TEXT
    metadata: Mapping[str, Any] | None = None
    mid_decision: Callable[[WriterRig], Awaitable[None]] | None = None


def scored(check: Check, **changes: Any) -> Mapping[Check, Mapping[str, Any]]:
    return {check: {**AT_THE_BAR[check], **changes}}


@pytest.mark.asyncio
@pytest.mark.parametrize('case', [
    pytest.param(Kept(
        'amended', KeepReason.CHECK_KEPT, scored(Check.SHARED_CLAIM, separation=19),
    ), id='a-below-20'),
    pytest.param(Kept(
        'amended', KeepReason.CHECK_KEPT, scored(Check.INDEPENDENT_SUMMARIES, separation=69),
    ), id='b-below-70'),
    pytest.param(Kept(
        'amended', KeepReason.MALFORMED, scored(Check.PROTECT_READER, separation=True),
    ), id='boolean-score'),
    pytest.param(Kept(
        'amended', KeepReason.CHECK_KEPT, scored(Check.SHARED_CLAIM, relation='same'),
    ), id='same-claim'),
    pytest.param(Kept('contested', KeepReason.DISPUTE, verdict='contests'), id='disputed'),
    pytest.param(Kept(
        'restated', KeepReason.RESTATEMENT, verdict='restates', content=PARENT_TEXT,
    ), id='restated'),
    pytest.param(Kept(
        'stored', KeepReason.CALLER_CONTROL, metadata={'allow_near_duplicate': True},
    ), id='caller-decided'),
    pytest.param(Kept(
        'amended', KeepReason.LONG_INPUT, content=CHILD_TEXT + ' More on batching.' * 240,
    ), id='input-over-4000-characters'),
    pytest.param(Kept(
        'amended', LiveKeep.TARGET_CHANGED, mid_decision=edit_the_parent,
    ), id='parent-edited-while-judged'),
    pytest.param(Kept(
        'amended', KeepReason.THROTTLED, {Check.SHARED_CLAIM: throttled()},
    ), id='throttled'),
    pytest.param(Kept(
        'amended', KeepReason.LATE, {Check.PROTECT_READER: TimeoutError()},
    ), id='call-timed-out'),
])
async def test_a_write_short_of_a_clean_veto_keeps_its_ordinary_filing(
    tmp_path, mock_config, build_memory_service, evidences, case: Kept,
) -> None:
    evidences(Boundary.DECISION_WRITER, Polarity.NEGATIVE)
    transport = CheckTransport({**AT_THE_BAR, **case.bodies})
    async with writer_rig(tmp_path, mock_config, build_memory_service, transport=transport) as rig:
        if (mid_decision := case.mid_decision) is not None:
            transport.on_call = once(lambda: mid_decision(rig))
        with judge_answering(case.verdict, PARENT_ID):
            ack = await rig.add(case.content, metadata=case.metadata)

        assert ack['routed'] == case.filed_as
        assert ack.get('canonical_id') == (None if case.filed_as == 'stored' else PARENT_ID)
        status = rig.writer.status()
        assert status.applied == 0
        if isinstance(case.reason, KeepReason):
            assert dict(status.candidate_keeps) == {case.reason: 1}
            assert dict(status.kept) == {LiveKeep.CANDIDATE_KEPT: 1}
        else:
            assert dict(status.kept) == {case.reason: 1}


# ---------------------------------------------------------------------------
# Receipt to observation.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_write_retried_across_a_restart_is_counted_once_under_the_id_that_landed(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.RECEIPT_OBSERVATION, Polarity.POSITIVE)
    evidences(Boundary.RECEIPT_OBSERVATION, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.FULL, renderer=renderer) as world:
        world.at(days=2)
        await world.tick()
        world.mem0.fail_adds = 1
        parent = world.earlier_record()
        ack = await world.amend(candidate=Candidate.VETO, parent=parent)
        assert (ack['routed'], ack['stores_pending_retry']) == ('stored', ['mem0'])
        await world.tick()
        (pending,) = await world.controller.store.unsettled(8)
        assert (await world.collected()).ops == ()

        await world.restart()
        retried = await world.service.retry_due_mem0_intents(now=datetime.now(UTC) + timedelta(days=1))
        assert retried.landed == 1
        await world.tick()
        (op,) = (await world.collected()).ops
        assert (op.changed, op.delivered) == (True, True)
        (landed_id,) = world.mem0.points.keys() - {parent}
        settled = await world.controller.store.trial_evidence(pending.write_op_id)
        assert settled is not None and settled.record.stored_id == landed_id
        assert await world.gaps() == {}


@pytest.mark.asyncio
async def test_a_shadow_epoch_changes_no_ack(tmp_path, build_memory_service, evidences) -> None:
    evidences(Boundary.RECEIPT_OBSERVATION, Polarity.POSITIVE)

    async def acks(name: str, *, enabled: bool) -> list[dict[str, Any]]:
        async with rollout_world(
            tmp_path / name, build_memory_service, phase=Phase.SHADOW, config={'triage_rollout': {'enabled': enabled}},
        ) as world:
            return [
                await world.amend(candidate=Candidate.VETO),
                await world.amend(candidate=Candidate.PREVIEW),
                await world.standalone(),
            ]

    disabled = await acks('disabled', enabled=False)
    assert [ack['routed'] for ack in disabled] == ['amended', 'amended', 'stored']
    assert json.dumps(await acks('shadow', enabled=True)) == json.dumps(disabled)


@pytest.mark.asyncio
async def test_a_replayed_call_is_neither_observed_nor_judged_again(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RECEIPT_OBSERVATION, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.FULL) as world:
        world.at(days=2)
        await world.tick()
        ack = await world.amend()
        asked = world.candidate.calls
        again = await world.add(world.links[-1].child_text)
        assert (again['memory_ids'], again['write_outcome']) == (ack['memory_ids'], 'replayed')
        await world.tick()
        assert (world.candidate.calls, world.mem0.adds) == (asked, 1)
        assert len((await world.collected()).ops) == 1


@pytest.mark.asyncio
async def test_writes_past_the_handoff_lower_reconciliation_and_never_count(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RECEIPT_OBSERVATION, Polarity.NEGATIVE)
    async with rollout_world(
        tmp_path, build_memory_service, phase=Phase.SHADOW, parked_handoff=1,
    ) as world:
        world.at(days=2)
        for _ in range(3):
            await world.standalone()
        world.observer.start()
        await world.observer.drained()
        world.clock.advance(timedelta(minutes=11))
        await world.tick()
        assert await world.gaps() == {'handoff_full': 2}
        collected = await world.collected()
        assert len(collected.ops) == 1
        assert (collected.health.reconciled_writes, collected.health.journal_writes) == (1, 3)


@pytest.mark.asyncio
async def test_a_write_no_observer_saw_is_a_gap_and_never_counts(tmp_path, build_memory_service, evidences) -> None:
    evidences(Boundary.RECEIPT_OBSERVATION, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.SHADOW, observed=False) as world:
        world.at(days=2)
        await world.standalone()
        await world.tick()
        assert await world.gaps() == {'missing_offer': 1}
        collected = await world.collected()
        assert collected.ops == ()
        assert (collected.health.reconciled_writes, collected.health.journal_writes) == (0, 1)
