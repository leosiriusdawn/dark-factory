"""Stop and cancellation on either side of a live override's intent commit (PRD write-triage-shadow §§5–6, leaf θ).

An override's authority is re-checked inside the journal unit that commits
its intent. A stop that lands before that commit reverts the write to its
baseline amendment; one that lands after it lets the committed intent finish,
exactly once. A cancellation before the commit leaves nothing of the
override; one after it leaves a pending intent that intent recovery finishes.
The stops here are the operator CLI's: second store instances latching the
flag and stopping the epoch. Rig: ``_triage_writer_fixtures.py``.
"""

from __future__ import annotations

import asyncio
import functools
import uuid

import pytest
from _triage_observer_fixtures import attach_decision
from _triage_writer_fixtures import (
    AGENT,
    CHILD_TEXT,
    EXTENSION,
    PARENT_ID,
    PROJECT,
    CheckTransport,
    once,
    writer_rig,
)

from fused_memory.server.triage_controller import OverrideRefusal, mem0_parent_reader
from fused_memory.server.triage_writer import LiveKeep, LiveRequest, TriageWriter
from fused_memory.services.triage_controls import ControlFault
from fused_memory.services.triage_evidence import Phase
from fused_memory.services.write_journal import Mem0IntentStatus

pytestmark = pytest.mark.medium


def _request(write_op_id: str, content: str = CHILD_TEXT) -> LiveRequest:
    return LiveRequest(
        project_id=PROJECT, write_key=f'wk-{write_op_id}', write_op_id=write_op_id, category='procedural_knowledge',
        content=content, decision=attach_decision(PARENT_ID), caller_controls=frozenset(), dual_write=False,
        previews_readable=True,
    )


def _write(rig, write_op_id: str, content: str = CHILD_TEXT):
    """The standalone write ``finalize_triage`` performs, as the handler binds it."""
    return functools.partial(
        rig.service.add_memory, content=content, category='procedural_knowledge', project_id=PROJECT,
        agent_id=AGENT, metadata=None, write_op_id=write_op_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('side', ['before', 'after'])
async def test_stop_at_intent(tmp_path, mock_config, build_memory_service, side):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        if side == 'before':
            rig.transport.on_call = once(rig.operator_stop)
        else:
            rig.mem0.on_add = rig.operator_stop

        ack = await rig.add()
        calls = len(rig.transport.calls)
        later = await rig.add(f'{CHILD_TEXT} After the stop.')

        epoch = await rig.controller.store.current_epoch()
        assert epoch is not None and epoch.phase is Phase.STOPPED
        if side == 'before':
            assert ack.get('canonical_id') == PARENT_ID, ack
            assert rig.writer.status().kept.get(LiveKeep.NOT_CONFIRMED) == 1
            assert rig.writer.status().applied == 0
        else:
            assert ack['routed'] == 'stored' and 'canonical_id' not in ack, ack
            assert rig.writer.status().applied == 1
            standalone = [point for point in rig.mem0.written().values() if 'parent_id' not in point]
            assert len(standalone) == 1
        assert later.get('canonical_id') == PARENT_ID, later
        assert len(rig.transport.calls) == calls


@pytest.mark.asyncio
async def test_a_cancel_before_the_intent_leaves_nothing_of_the_override(
    tmp_path, mock_config, build_memory_service,
):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        entered = asyncio.Event()

        async def hanging_probe(project_id: str, category: str, content: str) -> bool:
            entered.set()
            await asyncio.Event().wait()
            raise AssertionError('a hung probe never answers')

        writer = TriageWriter(
            rig.controller, model_call=rig.transport, parent_reader=mem0_parent_reader(rig.service),
            duplicate_probe=hanging_probe, clock=rig.clock,
        )
        op = str(uuid.uuid4())
        override = await writer.propose(_request(op))
        assert override is not None
        task = asyncio.ensure_future(writer.finalize_triage(override, _write(rig, op)))
        await entered.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert rig.mem0.written() == {}
        assert await rig.intents(op) == ()


@pytest.mark.asyncio
async def test_a_cancel_after_the_intent_finishes_through_recovery_once(
    tmp_path, mock_config, build_memory_service,
):
    transport = CheckTransport(bodies=dict(EXTENSION))
    async with writer_rig(tmp_path, mock_config, build_memory_service, transport=transport) as rig:
        entered = asyncio.Event()

        async def hang() -> None:
            entered.set()
            await asyncio.Event().wait()

        op = str(uuid.uuid4())
        override = await rig.writer.propose(_request(op))
        assert override is not None
        rig.mem0.on_add = hang
        task = asyncio.ensure_future(rig.writer.finalize_triage(override, _write(rig, op)))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        [pending] = await rig.intents(op)
        assert pending.status is Mem0IntentStatus.PENDING

        await rig.service.recover_mem0_intents()

        [point] = rig.mem0.written().values()
        assert 'parent_id' not in point
        assert point['related_note']['earlier_id'] == PARENT_ID
        [landed] = await rig.intents(op)
        assert landed.status is Mem0IntentStatus.COMPLETED


@pytest.mark.asyncio
async def test_an_inline_overrun_latches_a_stop(tmp_path, mock_config, build_memory_service):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        async def overrun() -> None:
            rig.clock.advance(20.0)

        rig.transport.on_call = overrun
        ack = await rig.add()

        assert ack.get('canonical_id') == PARENT_ID, ack
        faults = {record.fault for record in await rig.controller.control.faults(rig.epoch.epoch_id)}
        assert ControlFault.INLINE_OVERRUN in faults
        assert await rig.controller.authorize_override(PROJECT, 'wk-next') is OverrideRefusal.STOPPED
