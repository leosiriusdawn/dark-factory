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
import dataclasses
import uuid

import pytest
from _triage_observer_fixtures import throttled
from _triage_writer_fixtures import (
    CHILD_TEXT,
    EXTENSION,
    PARENT_ID,
    PROJECT,
    CheckTransport,
    hang_forever,
    live_request,
    once,
    writer_rig,
)

from fused_memory.maintenance.triage_cohort import Arm
from fused_memory.server.triage_candidate import Check
from fused_memory.server.triage_controller import OverrideRefusal
from fused_memory.server.triage_evaluation import arm_of
from fused_memory.server.triage_writer import LIVE_BUDGET_SECONDS, LiveKeep
from fused_memory.services.triage_controls import ControlFault
from fused_memory.services.triage_evidence import Phase
from fused_memory.services.write_journal import Mem0IntentStatus

pytestmark = pytest.mark.medium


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

        writer = rig.build_writer(duplicate_probe=hanging_probe)
        op = str(uuid.uuid4())
        override = await writer.propose(live_request(op))
        assert override is not None
        task = asyncio.ensure_future(writer.finalize_triage(override, rig.standalone_write(op)))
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
        override = await rig.writer.propose(live_request(op))
        assert override is not None
        rig.mem0.on_add = hang
        task = asyncio.ensure_future(rig.writer.finalize_triage(override, rig.standalone_write(op)))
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


_OVERRUN_DEFECT = 'review:14602:0f6e8a7e666e'
#: An authorize that outlived the deadline: unbounded, or unlatched on the control-arm and back-off exits.
_LATE_AUTHORIZE_DEFECT = 'review:14602:df8f64a90fa3'


async def _stops_on_overrun(rig) -> None:
    faults = {record.fault for record in await rig.controller.control.faults(rig.epoch.epoch_id)}
    assert ControlFault.INLINE_OVERRUN in faults
    assert await rig.controller.authorize_override(PROJECT, 'wk-next') is OverrideRefusal.STOPPED
    assert rig.writer.status().overruns == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('where', [
    'candidate',
    pytest.param('confirm', marks=pytest.mark.defect(_OVERRUN_DEFECT)),
])
async def test_an_inline_overrun_latches_a_stop(tmp_path, mock_config, build_memory_service, where):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        async def overrun() -> None:
            rig.clock.advance(20.0)

        if where == 'candidate':
            rig.transport.on_call = overrun
        else:
            rig.authority.on_confirm = overrun
        ack = await rig.add()

        assert ack.get('canonical_id') == PARENT_ID, ack
        await _stops_on_overrun(rig)


@pytest.mark.asyncio
@pytest.mark.defect(_OVERRUN_DEFECT)
async def test_an_overrun_before_the_gate_latches_a_stop(tmp_path, mock_config, build_memory_service):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        op = str(uuid.uuid4())
        override = await rig.writer.propose(live_request(op))
        assert override is not None

        async def slow_write(**arguments):
            rig.clock.advance(20.0)  # a journal-lock wait or add_memory's pre-intent reads
            return await rig.standalone_write(op)(**arguments)

        assert await rig.writer.finalize_triage(override, slow_write) is None

        assert rig.writer.status().kept.get(LiveKeep.LATE) == 1
        await _stops_on_overrun(rig)
        assert await rig.intents(op) == ()


def _control_arm_key(epoch) -> str:
    return next(
        key for key in (f'wk-control-{n}' for n in range(10_000))
        if arm_of(epoch.phase, epoch.bucket(key)) is Arm.CONTROL
    )


@pytest.mark.asyncio
@pytest.mark.defect(_OVERRUN_DEFECT)
@pytest.mark.parametrize('exit_after_authorize', [
    'treated',
    pytest.param('control_arm', marks=pytest.mark.defect(_LATE_AUTHORIZE_DEFECT)),
    pytest.param('backing_off', marks=pytest.mark.defect(_LATE_AUTHORIZE_DEFECT)),
])
async def test_an_authorize_past_the_allowance_latches_a_stop(
    tmp_path, mock_config, build_memory_service, exit_after_authorize,
):
    phase = Phase.CANARY if exit_after_authorize == 'control_arm' else Phase.FULL
    transport = CheckTransport(bodies={**EXTENSION, Check.SHARED_CLAIM: throttled(5)})
    async with writer_rig(tmp_path, mock_config, build_memory_service, phase=phase, transport=transport) as rig:
        request = live_request(str(uuid.uuid4()))
        if exit_after_authorize == 'control_arm':
            request = dataclasses.replace(request, write_key=_control_arm_key(rig.epoch))
        elif exit_after_authorize == 'backing_off':
            assert await rig.writer.propose(live_request(str(uuid.uuid4()))) is None
            assert rig.writer.status().kept.get(LiveKeep.CANDIDATE_KEPT) == 1

        async def slow_authorize() -> None:
            rig.clock.advance(20.0)

        rig.authority.on_authorize = slow_authorize
        assert await rig.writer.propose(request) is None

        assert rig.writer.status().kept.get(LiveKeep.LATE) == 1
        await _stops_on_overrun(rig)


@pytest.mark.asyncio
@pytest.mark.defect(_LATE_AUTHORIZE_DEFECT)
async def test_an_authorize_that_outlives_the_deadline_is_cut_off(tmp_path, mock_config, build_memory_service):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        rig.authority.on_authorize = hang_forever
        rig.writer = rig.build_writer(budget_seconds=1e-6)

        assert await rig.writer.propose(live_request(str(uuid.uuid4()))) is None

        assert rig.writer.status().kept.get(LiveKeep.LATE) == 1
        assert rig.transport.calls == []


@pytest.mark.asyncio
@pytest.mark.defect(_OVERRUN_DEFECT)
async def test_a_target_read_past_the_allowance_latches_a_stop(tmp_path, mock_config, build_memory_service):
    async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
        async def authorize_at_the_deadline() -> None:
            rig.clock.advance(LIVE_BUDGET_SECONDS)  # on time to the tick: the target read gets a zero bound

        async def overrunning_reader(project_id: str, memory_id: str):
            rig.clock.advance(20.0)
            await hang_forever()

        rig.authority.on_authorize = authorize_at_the_deadline
        rig.writer = rig.build_writer(parent_reader=overrunning_reader)

        assert await rig.writer.propose(live_request(str(uuid.uuid4()))) is None

        assert rig.writer.status().kept.get(LiveKeep.LATE) == 1
        assert rig.transport.calls == []
        await _stops_on_overrun(rig)
