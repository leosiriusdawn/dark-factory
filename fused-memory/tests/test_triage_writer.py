"""The live write boundary: one authorized filing decision per fresh write (PRD write-triage-shadow §§1–3, 5–6, leaf θ).

The subject is ``server/triage_writer.py::TriageWriter`` behind the real
add_memory handler. The rig (``_triage_writer_fixtures.py``) is real on disk:
MemoryService over ``ShadowMem0``, WriteJournal, the η controller and its
stores, AddMemoryReplay and the related-note decoration. A veto files the note
as an ordinary standalone exactly once; every other path keeps the baseline
amendment and names its reason.
"""

from __future__ import annotations

import dataclasses
import json
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from _injected_backends import injected_backends
from _triage_observer_fixtures import throttled
from _triage_writer_fixtures import (
    CHILD_TEXT,
    EXTENSION,
    PARENT_ID,
    PARENT_TEXT,
    PROJECT,
    CheckTransport,
    content_in_arm,
    hang_forever,
    live_request,
    writer_rig,
)

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.server.triage_candidate import Check, KeepReason
from fused_memory.server.triage_writer import LiveKeep
from fused_memory.services.triage_evidence import Phase, TrialEvidence, TrialState, WorkState
from fused_memory.services.write_journal import Mem0IntentStatus

pytestmark = pytest.mark.medium

_OVERRUN_DEFECT = 'review:14602:0f6e8a7e666e'
_ALL_CHECKS = {Check.SHARED_CLAIM, Check.INDEPENDENT_SUMMARIES, Check.PROTECT_READER}


async def _last_op(rig) -> str:
    """The write_op_id the latest fresh write was journaled under, from its trial."""
    trials = await rig.controller.store.unsettled(100)
    return max(trials, key=lambda trial: trial.offered_at).write_op_id


def _kept(rig, reason: LiveKeep) -> int:
    return rig.writer.status().kept.get(reason, 0)


class TestOneAuthorizedOverride:
    @pytest.mark.asyncio
    async def test_a_treated_amendment_is_filed_standalone_once(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            ack = await rig.add()

            assert ack['routed'] == 'stored', ack
            assert 'canonical_id' not in ack
            [(memory_id, point)] = rig.mem0.written().items()
            assert ack['memory_ids'] == [memory_id]
            assert 'parent_id' not in point and 'kind' not in point and 'related_note' not in point
            assert rig.transport.calls[0] is Check.SHARED_CLAIM
            assert set(rig.transport.calls) == _ALL_CHECKS and len(rig.transport.calls) == 3
            [intent] = await rig.intents(await _last_op(rig))
            assert intent.status is Mem0IntentStatus.COMPLETED
            assert intent.parent_id is None and intent.memory_ids == (memory_id,)
            assert rig.writer.status().applied == 1

    @pytest.mark.asyncio
    async def test_a_preview_veto_carries_its_reference_to_the_parent(
        self, tmp_path, mock_config, build_memory_service,
    ):
        transport = CheckTransport(bodies=dict(EXTENSION))
        async with writer_rig(tmp_path, mock_config, build_memory_service, transport=transport) as rig:
            ack = await rig.add()

            assert ack['routed'] == 'stored' and 'canonical_id' not in ack, ack
            [point] = rig.mem0.written().values()
            assert 'parent_id' not in point
            assert point['related_note'] == {
                'earlier_id': PARENT_ID,
                'scope': PROJECT,
                'source_digest': text_sha256(CHILD_TEXT),
                'earlier_digest': text_sha256(PARENT_TEXT),
                'policy_version': point['related_note']['policy_version'],
            }

    @pytest.mark.asyncio
    async def test_a_preview_no_reader_can_show_keeps_the_amendment(
        self, tmp_path, mock_config, build_memory_service,
    ):
        transport = CheckTransport(bodies=dict(EXTENSION))
        async with writer_rig(
            tmp_path, mock_config, build_memory_service, transport=transport, previews=False,
        ) as rig:
            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            [point] = rig.mem0.written().values()
            assert point['parent_id'] == PARENT_ID
            assert _kept(rig, LiveKeep.PREVIEW_UNREADABLE) == 1
            assert rig.writer.status().applied == 0

    @pytest.mark.asyncio
    async def test_a_transient_mem0_failure_retries_with_the_preview_kept(
        self, tmp_path, mock_config, build_memory_service,
    ):
        transport = CheckTransport(bodies=dict(EXTENSION))
        async with writer_rig(tmp_path, mock_config, build_memory_service, transport=transport) as rig:
            rig.mem0.fail_adds = 1
            ack = await rig.add()
            assert 'mem0' in ack.get('stores_pending_retry', []), ack
            assert 'canonical_id' not in ack

            retried = await rig.service.retry_due_mem0_intents(now=datetime.now(UTC) + timedelta(days=1))

            assert retried.landed == 1
            assert rig.writer.status().applied == 1
            [point] = rig.mem0.written().values()
            assert 'parent_id' not in point
            assert point['related_note']['earlier_id'] == PARENT_ID


    @pytest.mark.asyncio
    async def test_a_standalone_whose_mem0_leg_did_not_land_is_not_counted_applied(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            async def rejected() -> None:
                raise ValueError('rejected by the provider')

            rig.mem0.on_add = rejected
            ack = await rig.add()

            assert not ack.get('memory_ids') and 'mem0' not in ack.get('stores_pending_retry', []), ack
            status = rig.writer.status()
            assert (status.applied, status.not_landed) == (0, 1)


class TestArmsAndDisabledBehaviour:
    @pytest.mark.asyncio
    async def test_a_canary_overrides_only_its_treated_arm(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service, phase=Phase.CANARY) as rig:
            treated = content_in_arm(rig.epoch, treated=True)
            controls = [content_in_arm(rig.epoch, treated=False, base=f'{CHILD_TEXT} Control {n}.') for n in (1, 2)]

            control_acks = [await rig.add(content) for content in controls]
            calls_after_controls = len(rig.transport.calls)
            treated_ack = await rig.add(treated)

            assert [ack.get('canonical_id') for ack in control_acks] == [PARENT_ID, PARENT_ID]
            assert calls_after_controls == 0
            assert _kept(rig, LiveKeep.CONTROL_ARM) == 2
            assert treated_ack['routed'] == 'stored' and 'canonical_id' not in treated_ack

    @pytest.mark.asyncio
    async def test_shadow_and_unwired_acks_are_byte_identical(self, tmp_path, mock_config, build_memory_service):
        async def acks(name: str, **rig_args) -> tuple[list[dict], list[Check]]:
            async with writer_rig(tmp_path / name, mock_config, build_memory_service, **rig_args) as rig:
                written = [await rig.add(), await rig.add(), await rig.add(f'{CHILD_TEXT} Again.')]
                return written, rig.transport.calls

        unwired, unwired_calls = await acks('unwired', wire_writer=False)
        shadow, shadow_calls = await acks('shadow', phase=Phase.SHADOW)

        assert unwired[0].get('canonical_id') == PARENT_ID, unwired[0]
        assert unwired_calls == shadow_calls == []
        assert json.dumps(shadow, sort_keys=True) == json.dumps(unwired, sort_keys=True)


class TestTheBaselineIsKept:
    @pytest.mark.asyncio
    async def test_a_caller_control_is_never_judged(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            ack = await rig.add(metadata={'allow_near_duplicate': True})

            assert 'error' not in ack and 'canonical_id' not in ack, ack  # the caller's control stores it
            assert ack['memory_ids'] == list(rig.mem0.written())
            assert rig.transport.calls == []
            assert dict(rig.writer.status().candidate_keeps) == {KeepReason.CALLER_CONTROL: 1}
            assert _kept(rig, LiveKeep.CANDIDATE_KEPT) == 1
            assert rig.writer.status().applied == 0

    @pytest.mark.asyncio
    async def test_a_dual_write_is_never_judged(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            authorized = []

            async def count_authorize() -> None:
                authorized.append(True)

            rig.authority.on_authorize = count_authorize
            ack = await rig.add(dual_write=True)

            assert 'error' not in ack, ack
            assert rig.transport.calls == [] and authorized == []
            assert _kept(rig, LiveKeep.DUAL_WRITE) == 1
            assert rig.writer.status().applied == 0

    @pytest.mark.asyncio
    async def test_an_unbound_write_is_never_judged(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            unbound = dataclasses.replace(live_request(str(uuid.uuid4())), write_op_id=None)

            assert await rig.writer.propose(unbound) is None

            assert rig.transport.calls == []
            assert _kept(rig, LiveKeep.UNBOUND) == 1

    @pytest.mark.asyncio
    async def test_a_gated_write_with_a_graphiti_leg_is_refused_before_any_trace(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            op = str(uuid.uuid4())
            gated = []

            async def gate() -> bool:
                gated.append(True)
                return True

            with pytest.raises(ValueError, match='Mem0-only'):
                await rig.standalone_write(op)(dual_write=True, related_note=None, intent_authority=gate)

            assert gated == []
            assert await rig.journal.get_write_op(op) is None
            assert await rig.intents(op) == ()
            assert rig.mem0.written() == {}
            graphiti_client = injected_backends(rig.service).graphiti.client
            assert graphiti_client.mock_calls == [], graphiti_client.mock_calls

    @pytest.mark.asyncio
    @pytest.mark.defect(_OVERRUN_DEFECT)
    async def test_an_overrun_whose_stop_cannot_be_reported_still_files_the_amendment(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            async def overrun() -> None:
                rig.clock.advance(20.0)

            async def unreachable_store() -> None:
                raise ValueError('unknown phase')

            rig.authority.on_confirm = overrun
            rig.authority.on_report_overrun = unreachable_store
            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            [point] = rig.mem0.written().values()
            assert point['parent_id'] == PARENT_ID
            assert _kept(rig, LiveKeep.LATE) == 1
            assert rig.writer.status().overruns == 1

    @pytest.mark.asyncio
    async def test_a_target_edited_mid_decision_keeps_the_amendment(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            async def edit_parent() -> None:
                rig.mem0.points[PARENT_ID]['data'] = f'{PARENT_TEXT} Edited.'

            rig.transport.on_call = edit_parent
            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            assert _kept(rig, LiveKeep.TARGET_CHANGED) == 1

    @pytest.mark.asyncio
    async def test_an_exact_duplicate_standalone_keeps_the_amendment(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            rig.mem0.put('mem-duplicate', f'  {CHILD_TEXT}\n', category='procedural_knowledge')

            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            assert _kept(rig, LiveKeep.DUPLICATE_RISK) == 1

    @pytest.mark.asyncio
    async def test_a_throttled_candidate_keeps_baseline_and_backs_off(
        self, tmp_path, mock_config, build_memory_service,
    ):
        transport = CheckTransport(bodies={**EXTENSION, Check.SHARED_CLAIM: throttled(5)})
        async with writer_rig(tmp_path, mock_config, build_memory_service, transport=transport) as rig:
            first = await rig.add()
            second = await rig.add(f'{CHILD_TEXT} Later.')

            assert first.get('canonical_id') == second.get('canonical_id') == PARENT_ID
            assert rig.transport.calls == [Check.SHARED_CLAIM]
            assert _kept(rig, LiveKeep.CANDIDATE_KEPT) == 1
            assert _kept(rig, LiveKeep.BACKING_OFF) == 1

    @pytest.mark.asyncio
    async def test_a_decision_past_its_deadline_is_never_promoted(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            async def slow() -> None:
                rig.clock.advance(5.02)

            rig.transport.on_call = slow
            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            assert _kept(rig, LiveKeep.LATE) == 1
            assert not await rig.controller.control.faults(rig.epoch.epoch_id)

    @pytest.mark.asyncio
    @pytest.mark.defect(_OVERRUN_DEFECT)
    async def test_a_decision_that_turns_late_inside_confirm_is_never_promoted(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            async def slow_confirm() -> None:
                rig.clock.advance(15.05)  # past the deadline, inside the cancellation allowance

            rig.authority.on_confirm = slow_confirm
            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            assert _kept(rig, LiveKeep.LATE) == 1
            assert _kept(rig, LiveKeep.NOT_CONFIRMED) == 0
            assert rig.writer.status().applied == 0
            [intent] = await rig.intents(await _last_op(rig))
            assert intent.parent_id == PARENT_ID
            assert not await rig.controller.control.faults(rig.epoch.epoch_id)

    @pytest.mark.asyncio
    @pytest.mark.defect(_OVERRUN_DEFECT)
    async def test_a_confirm_cut_off_at_the_deadline_is_late(self, tmp_path, mock_config, build_memory_service):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            op = str(uuid.uuid4())
            override = await rig.writer.propose(live_request(op))
            assert override is not None
            rig.authority.on_confirm = hang_forever

            async def write_at_the_deadline(**arguments):
                rig.clock.now = override.deadline
                return await rig.standalone_write(op)(**arguments)

            assert await rig.writer.finalize_triage(override, write_at_the_deadline) is None

            status = rig.writer.status()
            assert status.kept.get(LiveKeep.LATE) == 1
            assert LiveKeep.NOT_CONFIRMED not in status.kept
            assert dict(status.refusals) == {}
            assert await rig.intents(op) == ()
            assert rig.mem0.written() == {}

    @pytest.mark.asyncio
    async def test_an_intent_the_journal_cannot_commit_reverts_to_the_amendment(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service) as rig:
            with sqlite3.connect(rig.journal.db_path) as conn:
                conn.execute(
                    "CREATE TRIGGER refuse_standalone BEFORE INSERT ON mem0_intents"
                    " WHEN NEW.metadata NOT LIKE '%parent_id%'"
                    " BEGIN SELECT RAISE(ABORT, 'refused'); END"
                )

            ack = await rig.add()

            assert ack.get('canonical_id') == PARENT_ID, ack
            [point] = rig.mem0.written().values()
            assert point['parent_id'] == PARENT_ID
            [intent] = await rig.intents(await _last_op(rig))
            assert intent.parent_id == PARENT_ID
            assert _kept(rig, LiveKeep.INTENT_NOT_DURABLE) == 1


#: Past the observer's settle grace, so a tick settles and audits what the writes journaled.
_PAST_GRACE = timedelta(minutes=11)


async def _ticked_evidence(rig, op: str) -> TrialEvidence:
    """*op*'s trial after one controller tick past the settle grace."""
    rig.controller_clock.advance(_PAST_GRACE)
    await rig.controller.run_tick()
    evidence = await rig.controller.store.trial_evidence(op)
    assert evidence is not None
    return evidence


class TestTreatedTrialsAreNeverRescored:
    @pytest.mark.asyncio
    async def test_a_full_trial_with_no_live_report_ends_without_a_verdict(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service, wire_writer=False) as rig:
            await rig.add()
            op = await _last_op(rig)

            evidence = await _ticked_evidence(rig, op)

            assert rig.transport.calls == []
            assert evidence.record.state is TrialState.SETTLED
            assert evidence.record.work is WorkState.DONE
            assert evidence.verdict is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('treated', [False, True])
    async def test_a_canary_scores_only_its_control_arm(
        self, tmp_path, mock_config, build_memory_service, treated: bool,
    ):
        async with writer_rig(
            tmp_path, mock_config, build_memory_service, phase=Phase.CANARY, wire_writer=False,
        ) as rig:
            await rig.add(content_in_arm(rig.epoch, treated=treated))
            op = await _last_op(rig)

            evidence = await _ticked_evidence(rig, op)

            assert evidence.record.state is TrialState.SETTLED
            if treated:
                assert rig.transport.calls == []
                assert evidence.verdict is None
            else:
                assert rig.transport.calls
                assert evidence.verdict is not None
