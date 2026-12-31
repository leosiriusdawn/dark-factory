"""The shadow observer under the real add_memory handler: one trial per fresh write, settled from the journal (task 14596).

Drives ``create_mcp_server`` with a real ``MemoryService``, ``WriteJournal``,
``AddMemoryReplay``, ``TriageStore`` and ``TriageObserver`` on ``tmp_path``;
only Mem0 (``_triage_observer_fixtures.py::ShadowMem0``, at the backend seam)
and the judge's provider client are doubles. PRD
``plans/write-triage-shadow-prd.md`` §1 (population: fresh executions only),
§4 (a trial settles only from the journal) and §6 (the shadow changes no ack).
"""

from __future__ import annotations

import json
import math
import types
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _sdk_client_stubs import sdk_client_double
from _triage_observer_fixtures import (
    REPLAY_WINDOW,
    T_HIGH,
    T_LOW,
    SettableClock,
    ShadowMem0,
    frozen_over,
    open_journal,
    sequential_id,
    server_error,
    shadow_store,
    store_at,
)

from fused_memory.server.add_memory_replay import AddMemoryReplay
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_observer import TriageObserver
from fused_memory.server.write_triage_judge import CANDIDATE_ID_KEY, VERDICT_KEY
from fused_memory.services.triage_evidence import (
    GapReason,
    SettleOutcome,
    TrialRecord,
    TrialState,
)
from fused_memory.services.triage_observation import (
    ObservedOutcome,
    TargetState,
)
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import WriteJournal

pytestmark = pytest.mark.medium

_PROJECT = 'dark_factory'
_AGENT = 'claude-task-14596'
_PARENT_ID = sequential_id(7)
_PARENT_TEXT = 'Rotate the signing key only after the worker queue has drained.'
#: A near-verbatim repeat of the parent: only that keeps a restate-band write `restated` (task 7155).
_RESTATEMENT = _PARENT_TEXT
_CHILD_TEXT = 'Drain the worker queue before rotating the signing key, or jobs fail mid-sign.'
_OTHER_TEXT = 'Invoices are batched hourly by the billing worker.'
_SETTLE_GRACE = timedelta(minutes=10)
#: A topic no slug folding can rescue: an enforcing service refuses it before any journal row.
_UNFOLDABLE_TOPIC = '!!!'
_RESTATED_SCORE = 0.97
_IN_BAND_SCORE = (T_HIGH + T_LOW) / 2
_JUDGE_USAGE = types.SimpleNamespace(
    input_tokens=812, output_tokens=41,
    output_tokens_details=types.SimpleNamespace(reasoning_tokens=17),
)


def _config(mock_config, *, judge_enabled: bool = False):
    triage = mock_config.write_triage
    triage.enabled = True
    triage.t_high = T_HIGH
    triage.t_low = T_LOW
    triage.min_parent_cosine = None
    triage.hoist_max_cosine_gap = None
    triage.judge_enabled = judge_enabled
    triage.judge_provider = 'openai'
    triage.judge_model = 'test-model'
    triage.judge_api_key = 'test-key'
    triage.judge_max_attempts = 3
    triage.judge_retry_base_delay_seconds = 0.0
    return mock_config


def _mem0_with_parent(score: float = _RESTATED_SCORE) -> ShadowMem0:
    mem0 = ShadowMem0()
    mem0.put(_PARENT_ID, _PARENT_TEXT, category='procedural_knowledge')
    mem0.score(_PARENT_ID, score)
    return mem0


@dataclass
class Rig:
    clock: SettableClock
    mem0: ShadowMem0
    journal: WriteJournal
    replay: AddMemoryReplay
    store: TriageStore | None
    observer: TriageObserver | None
    service: Any
    server: Any

    async def add(self, content: str = _RESTATEMENT, **arguments: Any) -> dict:
        ack = await self.server._tool_manager.call_tool('add_memory', {
            'content': content,
            'category': 'procedural_knowledge',
            'agent_id': _AGENT,
            'project_id': _PROJECT,
            **arguments,
        })
        if self.observer is not None:
            await self.observer.drained()
        return ack

    async def unsettled(self) -> tuple[TrialRecord, ...]:
        assert self.store is not None
        return await self.store.unsettled(100)


@asynccontextmanager
async def _rig(
    data_dir: Path,
    config,
    build_memory_service,
    *,
    mem0: ShadowMem0,
    clock: SettableClock,
    shadow: bool = True,
    store: TriageStore | None = None,
) -> AsyncIterator[Rig]:
    """A server over a real journal, replay and (when *shadow*) a live store and a started observer."""
    journal = await open_journal(data_dir / 'journal')
    replay = AddMemoryReplay(journal, window=REPLAY_WINDOW, deadline_seconds=math.inf, clock=clock)
    service = build_memory_service(config, mem0=mem0, write_journal=journal)
    observer = None
    if shadow:
        if store is None:
            store, _epoch = await shadow_store(data_dir / 'triage', replay_window=replay.window)
        observer = TriageObserver(
            store, parent_reader=mem0.reader(), journal=journal, scope_of=frozen_over(_PROJECT), clock=clock,
            settle_grace=_SETTLE_GRACE,
        )
        observer.start()
    server = create_mcp_server(
        service, write_journal=journal, add_memory_replay=replay, triage_observer=observer,
    )
    try:
        yield Rig(clock, mem0, journal, replay, store, observer, service, server)
    finally:
        if observer is not None:
            await observer.aclose()
        if store is not None:
            await store.close()
        await journal.close()


def _now_clock() -> SettableClock:
    """A clock at the real present, so journal rows (stamped on the wall clock) and the observer's grace agree."""
    return SettableClock(datetime.now(UTC).replace(microsecond=0))


class TestTheShadowSeesEachFreshWriteOnce:
    @pytest.mark.asyncio
    async def test_shadow_replay_once(self, tmp_path, mock_config, build_memory_service):
        clock = _now_clock()
        async with _rig(
            tmp_path, _config(mock_config), build_memory_service,
            mem0=_mem0_with_parent(), clock=clock,
        ) as rig:
            first = await rig.add()
            [trial] = await rig.unsettled()
            retry = await rig.add()

            assert first.get('canonical_id') == _PARENT_ID, first
            assert retry['write_outcome'] == 'replayed'
            assert rig.observer is not None and rig.store is not None
            assert rig.observer.status().attempts == 1
            assert await rig.unsettled() == (trial,)

            settled = await rig.observer.settle_offered(100)

            assert settled == {SettleOutcome.SETTLED: 1}
            evidence = await rig.store.trial_evidence(trial.write_op_id)
            assert evidence is not None and evidence.measures is not None
            assert evidence.record.state is TrialState.SETTLED
            assert evidence.record.stored_id == first['memory_ids'][0]
            assert evidence.record.linked_parent_id == _PARENT_ID
            assert evidence.record.parent_id == _PARENT_ID
            assert evidence.measures.outcome is ObservedOutcome.RESTATED
            assert evidence.measures.canonical_id == _PARENT_ID
            assert evidence.measures.similarity == pytest.approx(_RESTATED_SCORE)
            assert evidence.measures.target_state is TargetState.READ
            assert evidence.measures.judge.judge_called is False

            clock.advance(REPLAY_WINDOW + timedelta(seconds=1))
            later = await rig.add()

            assert 'write_outcome' not in later
            [renewed] = await rig.unsettled()
            assert renewed.key.write_key == trial.key.write_key
            assert renewed.key.lifetime == 2
            assert renewed.write_op_id != trial.write_op_id

    @pytest.mark.asyncio
    async def test_a_judged_write_keeps_every_judge_attempt(
        self, tmp_path, mock_config, build_memory_service,
    ):
        client = sdk_client_double()
        client.responses.create = AsyncMock(side_effect=[
            server_error(),
            types.SimpleNamespace(
                output_text=json.dumps({VERDICT_KEY: 'amends', CANDIDATE_ID_KEY: _PARENT_ID}),
                usage=_JUDGE_USAGE, status='completed', incomplete_details=None,
            ),
        ])
        async with _rig(
            tmp_path, _config(mock_config, judge_enabled=True), build_memory_service,
            mem0=_mem0_with_parent(_IN_BAND_SCORE), clock=_now_clock(),
        ) as rig:
            with patch('openai.AsyncOpenAI', return_value=client):
                ack = await rig.add(_CHILD_TEXT)
            [trial] = await rig.unsettled()
            assert rig.observer is not None and rig.store is not None
            await rig.observer.settle_offered(100)

            assert ack.get('canonical_id') == _PARENT_ID, ack
            evidence = await rig.store.trial_evidence(trial.write_op_id)
            assert evidence is not None and evidence.measures is not None
            assert evidence.record.state is TrialState.SETTLED
            assert evidence.measures.outcome is ObservedOutcome.AMENDED
            judge = evidence.measures.judge
            assert judge.judge_called is True
            assert [attempt.failure for attempt in judge.attempts] == ['InternalServerError', None]
            answered = judge.attempts[1]
            assert (answered.input_tokens, answered.output_tokens, answered.reasoning_tokens) == (
                812, 41, 17,
            )


class TestATrialSettlesOnlyFromTheJournal:
    @pytest.mark.asyncio
    async def test_a_write_retried_through_a_restart_settles_with_its_landed_id(
        self, tmp_path, mock_config, build_memory_service,
    ):
        config = _config(mock_config)
        mem0 = _mem0_with_parent()
        mem0.fail_adds = 1
        clock = _now_clock()
        async with _rig(tmp_path, config, build_memory_service, mem0=mem0, clock=clock) as rig:
            ack = await rig.add()
            [trial] = await rig.unsettled()
            assert rig.observer is not None
            pending = await rig.observer.settle_offered(100)

        assert 'mem0' in ack.get('stores_pending_retry', []), ack
        assert pending == {SettleOutcome.STILL_PENDING: 1}

        reopened = store_at(tmp_path / 'triage', replay_window=REPLAY_WINDOW)
        await reopened.open()
        async with _rig(
            tmp_path, config, build_memory_service, mem0=mem0, clock=clock, store=reopened,
        ) as rig:
            assert rig.observer is not None
            retried = await rig.service.retry_due_mem0_intents(
                now=datetime.now(UTC) + timedelta(days=1),
            )
            settled = await rig.observer.settle_offered(100)
            again = await rig.observer.settle_offered(100)
            clock.advance(_SETTLE_GRACE + timedelta(minutes=1))
            audit = await rig.observer.audit_journal(100)

            assert retried.landed == 1
            assert settled == {SettleOutcome.SETTLED: 1}
            assert again == {}
            evidence = await reopened.trial_evidence(trial.write_op_id)
            assert evidence is not None
            [landed_id] = [i for i in mem0.points if i != _PARENT_ID]
            assert evidence.record.stored_id == landed_id
            assert evidence.record.linked_parent_id == _PARENT_ID
            assert audit.scanned == 1
            assert audit.gaps == {}
            assert audit.settled == {SettleOutcome.ALREADY_TERMINAL: 1}
            gaps = await reopened.gap_counts(trial.epoch_id)
            assert gaps.get(GapReason.MISSING_OFFER, 0) == 0

    @pytest.mark.asyncio
    async def test_a_service_level_rejection_settles_failed(
        self, tmp_path, mock_config, build_memory_service,
    ):
        config = _config(mock_config)
        config.memory_metadata.enforce = True
        clock = _now_clock()
        async with _rig(
            tmp_path, config, build_memory_service, mem0=ShadowMem0(), clock=clock,
        ) as rig:
            ack = await rig.add(metadata={'topic': _UNFOLDABLE_TOPIC})
            [trial] = await rig.unsettled()
            assert rig.observer is not None and rig.store is not None
            clock.advance(_SETTLE_GRACE + timedelta(minutes=1))
            settled = await rig.observer.settle_offered(100)

            assert ack.get('error_type') == 'MemoryMetadataValidationError', ack
            assert settled == {SettleOutcome.FAILED: 1}
            evidence = await rig.store.trial_evidence(trial.write_op_id)
            assert evidence is not None
            assert evidence.record.state is TrialState.FAILED
            assert evidence.record.stored_id is None


class TestTheShadowChangesNoAck:
    @pytest.mark.asyncio
    async def test_disabled_and_shadow_acks_are_byte_identical(
        self, tmp_path, mock_config, build_memory_service,
    ):
        config = _config(mock_config)
        start = datetime.now(UTC).replace(microsecond=0)

        async def acks(data_dir: Path, *, shadow: bool) -> list[dict]:
            async with _rig(
                data_dir, config, build_memory_service,
                mem0=_mem0_with_parent(), clock=SettableClock(start), shadow=shadow,
            ) as rig:
                written = [
                    await rig.add(),
                    await rig.add(),
                    await rig.add(_OTHER_TEXT),
                    await rig.add(_OTHER_TEXT, category='observations_and_summaries'),
                ]
                if shadow:
                    # Three fresh writes reached the shadow; the replayed retry did not.
                    assert rig.observer is not None
                    assert rig.observer.status().attempts == 3
                    assert len(await rig.unsettled()) == 3
                return written

        disabled = await acks(tmp_path / 'disabled', shadow=False)
        shadowed = await acks(tmp_path / 'shadow', shadow=True)

        assert disabled[0].get('canonical_id') == _PARENT_ID, disabled[0]
        assert json.dumps(shadowed, sort_keys=True) == json.dumps(disabled, sort_keys=True)

    @pytest.mark.asyncio
    async def test_a_capture_that_cannot_be_built_never_fails_the_write(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with _rig(
            tmp_path, _config(mock_config), build_memory_service,
            mem0=_mem0_with_parent(), clock=_now_clock(),
        ) as rig:
            with patch(
                'fused_memory.server.tools.settings_digest', side_effect=RuntimeError('bad config'),
            ):
                ack = await rig.add()

            assert ack.get('canonical_id') == _PARENT_ID, ack
            assert ack['memory_ids'] and ack['memory_ids'][0] in rig.mem0.points
            assert rig.observer is not None
            assert rig.observer.status().attempts == 0
            assert await rig.unsettled() == ()
