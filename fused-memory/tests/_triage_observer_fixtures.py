"""Shared builders for the write-triage observer suites: a live store, a real journal, a parent reader and captures.

Used by ``tests/test_triage_observer.py`` and ``tests/test_triage_replay.py``.
Everything here is real on-disk state over a caller's ``tmp_path`` except the
parent reader, a double keyed by memory id.
"""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fused_memory.server.triage_candidate import CallerControl, TargetRecord
from fused_memory.server.triage_observer import TriageCapture
from fused_memory.server.write_triage import OUTCOME_AMENDED, OUTCOME_STORED, BandDecision
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.triage_observation import (
    NO_JUDGE_CALL,
    JudgeMeasurement,
)
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import WriteJournal

REPLAY_WINDOW = timedelta(hours=1)
T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
POLICY = hashlib.sha256(b'write-triage policy v1').hexdigest()
SETTINGS_DIGEST = hashlib.sha256(b'write-triage settings').hexdigest()
JUDGE_MODEL = 'gpt-judge-test'
PROJECT = 'dark_factory'

#: Note texts that must never reach a log line or a measures row.
CHILD_TEXT = 'zebra-quill observer child note body'
PARENT_TEXT = 'ochre-lantern observer parent note body'

T_HIGH, T_LOW = 0.92, 0.70


class SettableClock:
    """A wall clock the test moves by hand."""

    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def store_at(data_dir: Path, **kwargs) -> TriageStore:
    kwargs.setdefault('replay_window', REPLAY_WINDOW)
    return TriageStore.in_data_dir(data_dir, **kwargs)


async def shadow_store(data_dir: Path, **kwargs) -> tuple[TriageStore, EpochState]:
    """A real store, opened, armed and moved BASELINE -> SHADOW, with its live epoch."""
    store = store_at(data_dir, **kwargs)
    await store.open()
    armed = await store.arm_epoch(ArmRequest(
        release_id='rel-observer', policy_digest=POLICY, expected_prior_epoch=None,
        at=T0 - timedelta(hours=2),
    ))
    assert armed.applied and armed.state is not None, armed.refusal
    moved = await store.transition(TransitionRequest(
        epoch_id=armed.state.epoch_id, expected_version=armed.state.version,
        target=Phase.SHADOW, cause=TransitionCause.PROMOTED, at=T0 - timedelta(hours=1),
    ))
    assert moved.applied and moved.state is not None, moved.refusal
    return store, moved.state


async def open_journal(data_dir: Path) -> WriteJournal:
    journal = WriteJournal(data_dir)
    await journal.initialize()
    return journal


#: A reader answer that never arrives, to exercise the read deadline.
HANG = object()


@dataclass
class ParentReader:
    """``parent_reader(project_id, memory_id)`` double: a record, ``None``, an exception, or :data:`HANG`."""

    answers: Mapping[str, object] = field(default_factory=dict)
    calls: list[tuple[str, str]] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, project_id: str, memory_id: str) -> TargetRecord | None:
        self.calls.append((project_id, memory_id))
        self.entered.set()
        answer = self.answers.get(memory_id)
        if answer is HANG:
            await asyncio.Event().wait()
        if isinstance(answer, BaseException):
            raise answer
        assert answer is None or isinstance(answer, TargetRecord)
        return answer


def parent_record(memory_id: str, text: str = PARENT_TEXT, parent_id: str | None = None) -> TargetRecord:
    return TargetRecord(memory_id=memory_id, text=text, parent_id=parent_id)


def stored_decision() -> BandDecision:
    return BandDecision(OUTCOME_STORED, None, 0.55, T_HIGH, T_LOW)


def attach_decision(
    canonical_id: str = 'mem-parent', source_id: str | None = None, outcome: str = OUTCOME_AMENDED,
) -> BandDecision:
    """A judged attach; a *source_id* other than *canonical_id* is a hoist."""
    return BandDecision(
        outcome, canonical_id, 0.81, T_HIGH, T_LOW,
        judged_candidate_id=canonical_id if source_id is None else source_id,
    )


def capture(
    write_key: str = 'wk-1',
    *,
    decision: BandDecision | None = None,
    content: str = CHILD_TEXT,
    caller_controls: frozenset[CallerControl] = frozenset(),
    judge: JudgeMeasurement = NO_JUDGE_CALL,
    category: str = 'procedural_knowledge',
    agent_id: str | None = 'claude-test',
    project_id: str = PROJECT,
) -> TriageCapture:
    return TriageCapture(
        write_key=write_key,
        project_id=project_id,
        agent_id=agent_id,
        category=category,
        content=content,
        decision=stored_decision() if decision is None else decision,
        caller_controls=caller_controls,
        judge=judge,
        settings_digest=SETTINGS_DIGEST,
        judge_model=JUDGE_MODEL,
    )
