"""Which groups the durable queue is deferring because another process holds
their identity hold, since when, and their one alarm (PRD γ of
plans/fm-cross-process-identity-exclusion-prd.md)."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fused_memory.backends.identity_holds import Holder

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ForeignHoldGate:
    """How the queue asks whether another process holds a group, and how long it waits.

    *claim_gate* answers without waiting; *holder_of* does sync /proc reads,
    so it is only ever run off the loop.
    """

    claim_gate: Callable[[str], bool]
    holder_of: Callable[[str], Holder | None]
    poll_seconds: float
    alarm_after_seconds: float

    def __post_init__(self) -> None:
        for field_name in ('poll_seconds', 'alarm_after_seconds'):
            value = getattr(self, field_name)
            if not value > 0:
                raise ValueError(
                    f'ForeignHoldGate.{field_name} must be a positive number of seconds, '
                    f'got {value!r}'
                )


@dataclass
class _Deferral:
    since: float
    holder: Holder | None = None
    start_logged: bool = False
    ended_at: float | None = None
    alarmed: bool = False


class _Events:
    """Writes this module's ``'<event>: <sorted JSON>'`` records: the one home of that format."""

    def __init__(self, sink: logging.Logger) -> None:
        self._sink = sink

    def info(self, event: str, fields: dict[str, object]) -> None:
        self._write(logging.INFO, event, fields)

    def warning(self, event: str, fields: dict[str, object]) -> None:
        self._write(logging.WARNING, event, fields)

    def _write(self, level: int, event: str, fields: dict[str, object]) -> None:
        self._sink.log(level, '%s: %s', event, json.dumps(fields, sort_keys=True))


_events = _Events(logger)


def _holder_fields(holder: Holder | None) -> dict[str, object]:
    return {
        'holder_pid': None if holder is None else holder.pid,
        'holder_state': None if holder is None else holder.state,
    }


def _iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=UTC).isoformat()


class ForeignHoldDeferrals:
    """The open deferral of each group whose due write waits on another process's hold.

    The queue asks :meth:`claim_blocked` before claiming a due row and calls
    :meth:`held` each poll it skips.  Once it has processed a claimed write it
    calls :meth:`deferred_at_lock` if the write lost the race at the identity
    lock, which continues an open deferral and opens none, and
    :meth:`released` otherwise, which ends it.  So a probe that lands in a gap
    between two holds neither ends the deferral nor resets its alarm age.
    Each deferral logs one start, one end and at most one alarm.  A gate that
    raises or answers a non-bool fails open with a WARNING: the identity lock
    remains the correctness guard, the gate only keeps a slot free.  State is
    in memory only; after a restart the first due claim finds a live hold again.
    """

    def __init__(self, gate: ForeignHoldGate | None, *, clock: Callable[[], float]) -> None:
        self._gate = gate
        self._clock = clock
        self._open: dict[str, _Deferral] = {}

    @property
    def poll_seconds(self) -> float:
        return self._require_gate().poll_seconds

    def claim_blocked(self, group_id: str) -> bool:
        if self._gate is None:
            return False
        try:
            answer = self._gate.claim_gate(group_id)
        except Exception as exc:
            self._gate_failed(group_id, f'{type(exc).__name__}: {exc}')
            return False
        if not isinstance(answer, bool):
            self._gate_failed(group_id, f'the claim gate answered a non-bool: {answer!r}')
            return False
        return answer

    async def held(self, group_id: str) -> None:
        deferral = self._open.get(group_id)
        if deferral is None:
            await self._start(group_id)
        else:
            await self._alarm_if_overdue(group_id, deferral)

    async def deferred_at_lock(self, group_id: str) -> None:
        deferral = self._open.get(group_id)
        if deferral is not None:
            await self._alarm_if_overdue(group_id, deferral)

    def released(self, group_id: str) -> None:
        deferral = self._open.pop(group_id, None)
        if deferral is None:
            return
        deferral.ended_at = self._clock()
        if deferral.start_logged:
            self._log_ended(group_id, deferral, deferral.ended_at)

    async def view(self, group_id: str) -> dict[str, object] | None:
        deferral = self._open.get(group_id)
        if deferral is None:
            return None
        holder = _holder_fields(await self._read_holder(group_id))
        return {
            'pid': holder['holder_pid'],
            'state': holder['holder_state'],
            'since': _iso(deferral.since),
        }

    async def views(self) -> dict[str, dict[str, object]]:
        group_ids = sorted(self._open)
        views = await asyncio.gather(*(self.view(group_id) for group_id in group_ids))
        return {
            group_id: view
            for group_id, view in zip(group_ids, views, strict=True)
            if view is not None
        }

    def _require_gate(self) -> ForeignHoldGate:
        if self._gate is None:
            raise RuntimeError(
                'no foreign-hold gate: claim_blocked never answers True, so nothing is deferred'
            )
        return self._gate

    @property
    def _alarm_after_seconds(self) -> float:
        return self._require_gate().alarm_after_seconds

    def _age(self, deferral: _Deferral) -> float:
        return self._clock() - deferral.since

    async def _start(self, group_id: str) -> None:
        deferral = _Deferral(since=self._clock())
        self._open[group_id] = deferral
        deferral.holder = await self._read_holder(group_id)
        _events.info('queue_foreign_hold_deferral_started', {
            'group': group_id, **_holder_fields(deferral.holder), 'since': _iso(deferral.since),
        })
        deferral.start_logged = True
        if deferral.ended_at is not None:
            self._log_ended(group_id, deferral, deferral.ended_at)

    async def _alarm_if_overdue(self, group_id: str, deferral: _Deferral) -> None:
        if not deferral.alarmed and self._age(deferral) > self._alarm_after_seconds:
            await self._alarm(group_id, deferral)

    async def _alarm(self, group_id: str, deferral: _Deferral) -> None:
        deferral.alarmed = True
        deferred_s = self._age(deferral)
        holder = await self._read_holder(group_id)
        _events.warning('queue_foreign_hold_alarm', {
            'group': group_id,
            **_holder_fields(holder),
            'deferred_s': deferred_s,
            'alarm_after_s': self._alarm_after_seconds,
        })

    def _log_ended(self, group_id: str, deferral: _Deferral, ended_at: float) -> None:
        _events.info('queue_foreign_hold_deferral_ended', {
            'group': group_id,
            **_holder_fields(deferral.holder),
            'deferred_s': ended_at - deferral.since,
        })

    async def _read_holder(self, group_id: str) -> Holder | None:
        try:
            return await asyncio.to_thread(self._require_gate().holder_of, group_id)
        except Exception as exc:
            _events.warning('queue_foreign_hold_holder_unread', {
                'group': group_id, 'error': f'{type(exc).__name__}: {exc}',
            })
            return None

    def _gate_failed(self, group_id: str, error: str) -> None:
        _events.warning('queue_foreign_hold_gate_failed', {'group': group_id, 'error': error})
