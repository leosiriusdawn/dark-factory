"""Builders shared by the resource report's tests: project roots, memory holds, consumer
collections, verify runs and agent attempts.

A hold is the event the orchestrator's admission gate writes, its sample an
``asdict`` of a real ``shared.psi.PsiSample``. A collection is written as the
sampler writes it: one row per consumer figure under ``sampler.metrics``'
spec, the consumer encoded by ``sampler.consumers``, into a store built from
``sampler.store.SCHEMA``. So no metric or consumer name is spelled here.

A verify run is written by the dispatcher's own producer,
``orchestrator.command_resources_event.emit_command_resources``, over an
``EventStore``; an agent attempt by ``shared.cost_store.CostStore.save_invocation``.
``EventStore`` stamps each row with the wall clock, so a window test takes
``datetime.now(UTC)`` between two writes and passes it as ``--since``; it never
asserts on the wall-clock time itself.

``holds_argv`` and ``costs_argv`` build each subcommand's command line.
"""
from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Collection, Iterable, Mapping
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import _checkout as _checkout
from orchestrator.command_resources_event import emit_command_resources
from orchestrator.event_store import EventStore
from orchestrator.verify_command_resources import Capture, CommandResources
from sampler.consumers import Consumer, Figure, encode_consumer
from sampler.host_memory import ReclaimThreadKind
from sampler.metrics import FIGURE_METRICS, RECLAIM_METRICS, MetricSpec
from sampler.store import SCHEMA
from shared.cgroup_placement import AttemptResources
from shared.cost_store import CostStore
from shared.project_layout import runs_db
from shared.psi import PsiSample


def _readability(spec: MetricSpec) -> MetricSpec:
    if spec.readability is None:
        raise AssertionError(f'{spec.name} declares no readability metric')
    return spec.readability


READ_OK = _readability(FIGURE_METRICS[Figure.ANON].spec)

_INSERT = (
    'INSERT INTO samples (ts, metric, value, window_mean, window_max, leaf)'
    ' VALUES (?, ?, ?, NULL, NULL, ?)'
)


HOLD_SAMPLE = PsiSample(cpu_some10=57.34, mem_some10=9.57, mem_full10=3.7, io_some10=10.25, read_ok=True)
"""The PSI sample every fixture hold carries, its own cgroup aside."""


def memory_hold(
    at: datetime, own_cgroup: str, *, arm: str = 'mem_full_avg10', task_id: str = '5653'
) -> dict[str, Any]:
    """A ``dispatch_deferred`` event for ``make_runs_db``, deferred by *arm* at *at*."""
    sample = replace(HOLD_SAMPLE, own_cgroup=own_cgroup, own_read_ok=bool(own_cgroup))
    return {
        'timestamp': at.isoformat(),
        'event_type': 'dispatch_deferred',
        'task_id': task_id,
        'data': {'metric': arm, 'in_flight': 30, 'floor': 3, 'sample': asdict(sample)},
    }


def _root_args(roots: Iterable[Path]) -> tuple[str, ...]:
    return tuple(arg for root in roots for arg in ('--project-root', str(root)))


def holds_argv(store: Path, *roots: Path, extra: tuple[str, ...] = ()) -> tuple[str, ...]:
    """``holds`` over *roots* against the samples *store*, then *extra*."""
    return ('holds', *_root_args(roots), '--samples-db', str(store), *extra)


def costs_argv(*roots: Path, extra: tuple[str, ...] = ()) -> tuple[str, ...]:
    """``costs`` over *roots*, then *extra*."""
    return ('costs', *_root_args(roots), *extra)


def project_root(tmp_path: Path, name: str) -> Path:
    """``<tmp_path>/<name>``, with the directory its runs.db lives in already made."""
    root = tmp_path / name
    runs_db(root).parent.mkdir(parents=True)
    return root


def samples_db(path: Path) -> Path:
    """An empty load-samples store at *path*, with the sampler's own schema."""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()
    return path


def write_collection(
    db: Path,
    ts: int,
    consumers: Mapping[Consumer, Mapping[Figure, float]],
    *,
    unreadable: Collection[Consumer] = frozenset(),
    reclaim: Mapping[ReclaimThreadKind, float] | None = None,
    after_gap: bool = False,
) -> None:
    """One consumer collection at *ts*; stall figures are given in seconds, as stored.

    Every consumer named, in *consumers* or *unreadable*, gets a readability
    row: 0 when it is in *unreadable*, else 1. Each *reclaim* thread kind's CPU
    increment (µs) is a host-level row. *after_gap* writes the collection as
    the sampler writes the one after a gap, its first included: every
    consumer flagged unreadable (D3); give it gauges only.
    """
    rows: list[tuple[int, str, float, str | None]] = []
    named = {*consumers, *unreadable}
    flagged = named if after_gap else unreadable

    def add(spec: MetricSpec, value: float, leaf: str | None) -> None:
        rows.append((ts, spec.name, float(value), leaf))

    for consumer in named:
        add(READ_OK, 0 if consumer in flagged else 1, encode_consumer(consumer))
    for consumer, figures in consumers.items():
        for figure, value in figures.items():
            add(FIGURE_METRICS[figure].spec, value, encode_consumer(consumer))
    for kind, usec in (reclaim or {}).items():
        add(RECLAIM_METRICS[kind], usec, None)
    conn = sqlite3.connect(db)
    try:
        conn.execute('PRAGMA synchronous = OFF')  # a throwaway fixture store needs no fsync
        conn.executemany(_INSERT, rows)
        conn.commit()
    finally:
        conn.close()


_GiB = 2**30


def verify_record(**overrides: Any) -> CommandResources:
    """A task/test verify command's C4 record, captured at exit; *overrides* replace any field."""
    fields: dict[str, Any] = {
        'capture': Capture.EXIT,
        'capture_reason': 'read at exit',
        'cpu_usec': 90_000_000,
        'memory_peak_bytes': 3 * _GiB,
        'host': 'leo-MS-7C35',
        'project': 'dark_factory',
        'role': 'task',
        'leg': 'test',
    }
    return CommandResources(**{**fields, **overrides})


def write_verify_runs(
    root: Path, records: Iterable[CommandResources], *, runner: str = 'local', task_id: str = '5653'
) -> None:
    """One event per record in *root*'s runs.db, written as the dispatcher writes them."""
    emit_command_resources(EventStore(runs_db(root), 'run-1'), records, runner=runner, task_id=task_id)


@dataclass(frozen=True)
class AgentAttempt:
    """One attempt of one agent call; ``resources`` None is an attempt no placement read."""

    role: str
    model: str
    completed_at: datetime
    resources: AttemptResources | None
    invocation_id: str | None = None
    attempt: int = 1
    returned: bool = True


async def _save_attempts(db: Path, attempts: tuple[AgentAttempt, ...]) -> None:
    store = CostStore(db)
    await store.open()
    try:
        for attempt in attempts:
            await store.save_invocation(
                run_id='run-1', task_id='5653', project_id='dark_factory', account_name='max-a',
                model=attempt.model, role=attempt.role, cost_usd=0.25,
                input_tokens=None, output_tokens=None, cache_read_tokens=None, cache_create_tokens=None,
                duration_ms=60_000, capped=False,
                started_at=(attempt.completed_at - timedelta(minutes=1)).isoformat(),
                completed_at=attempt.completed_at.isoformat(),
                invocation_id=attempt.invocation_id, attempt=attempt.attempt,
                returned=attempt.returned, resources=attempt.resources,
            )
    finally:
        await store.close()


def write_agent_attempts(root: Path, attempts: Iterable[AgentAttempt]) -> None:
    """Each of *attempts* as one ``invocations`` row in *root*'s runs.db, through the real store."""
    asyncio.run(_save_attempts(runs_db(root), tuple(attempts)))
