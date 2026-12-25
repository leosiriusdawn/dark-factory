#!/usr/bin/env python3
"""Measure where the dispatch scorer ranks a high, deep, long-waiting chain head.

The κ signal of plans/scheduler-dispatch-scoring-and-lock-layer-prd.md: a
3534-class chain head (tier high, transitive dependent count D >= 9, waiting
>= 48h) ranks inside ``max_concurrent_tasks``. The population is scored
through the real ``Scheduler._score_candidates`` over a ``TickContext`` with no
overrides, so each tier is the task's own priority and no pin or boost
applies; the head is the highest-D candidate matching the predicate, ties to
the better rank. One JSON report goes to stdout.

Two populations. ``live`` is the ready candidates of the task store: pending,
with the scheduler's own ``deps_verdict`` satisfied. ``fixture`` is every
pending task of β's committed candidate dump, a superset of the ready set, so
a rank among it can only be worse. ``auto``, the default, measures live and
measures the fixture instead when live is unmeasurable (the store is
unreadable, the population is unarmed, or no candidate qualifies); the
report's ``live_unmeasurable`` says why. ``live`` and ``fixture`` never fall
back.

Exit 0 when the head ranks inside the window, 1 when it ranks outside, and
3 (``tasks_db_schema.EXIT_UNREADABLE``) with the reason on stderr and nothing
on stdout when nothing is measurable. Strictly read-only.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

import _checkout as _checkout
from dump_scheduler_candidate_fixture import (
    EmptyPopulation,
    candidate_as_task,
    fixture_from_tasks,
    read_tag,
    resolve_db_path,
)
from orchestrator.anchor_coverage_gate import AnchorCoverageGate
from orchestrator.config import ConfigRequiredError, OrchestratorConfig, load_config
from orchestrator.dependency_verdict import deps_verdict
from orchestrator.pending_age import AnchorReading, read_pending_age
from orchestrator.scheduler import Scheduler, TickContext
from shared.tasks_db_readonly import TaskDbUnreadable, connect_ro
from tasks_db_schema import EXIT_UNREADABLE, MainCheckoutUnresolved

CHAIN_HEAD_TIER = 'high'
CHAIN_HEAD_MIN_TRANSITIVE_COUNT = 9
CHAIN_HEAD_MIN_WAIT_SECS = 48 * 3600.0
EXIT_INSIDE_WINDOW = 0
EXIT_OUTSIDE_WINDOW = 1
FIXTURE_DIR = _checkout.ROOT / 'orchestrator' / 'tests' / 'fixtures' / 'scheduler_candidates'
DEFAULT_CONFIG = _checkout.ROOT / 'dark-factory-orchestrator.yaml'


class Source(StrEnum):
    """Where a measured population came from."""

    LIVE = 'live'
    FIXTURE = 'fixture'


class RequestedSource(StrEnum):
    """What ``--source`` asks for: one source, or ``AUTO``, live falling back to the fixture."""

    AUTO = 'auto'
    LIVE = 'live'
    FIXTURE = 'fixture'


class PopulationKind(StrEnum):
    READY_CANDIDATES = 'ready_candidates'
    ALL_PENDING = 'all_pending'


class Unmeasurable(StrEnum):
    STORE_UNREADABLE = 'store_unreadable'
    FIXTURE_UNREADABLE = 'fixture_unreadable'
    UNARMED = 'unarmed'
    NO_QUALIFYING_CANDIDATE = 'no_qualifying_candidate'


class NotMeasurable(Exception):
    """Nothing can be ranked from this population: *reason* says which way, *detail* names the cause."""

    def __init__(self, reason: Unmeasurable, detail: str) -> None:
        super().__init__(f'{reason}: {detail}')
        self.reason = reason


@dataclass(frozen=True)
class Population:
    """Candidates in the dump's fixture format, and the instant they are scored at."""

    source: Source
    origin: str
    scored_at: datetime
    kind: PopulationKind
    candidates: tuple[dict, ...]


@dataclass(frozen=True)
class ChainHead:
    id: str
    tier: str
    transitive_count: int
    wait_hours: float
    score: float
    rank: int


@dataclass(frozen=True)
class Report:
    source: Source
    origin: str
    live_unmeasurable: Unmeasurable | None
    scored_at: str
    population: PopulationKind
    candidates: int
    with_anchor: int
    window: int
    pins_and_boosts_applied: bool
    chain_head: ChainHead
    inside_window: bool


def newest_fixture() -> Path:
    """The last dump by name: the rule orchestrator/tests/_scheduler_candidate_fixture.py::load_candidate_fixture also applies."""
    dumps = sorted(FIXTURE_DIR.glob('*.json'))
    if not dumps:
        raise NotMeasurable(Unmeasurable.FIXTURE_UNREADABLE, f'no committed candidate fixture under {FIXTURE_DIR}')
    return dumps[-1]


def load_fixture(path: Path | None) -> Population:
    """Every pending task of a committed dump, scored at its capture time."""
    path = newest_fixture() if path is None else path
    try:
        fixture = json.loads(path.read_text())
        scored_at = datetime.fromisoformat(fixture['provenance']['captured_at'])
        candidates = tuple(fixture['candidates'])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise NotMeasurable(Unmeasurable.FIXTURE_UNREADABLE, f'{path}: unreadable candidate fixture: {exc}') from exc
    return Population(Source.FIXTURE, str(path.resolve()), scored_at, PopulationKind.ALL_PENDING, candidates)


def _read_live_tag(db_path: Path, tag: str) -> list[dict]:
    """Every task of *tag* in the store, or STORE_UNREADABLE when it cannot be opened or queried."""
    try:
        conn = connect_ro(db_path)
    except TaskDbUnreadable as exc:
        raise NotMeasurable(Unmeasurable.STORE_UNREADABLE, str(exc)) from exc
    except sqlite3.Error as exc:
        raise NotMeasurable(Unmeasurable.STORE_UNREADABLE, f'{db_path}: {exc}') from exc
    try:
        return read_tag(conn, tag)
    except sqlite3.Error as exc:
        raise NotMeasurable(Unmeasurable.STORE_UNREADABLE, f'{db_path}: {exc}') from exc
    finally:
        conn.close()


def load_live(db_path: Path, tag: str) -> Population:
    """The ready pending tasks of *tag*: those the scheduler's own dependency predicate passes."""
    tasks = _read_live_tag(db_path, tag)
    try:
        fixture = fixture_from_tasks(tasks, db_path, tag)
    except EmptyPopulation as exc:
        raise NotMeasurable(Unmeasurable.NO_QUALIFYING_CANDIDATE, str(exc)) from exc
    status_map = {t['id']: t['status'] for t in tasks}
    ready = {t['id'] for t in tasks if t['status'] == 'pending' and deps_verdict(t, status_map).satisfied}
    candidates = tuple(c for c in fixture['candidates'] if c['id'] in ready)
    return Population(
        Source.LIVE, str(db_path.resolve()), datetime.now(UTC), PopulationKind.READY_CANDIDATES, candidates,
    )


def _ranked(tasks: list[dict], transitive_counts: dict[str, int], config: OrchestratorConfig,
            scored_at: datetime) -> list[tuple[float, str, dict, str]]:
    """The tick's own order: ``(score, task_id, task, tier)``, best first, with no pin or boost."""
    scheduler = Scheduler(config, wall_time_source=lambda: scored_at)
    try:
        return scheduler._score_candidates(TickContext(
            tasks=tasks,
            status_map={t['id']: 'pending' for t in tasks},
            tasks_by_id={t['id']: t for t in tasks},
            max_id=max(int(t['id']) for t in tasks),
            transitive_counts=transitive_counts,
            candidates=tasks,
        ))
    finally:
        asyncio.run(scheduler.aclose())


def _chain_head(ranked: list[tuple[float, str, dict, str]], transitive_counts: dict[str, int],
                readings: dict[str, AnchorReading]) -> ChainHead:
    """The highest-D candidate matching the chain-head predicate; ties go to the better rank."""
    matching = [
        (rank, score, tid, tier)
        for rank, (score, tid, _task, tier) in enumerate(ranked, start=1)
        if tier == CHAIN_HEAD_TIER
        and transitive_counts[tid] >= CHAIN_HEAD_MIN_TRANSITIVE_COUNT
        and readings[tid].covered and readings[tid].age_secs >= CHAIN_HEAD_MIN_WAIT_SECS
    ]
    if not matching:
        raise NotMeasurable(
            Unmeasurable.NO_QUALIFYING_CANDIDATE,
            f'no candidate is {CHAIN_HEAD_TIER} with D >= {CHAIN_HEAD_MIN_TRANSITIVE_COUNT} '
            f'waiting >= {CHAIN_HEAD_MIN_WAIT_SECS / 3600:.0f}h',
        )
    rank, score, tid, tier = max(matching, key=lambda entry: transitive_counts[entry[2]])
    return ChainHead(
        id=tid, tier=tier, transitive_count=transitive_counts[tid],
        wait_hours=readings[tid].age_secs / 3600, score=score, rank=rank,
    )


def measure(population: Population, config: OrchestratorConfig) -> Report:
    """Rank *population* as an armed tick would; an unarmed or empty one is not measurable."""
    if not population.candidates:
        raise NotMeasurable(Unmeasurable.NO_QUALIFYING_CANDIDATE, f'{population.origin}: no candidates to rank')
    tasks = [candidate_as_task(c) for c in population.candidates]
    readings = {t['id']: read_pending_age(t, population.scored_at) for t in tasks}
    verdict = AnchorCoverageGate().observe(
        list(readings), list(readings.values()),
        threshold=config.scoring.new_scoring_min_anchor_coverage,
    )
    if not verdict.armed:
        raise NotMeasurable(
            Unmeasurable.UNARMED,
            f'{population.origin}: too few candidates carry pending_since for the scorer to arm',
        )
    transitive_counts = {c['id']: c['transitive_count'] for c in population.candidates}
    head = _chain_head(_ranked(tasks, transitive_counts, config, population.scored_at), transitive_counts, readings)
    window = config.max_concurrent_tasks
    return Report(
        source=population.source,
        origin=population.origin,
        live_unmeasurable=None,
        scored_at=population.scored_at.isoformat(),
        population=population.kind,
        candidates=len(tasks),
        with_anchor=sum(r.covered for r in readings.values()),
        window=window,
        pins_and_boosts_applied=False,
        chain_head=head,
        inside_window=head.rank <= window,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Rank a high, deep, long-waiting chain head against max_concurrent_tasks (read-only).'
    )
    parser.add_argument('--source', type=RequestedSource, choices=list(RequestedSource), default=RequestedSource.AUTO,
                        help='where the population comes from; auto measures live and falls back to the fixture '
                             'when live is unmeasurable (default: auto)')
    where = parser.add_mutually_exclusive_group()
    where.add_argument('--db', help='the live store to read; default: the one for this checkout')
    where.add_argument('--project-root', help='a project root, whose .taskmaster/tasks/tasks.db is read')
    parser.add_argument('--tag', default='master', help='the task tag to read (default: master)')
    parser.add_argument('--fixture', type=Path,
                        help=f'a candidate dump; default: the newest under {FIXTURE_DIR}')
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG,
                        help=f'the orchestrator config whose window is measured against (default: {DEFAULT_CONFIG})')
    return parser


def measure_live(db: str | None, project_root: str | None, tag: str, config: OrchestratorConfig) -> Report:
    try:
        db_path = resolve_db_path(db, project_root)
    except MainCheckoutUnresolved as exc:
        raise NotMeasurable(Unmeasurable.STORE_UNREADABLE, str(exc)) from exc
    return measure(load_live(db_path, tag), config)


def _measure_requested(args: argparse.Namespace, config: OrchestratorConfig) -> Report:
    """The source *args* asks for; only auto falls back."""
    source: RequestedSource = args.source
    match source:
        case RequestedSource.FIXTURE:
            return measure(load_fixture(args.fixture), config)
        case RequestedSource.LIVE:
            return measure_live(args.db, args.project_root, args.tag, config)
        case RequestedSource.AUTO:
            return _measure_live_else_fixture(args, config)


def _measure_live_else_fixture(args: argparse.Namespace, config: OrchestratorConfig) -> Report:
    """Live, or the fixture when live is unmeasurable, carrying the live reason into the report."""
    try:
        return measure_live(args.db, args.project_root, args.tag, config)
    except NotMeasurable as live:
        print(f'live store unmeasurable, measuring the fixture instead: {live}', file=sys.stderr)
        return replace(measure(load_fixture(args.fixture), config), live_unmeasurable=live.reason)


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        config = load_config(args.config)
        report = _measure_requested(args, config)
    except (ConfigRequiredError, NotMeasurable) as refusal:
        print(refusal, file=sys.stderr)
        return EXIT_UNREADABLE
    print(json.dumps(asdict(report), indent=1))
    return EXIT_INSIDE_WINDOW if report.inside_window else EXIT_OUTSIDE_WINDOW


if __name__ == '__main__':
    sys.exit(main())
