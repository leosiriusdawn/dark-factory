#!/usr/bin/env python3
"""Read-only CLI of the ι1 merge pool order readout (plans/priority-at-later-gates-prd.md D14, row ι1).

Replays each ``merge_dequeued`` pick recorded in a window of an orchestrator
runs.db under the pool order ``merge_pool.order: priority`` would have used
over the same recorded waiting set, and prints how far the picks would move.
It is the readout the ι2 human gate presents before that switch is flipped.

Usage:
    merge_pool_order_readout.py --window SPEC [--project-root ROOT]

SPEC is the shared grammar scripts/_report_stats.py::WINDOW_GRAMMAR.

STRICTLY READ-ONLY: runs.db is opened through a ``mode=ro`` URI, and the one
query is a timestamp-bounded read of the pick rows.

Known gap: a pick record carries no pin_order, so pinned requests tie on rank
and are ordered by recorded age instead (task 13719).
"""
from __future__ import annotations

import argparse
import math
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, auto
from pathlib import Path

import _checkout as _checkout
import merge_lane_throughput as mlt
from _report_stats import WINDOW_GRAMMAR, parse_window
from shared.project_layout import runs_db

NO_PICK_RECORDS = 'no pick records yet'
EXIT_FAULT = 2

# orchestrator/src/orchestrator/event_store.py::EventType.merge_dequeued
PICK_EVENT_TYPE = 'merge_dequeued'

# Copied from orchestrator/src/orchestrator/merge_lane/types.py::MergeLaneName, not
# imported: scripts/tests run under `uv run --project shared`, which installs no orchestrator.
LANE_ORDER = ('high', 'docs', 'normal')


@dataclass(frozen=True)
class Standing:
    """One request's recorded place in the pool: the fields the priority order sorts by."""

    request_id: str
    lane: str
    rank: int
    age_secs: float
    in_graph: bool

    def lane_index(self) -> int:
        return LANE_ORDER.index(self.lane) if self.lane in LANE_ORDER else len(LANE_ORDER)

    def pool_key(self) -> tuple[int, int, float, str]:
        return (self.lane_index(), self.rank, -self.age_secs, self.request_id)


@dataclass(frozen=True)
class Pick:
    """One replayable pick row: the picked request and the waiting requests it could have been."""

    picked: Standing
    candidates: tuple[Standing, ...]
    conflicts: frozenset[frozenset[str]]
    truncated: bool


@dataclass(frozen=True)
class Readout:
    picks: int = 0
    skipped: int = 0
    with_others_waiting: int = 0
    truncated: int = 0
    differ: int = 0
    higher_ranked_waited: int = 0
    positions: tuple[tuple[int, int], ...] = ()
    overtakes_conflict: int = 0
    overtakes_unknown: int = 0
    overtakes_clear: int = 0


def _strict_int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _age(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    try:
        age = float(value)
    except OverflowError:
        return None
    return age if math.isfinite(age) else None


def _standing(entry: object) -> Standing | None:
    if not isinstance(entry, Mapping):
        return None
    rank, age = _strict_int(entry.get('rank')), _age(entry.get('age_secs'))
    if rank is None or age is None:
        return None
    return Standing(
        request_id=str(entry.get('request_id')), lane=str(entry.get('lane')),
        rank=rank, age_secs=age, in_graph=entry.get('in_graph') is True,
    )


def _listed(payload: Mapping[str, object], key: str) -> list[object]:
    value = payload.get(key)
    return list(value) if isinstance(value, list) else []


def _conflict_pairs(payload: Mapping[str, object]) -> frozenset[frozenset[str]]:
    return frozenset(
        frozenset(pair) for pair in _listed(payload, 'textual_conflict_pairs')
        if isinstance(pair, list) and len(pair) == 2 and all(isinstance(side, str) for side in pair)
    )


def _pickable(entry: object, halted_lanes: list[object]) -> bool:
    """Mirrors orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake._pickable.

    A hidden entry is chain-reserved or in a culprit scan. A row written before
    ``in_scan`` was recorded apart carries both facts in ``reserved``.
    """
    return (
        isinstance(entry, Mapping)
        and entry.get('reserved') is not True
        and entry.get('in_scan') is not True
        and entry.get('lane') not in halted_lanes
    )


def parse_pick(payload: Mapping[str, object]) -> Pick | None:
    """The pick *payload* records, or None when any listed request lacks a well-typed rank/age_secs."""
    picked = _standing(payload)
    listed = _listed(payload, 'waiting')
    waiting = [_standing(entry) for entry in listed]
    if picked is None or None in waiting:
        return None
    halted_lanes = _listed(payload, 'halted_lanes')
    return Pick(
        picked=picked,
        candidates=tuple(
            standing for entry, standing in zip(listed, waiting, strict=True)
            if standing is not None and _pickable(entry, halted_lanes)
        ),
        conflicts=_conflict_pairs(payload),
        truncated=_waiting_dropped(payload) > 0,
    )


def _waiting_dropped(payload: Mapping[str, object]) -> int:
    return _strict_int(payload.get('waiting_dropped')) or 0


def position(pick: Pick) -> int:
    """The picked request's place among its candidates in the priority pool order (0 = first)."""
    return sorted((pick.picked, *pick.candidates), key=Standing.pool_key).index(pick.picked)


def higher_ranked_waited(pick: Pick) -> bool:
    """A candidate in the picked request's lane or an earlier one had a smaller rank (lane precedence: D10)."""
    picked = pick.picked
    return any(
        candidate.lane_index() <= picked.lane_index() and candidate.rank < picked.rank
        for candidate in pick.candidates
    )


class Overtake(Enum):
    """How a candidate placed ahead of the picked request relates to it, in precedence order."""

    CONFLICT = auto()
    UNKNOWN = auto()
    CLEAR = auto()


def overtake_classes(pick: Pick) -> Counter[Overtake]:
    """One Overtake per candidate placed ahead of the picked request."""
    picked = pick.picked
    return Counter(
        _overtake_class(pick, candidate)
        for candidate in pick.candidates if candidate.pool_key() < picked.pool_key()
    )


def _overtake_class(pick: Pick, candidate: Standing) -> Overtake:
    if frozenset((candidate.request_id, pick.picked.request_id)) in pick.conflicts:
        return Overtake.CONFLICT
    if not (candidate.in_graph and pick.picked.in_graph):
        return Overtake.UNKNOWN
    return Overtake.CLEAR


def replay(payloads: Iterable[Mapping[str, object]]) -> Readout:
    rows = list(payloads)
    picks = [pick for pick in map(parse_pick, rows) if pick is not None]
    places = [position(pick) for pick in picks]
    overtakes = sum(map(overtake_classes, picks), Counter[Overtake]())
    return Readout(
        picks=len(picks),
        skipped=len(rows) - len(picks),
        with_others_waiting=sum(1 for pick in picks if pick.candidates),
        truncated=sum(1 for pick in picks if pick.truncated),
        differ=sum(1 for place in places if place > 0),
        higher_ranked_waited=sum(1 for pick in picks if higher_ranked_waited(pick)),
        positions=tuple(sorted(Counter(places).items())),
        overtakes_conflict=overtakes[Overtake.CONFLICT],
        overtakes_unknown=overtakes[Overtake.UNKNOWN],
        overtakes_clear=overtakes[Overtake.CLEAR],
    )


def render(readout: Readout, *, window: tuple[datetime, datetime], source: str) -> str:
    lo, hi = window
    lines = [
        f'merge pool order readout: window {lo.isoformat()} .. {hi.isoformat()}, {source}',
        f'rows skipped, no rank/age_secs: {readout.skipped}',
    ]
    lines.extend(_figure_lines(readout) if readout.picks else [NO_PICK_RECORDS])
    return '\n'.join(lines)


def _figure_lines(readout: Readout) -> list[str]:
    picks = readout.picks
    places = ', '.join(f'{place}: {count}' for place, count in readout.positions)
    overtakes = readout.overtakes_conflict + readout.overtakes_unknown + readout.overtakes_clear
    return [
        f'picks replayed: {picks} ({readout.with_others_waiting} with another eligible request waiting, '
        f'{readout.truncated} with waiting entries cut from the record)',
        f'picks that would differ under order_key: {readout.differ} of {picks}',
        f'picks taken while a higher-ranked request waited: {readout.higher_ranked_waited} of {picks}',
        f"picked request's place in the priority order (0 = first): {places}",
        f'would-be overtakes: {overtakes}; crossing a recorded confirmed conflict: {readout.overtakes_conflict}; '
        f'unknown (a request not in_graph): {readout.overtakes_unknown}; '
        f'no recorded conflict: {readout.overtakes_clear}',
    ]


# ---------------------------------------------------------------------------
# The read-only rim
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument(
        '--window', required=True, metavar='SPEC', help=f'{WINDOW_GRAMMAR}, half-open',
    )
    parser.add_argument('--project-root', help="the project whose runs.db is read (default: this checkout's main)")
    return parser


def _connect_ro(path: Path) -> sqlite3.Connection:
    """Open *path* read-only: a write fails loudly and a wrong path raises instead of creating a db."""
    return sqlite3.connect(f'file:{path.resolve()}?mode=ro', uri=True)


def _fault(message: object) -> int:
    print(message, file=sys.stderr)
    return EXIT_FAULT


def main(argv: Sequence[str], now: datetime | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        lo, hi = parse_window(args.window, now or datetime.now(UTC))
    except argparse.ArgumentTypeError as exc:
        return _fault(exc)
    root = mlt.resolve_project_roots([args.project_root] if args.project_root else None)[0]
    db = runs_db(root)
    try:
        with closing(_connect_ro(db)) as conn:
            events = mlt.load_events(conn, PICK_EVENT_TYPE, lo, hi)
    except sqlite3.Error as exc:
        return _fault(f'runs.db read failed: {db}: {exc}')
    print(render(replay(event['data'] for event in events), window=(lo, hi), source=f'runs.db {db}'))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
