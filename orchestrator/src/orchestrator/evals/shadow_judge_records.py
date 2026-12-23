"""The side-by-side judging's typed records, its order and swap-sample rules, and their storage.

Every parameter here is pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)"; a change to one is a change to
that section first. A record is stored beside the candidate cell's result.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import Counter
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

from shared.safe_io import atomic_write_text

from orchestrator.evals.judge import PairwiseAnswer
from orchestrator.evals.measurement import Unmeasured, UnmeasuredRecord
from orchestrator.shadow_scoring import CellVerdict

__all__ = [
    'FLIP_CEILING',
    'SWAP_SAMPLE_PERCENT',
    'JudgeName',
    'JudgementLoadError',
    'JudgingSkip',
    'PairJudgement',
    'SeatJudgement',
    'SeatVerdict',
    'Side',
    'SkippedArm',
    'SwapOutcome',
    'UnjudgedArm',
    'UnreadableArm',
    'candidate_first',
    'judgements_path',
    'load_judgement',
    'save_judgement',
    'swap_outcome',
    'swap_sampled',
]

SWAP_SAMPLE_PERCENT = 25
"""Pre-registered (PRD §"Blind side-by-side judging (task 11771)"): the share of pairs each judge re-judges swapped."""

FLIP_CEILING = 0.10
"""Pre-registered (same section): a judge flipping on more than this share of its measured swap checks is UNRELIABLE."""

_JUDGEMENTS_SUFFIX = '.judgements.json'


class JudgeName(StrEnum):
    """The two judges, one per model family."""

    OPUS = 'opus'
    SOL = 'sol'


class Side(StrEnum):
    """A verdict in arm terms: which arm's change won, or neither."""

    CANDIDATE = 'candidate'
    CONTROL = 'control'
    TIE = 'tie'


class SwapOutcome(StrEnum):
    """How a judge's swapped re-judgement compares with its first."""

    AGREE = 'agree'
    SHIFT = 'shift'
    """A tie against a winner: counted apart from a flip."""
    FLIP = 'flip'
    """The two verdicts name opposite winners."""


def candidate_first(task_id: str, candidate: str, judge: JudgeName) -> bool:
    """Whether *judge* is shown the candidate's change as A: sha256 of the triple is even."""
    digest = hashlib.sha256('\0'.join((task_id, candidate, judge.value)).encode('utf-8')).hexdigest()
    return int(digest, 16) % 2 == 0


def swap_sampled(task_id: str, candidate: str) -> bool:
    """Whether the pair is re-judged swapped, by each judge: a sha256 sample shared by both judges."""
    digest = hashlib.sha256('\0'.join((task_id, candidate)).encode('utf-8')).hexdigest()
    return int(digest, 16) % 100 < SWAP_SAMPLE_PERCENT


_PRESENTED_TO_SIDE = {
    True: {'A': Side.CANDIDATE, 'B': Side.CONTROL, 'tie': Side.TIE},
    False: {'A': Side.CONTROL, 'B': Side.CANDIDATE, 'tie': Side.TIE},
}


@dataclass(frozen=True)
class SeatVerdict:
    """One judge's verdict on one presentation of a pair, in arm terms, or why it has none."""

    winner: Side | None
    confidence: float
    reasoning: str
    candidate_first: bool
    cost_usd: float
    unmeasured: UnmeasuredRecord | None = None

    def __post_init__(self) -> None:
        if (self.winner is None) == (self.unmeasured is None):
            raise ValueError(
                f'SeatVerdict: winner must be None exactly when unmeasured is set; '
                f'got winner={self.winner!r}, unmeasured={self.unmeasured!r}'
            )
        if not (isinstance(self.cost_usd, (int, float)) and math.isfinite(self.cost_usd) and self.cost_usd >= 0):
            raise ValueError(f'SeatVerdict: cost_usd must be finite and non-negative, got {self.cost_usd!r}')
        if self.winner is not None and not (math.isfinite(self.confidence) and 0.0 <= self.confidence <= 1.0):
            raise ValueError(f'SeatVerdict: a measured confidence must be in [0, 1], got {self.confidence!r}')

    @classmethod
    def from_answer(cls, answer: PairwiseAnswer, *, candidate_first: bool, cost_usd: float) -> SeatVerdict:
        """*answer*, given in presented order, as the arm it names."""
        return cls(
            winner=_PRESENTED_TO_SIDE[candidate_first][answer.winner],
            confidence=answer.confidence,
            reasoning=answer.reasoning,
            candidate_first=candidate_first,
            cost_usd=cost_usd,
        )

    @classmethod
    def from_unmeasured(cls, unmeasured: Unmeasured, *, candidate_first: bool) -> SeatVerdict:
        return cls(
            winner=None, confidence=0.0, reasoning='', candidate_first=candidate_first,
            cost_usd=unmeasured.cost_usd, unmeasured=unmeasured.to_record(),
        )

    @property
    def measured(self) -> bool:
        return self.winner is not None

    def to_dict(self) -> dict[str, Any]:
        return {
            'winner': None if self.winner is None else self.winner.value,
            'confidence': self.confidence,
            'reasoning': self.reasoning,
            'candidate_first': self.candidate_first,
            'cost_usd': self.cost_usd,
            'unmeasured': None if self.unmeasured is None else dict(self.unmeasured),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SeatVerdict:
        raw = data['unmeasured']
        unmeasured: UnmeasuredRecord | None = None
        if raw is not None:
            unmeasured = {'stage': str(raw['stage']), 'cause': str(raw['cause']), 'reason': str(raw['reason'])}
        return cls(
            winner=None if data['winner'] is None else Side(data['winner']),
            confidence=float(data['confidence']),
            reasoning=str(data['reasoning']),
            candidate_first=bool(data['candidate_first']),
            cost_usd=float(data['cost_usd']),
            unmeasured=unmeasured,
        )


def swap_outcome(first: SeatVerdict, second: SeatVerdict) -> SwapOutcome | None:
    """How *second*, the swapped re-judgement, compares with *first*; None when either is unmeasured."""
    if first.winner is None or second.winner is None:
        return None
    if first.winner is second.winner:
        return SwapOutcome.AGREE
    if Side.TIE in (first.winner, second.winner):
        return SwapOutcome.SHIFT
    return SwapOutcome.FLIP


@dataclass(frozen=True)
class SeatJudgement:
    """One judge's verdict on a pair and, on a swap-sampled pair, its re-judgement in the opposite order."""

    judge: JudgeName
    verdict: SeatVerdict
    swap_check: SeatVerdict | None = None

    def __post_init__(self) -> None:
        if self.swap_check is not None and self.swap_check.candidate_first is self.verdict.candidate_first:
            raise ValueError(
                f'SeatJudgement {self.judge.value}: the swap check must be shown in the opposite order '
                f'(both have candidate_first={self.verdict.candidate_first!r})'
            )

    @property
    def swap(self) -> SwapOutcome | None:
        return None if self.swap_check is None else swap_outcome(self.verdict, self.swap_check)

    def to_dict(self) -> dict[str, Any]:
        return {
            'judge': self.judge.value,
            'verdict': self.verdict.to_dict(),
            'swap_check': None if self.swap_check is None else self.swap_check.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SeatJudgement:
        swap = data['swap_check']
        return cls(
            judge=JudgeName(data['judge']),
            verdict=SeatVerdict.from_dict(data['verdict']),
            swap_check=None if swap is None else SeatVerdict.from_dict(swap),
        )


_ID_FIELDS = (
    'project_id', 'task_id', 'candidate_cell_id', 'control_cell_id', 'candidate', 'control',
    'candidate_tip', 'control_tip',
)


@dataclass(frozen=True)
class PairJudgement:
    """The record of one candidate cell judged against the control's cell on the same task."""

    project_id: str
    task_id: str
    candidate_cell_id: str
    control_cell_id: str
    candidate: str
    control: str
    candidate_tip: str
    control_tip: str
    candidate_verdict: CellVerdict
    control_verdict: CellVerdict
    seats: tuple[SeatJudgement, ...]

    def __post_init__(self) -> None:
        for name in _ID_FIELDS:
            if not str(getattr(self, name)).strip():
                self._refuse(f'{name} must be non-blank')
        repeated = sorted(judge.value for judge, count in Counter(s.judge for s in self.seats).items() if count > 1)
        if repeated:
            self._refuse(f'judge(s) {repeated!r} hold more than one seat')
        if not self.swap_sampled:
            checked = sorted(seat.judge.value for seat in self.seats if seat.swap_check is not None)
            if checked:
                self._refuse(f'a pair outside the swap sample holds swap checks from {checked!r}')

    def _refuse(self, detail: str) -> None:
        raise ValueError(
            f'PairJudgement task {self.task_id!r}, candidate {self.candidate!r} '
            f'(cell {self.candidate_cell_id!r}): {detail}'
        )

    @property
    def swap_sampled(self) -> bool:
        return swap_sampled(self.task_id, self.candidate)

    def seat(self, judge: JudgeName) -> SeatJudgement | None:
        return next((seat for seat in self.seats if seat.judge is judge), None)

    @property
    def complete(self) -> bool:
        """Both judges measured, and on a swap-sampled pair both measured their swap check too."""
        for judge in JudgeName:
            seat = self.seat(judge)
            if seat is None or not seat.verdict.measured:
                return False
            if self.swap_sampled and (seat.swap_check is None or not seat.swap_check.measured):
                return False
        return True

    @property
    def both_usable(self) -> bool:
        """Both cells' C4 verdict was usable, recorded when the pair was judged."""
        return self.candidate_verdict is CellVerdict.USABLE and self.control_verdict is CellVerdict.USABLE

    def to_dict(self) -> dict[str, Any]:
        return {
            **{name: getattr(self, name) for name in _ID_FIELDS},
            'candidate_verdict': self.candidate_verdict.value,
            'control_verdict': self.control_verdict.value,
            'seats': [seat.to_dict() for seat in self.seats],
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PairJudgement:
        return cls(
            **{name: str(data[name]) for name in _ID_FIELDS},
            candidate_verdict=CellVerdict(data['candidate_verdict']),
            control_verdict=CellVerdict(data['control_verdict']),
            seats=tuple(SeatJudgement.from_dict(seat) for seat in data['seats']),
        )


@dataclass(frozen=True)
class UnreadableArm:
    """A candidate cell whose pair could not be judged or whose record could not be read, and why."""

    cell_id: str
    task_id: str
    path: Path
    detail: str


@dataclass(frozen=True)
class UnjudgedArm:
    """A judgeable candidate cell with no stored judgement against its pair's control cell."""

    cell_id: str
    task_id: str
    candidate: str


class JudgingSkip(StrEnum):
    """Why a finished candidate cell is not judged: counted, never dropped."""

    NO_CONTROL = 'no_control'
    NO_TIP = 'no_tip'
    NO_RESULT_PATH = 'no_result_path'
    INPUTS_MISSING = 'inputs_missing'


@dataclass(frozen=True)
class SkippedArm:
    """A finished candidate cell the judging population left out, and why."""

    cell_id: str
    task_id: str
    candidate: str
    reason: JudgingSkip


def judgements_path(result_path: Path) -> Path:
    """Where a candidate cell's judgement record sits: beside its result, named after it."""
    return result_path.with_name(f'{result_path.stem}{_JUDGEMENTS_SUFFIX}')


def save_judgement(record: PairJudgement, result_path: Path) -> Path:
    """Write *record* beside the candidate's result at *result_path*, atomically; the path written."""
    path = judgements_path(result_path)
    atomic_write_text(path, json.dumps(record.to_dict(), indent=2), mkdir=True)
    return path


class JudgementLoadError(Exception):
    """A stored judgement record could not be read: malformed, or written under another schema."""

    def __init__(self, path: Path, detail: str) -> None:
        super().__init__(f'{path}: {detail}')
        self.path = path
        self.detail = detail


def load_judgement(result_path: Path) -> PairJudgement | None:
    """The record stored beside the candidate's result at *result_path*, None when there is none.

    One that cannot be read raises :class:`JudgementLoadError` naming it.
    """
    path = judgements_path(result_path)
    if not path.exists():
        return None
    try:
        return PairJudgement.from_dict(json.loads(path.read_text(encoding='utf-8')))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        raise JudgementLoadError(path, f'{type(e).__name__}: {e}') from e
