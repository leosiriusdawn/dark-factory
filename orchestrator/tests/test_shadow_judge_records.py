"""The side-by-side judging's typed records, order and swap-sample rules, and storage (evals/shadow_judge_records.py)."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable

import pytest

from orchestrator.evals.judge import PairwiseAnswer
from orchestrator.evals.measurement import MeasurementStage, Unmeasured, UnmeasuredCause
from orchestrator.evals.shadow_judge_records import (
    SWAP_SAMPLE_PERCENT,
    JudgementLoadError,
    JudgeName,
    PairJudgement,
    SeatJudgement,
    SeatVerdict,
    Side,
    SwapOutcome,
    candidate_first,
    judgements_path,
    load_judgement,
    save_judgement,
    swap_outcome,
    swap_sampled,
)
from orchestrator.shadow_scoring import CellVerdict

CANDIDATE = 'cand-x'
UNMEASURED = Unmeasured(MeasurementStage.PAIRWISE_JUDGE, UnmeasuredCause.CAP_HIT, 'capped', cost_usd=0.2)


def _verdict(winner: Side | None, *, first: bool = True, cost: float = 1.0) -> SeatVerdict:
    if winner is None:
        return SeatVerdict.from_unmeasured(UNMEASURED, candidate_first=first)
    return SeatVerdict(
        winner=winner, confidence=0.8, reasoning='r', candidate_first=first, cost_usd=cost, unmeasured=None,
    )


def _task_id(*, sampled: bool) -> str:
    return next(f't{n}' for n in range(1000) if swap_sampled(f't{n}', CANDIDATE) is sampled)


def _record(
    task_id: str, *, seats: tuple[SeatJudgement, ...] | None = None,
    candidate_verdict: CellVerdict = CellVerdict.USABLE, control_verdict: CellVerdict = CellVerdict.USABLE,
) -> PairJudgement:
    if seats is None:
        sampled = swap_sampled(task_id, CANDIDATE)
        seats = tuple(
            SeatJudgement(
                judge,
                _verdict(Side.CANDIDATE, first=True),
                swap_check=_verdict(Side.CANDIDATE, first=False) if sampled else None,
            )
            for judge in JudgeName
        )
    return PairJudgement(
        project_id='dark_factory', task_id=task_id, candidate_cell_id='cell-cand', control_cell_id='cell-ctl',
        candidate=CANDIDATE, control='control-arm', candidate_tip='a' * 40, control_tip='b' * 40,
        candidate_verdict=candidate_verdict, control_verdict=control_verdict, seats=seats,
    )


def test_candidate_first_is_a_stable_sha256_rule_that_puts_the_candidate_in_both_positions():
    ids = [f'task-{n}' for n in range(40)]
    answers = [candidate_first(task_id, CANDIDATE, JudgeName.OPUS) for task_id in ids]

    assert answers == [candidate_first(task_id, CANDIDATE, JudgeName.OPUS) for task_id in ids]
    assert True in answers and False in answers
    for task_id in ids:
        for judge in JudgeName:
            digest = hashlib.sha256('\0'.join((task_id, CANDIDATE, judge.value)).encode('utf-8')).hexdigest()
            assert candidate_first(task_id, CANDIDATE, judge) is (int(digest, 16) % 2 == 0)


def test_swap_sampled_is_a_stable_share_of_pairs():
    ids = [f'task-{n}' for n in range(400)]
    sampled = [swap_sampled(task_id, CANDIDATE) for task_id in ids]

    assert sampled == [swap_sampled(task_id, CANDIDATE) for task_id in ids]
    assert SWAP_SAMPLE_PERCENT == 25
    assert 0.15 <= sum(sampled) / len(ids) <= 0.35
    untyped_swap_sampled: Callable[..., bool] = swap_sampled
    with pytest.raises(TypeError):
        untyped_swap_sampled('task-1', CANDIDATE, JudgeName.OPUS)


def test_seat_verdict_has_a_winner_exactly_when_measured():
    with pytest.raises(ValueError, match='winner'):
        SeatVerdict(winner=None, confidence=0.0, reasoning='', candidate_first=True, cost_usd=0.0, unmeasured=None)
    with pytest.raises(ValueError, match='winner'):
        SeatVerdict(
            winner=Side.CANDIDATE, confidence=0.5, reasoning='', candidate_first=True, cost_usd=0.0,
            unmeasured=UNMEASURED.to_record(),
        )
    for bad_cost in (math.inf, -0.1):
        with pytest.raises(ValueError, match='cost_usd'):
            _verdict(Side.TIE, cost=bad_cost)
    with pytest.raises(ValueError, match='confidence'):
        SeatVerdict(winner=Side.TIE, confidence=1.5, reasoning='', candidate_first=True, cost_usd=0.0, unmeasured=None)


def test_seat_verdict_from_answer_maps_presented_positions_to_arms():
    a_wins = PairwiseAnswer('A', 0.8, 'r')

    assert SeatVerdict.from_answer(a_wins, candidate_first=True, cost_usd=1.0).winner is Side.CANDIDATE
    assert SeatVerdict.from_answer(a_wins, candidate_first=False, cost_usd=1.0).winner is Side.CONTROL
    assert SeatVerdict.from_answer(PairwiseAnswer('B', 0.8, 'r'), candidate_first=True, cost_usd=1.0).winner is (
        Side.CONTROL
    )
    for first in (True, False):
        assert SeatVerdict.from_answer(PairwiseAnswer('tie', 0.5, 'r'), candidate_first=first, cost_usd=0.0).winner is (
            Side.TIE
        )
    measured = SeatVerdict.from_answer(a_wins, candidate_first=True, cost_usd=1.0)
    assert (measured.confidence, measured.reasoning, measured.cost_usd, measured.measured) == (0.8, 'r', 1.0, True)

    unmeasured = SeatVerdict.from_unmeasured(UNMEASURED, candidate_first=False)
    assert unmeasured.unmeasured == UNMEASURED.to_record()
    assert (unmeasured.winner, unmeasured.cost_usd, unmeasured.candidate_first, unmeasured.measured) == (
        None, 0.2, False, False,
    )


@pytest.mark.parametrize(
    ('first', 'second', 'expected'),
    [
        (Side.CANDIDATE, Side.CONTROL, SwapOutcome.FLIP),
        (Side.CONTROL, Side.CANDIDATE, SwapOutcome.FLIP),
        (Side.CANDIDATE, Side.TIE, SwapOutcome.SHIFT),
        (Side.TIE, Side.CONTROL, SwapOutcome.SHIFT),
        (Side.CONTROL, Side.CONTROL, SwapOutcome.AGREE),
        (Side.TIE, Side.TIE, SwapOutcome.AGREE),
        (None, Side.TIE, None),
        (Side.CANDIDATE, None, None),
    ],
)
def test_swap_outcome_classifies_flip_shift_and_agreement(first, second, expected):
    assert swap_outcome(_verdict(first, first=True), _verdict(second, first=False)) is expected


def test_pair_judgement_round_trips_and_reports_completeness():
    sampled_task = _task_id(sampled=True)
    unsampled_task = _task_id(sampled=False)

    for task_id in (sampled_task, unsampled_task):
        record = _record(task_id)
        assert PairJudgement.from_dict(json.loads(json.dumps(record.to_dict()))) == record
        assert record.complete
        assert record.seat(JudgeName.SOL) is not None

    one_unmeasured = _record(unsampled_task, seats=(
        SeatJudgement(JudgeName.OPUS, _verdict(Side.CANDIDATE)),
        SeatJudgement(JudgeName.SOL, _verdict(None)),
    ))
    assert not one_unmeasured.complete
    assert PairJudgement.from_dict(json.loads(json.dumps(one_unmeasured.to_dict()))) == one_unmeasured

    missing_swap = _record(sampled_task, seats=tuple(
        SeatJudgement(judge, _verdict(Side.CANDIDATE)) for judge in JudgeName
    ))
    assert not missing_swap.complete
    unmeasured_swap = _record(sampled_task, seats=tuple(
        SeatJudgement(judge, _verdict(Side.CANDIDATE), swap_check=_verdict(None, first=False)) for judge in JudgeName
    ))
    assert not unmeasured_swap.complete
    one_seat = _record(unsampled_task, seats=(SeatJudgement(JudgeName.OPUS, _verdict(Side.CANDIDATE)),))
    assert not one_seat.complete

    assert _record(unsampled_task).both_usable
    assert not _record(unsampled_task, candidate_verdict=CellVerdict.NOT_USABLE).both_usable
    assert not _record(unsampled_task, control_verdict=CellVerdict.UNREVIEWED).both_usable

    with pytest.raises(ValueError, match=unsampled_task):
        _record(unsampled_task, seats=(
            SeatJudgement(JudgeName.OPUS, _verdict(Side.CANDIDATE)),
            SeatJudgement(JudgeName.OPUS, _verdict(Side.CONTROL)),
        ))
    with pytest.raises(ValueError, match=unsampled_task):
        _record(unsampled_task, seats=(
            SeatJudgement(JudgeName.OPUS, _verdict(Side.CANDIDATE), swap_check=_verdict(Side.CANDIDATE, first=False)),
        ))
    with pytest.raises(ValueError, match='candidate_first'):
        SeatJudgement(JudgeName.OPUS, _verdict(Side.CANDIDATE, first=True), swap_check=_verdict(Side.TIE, first=True))


def test_save_and_load_beside_the_candidate_result(tmp_path):
    result_path = tmp_path / 'results' / 'cell-cand.json'
    record = _record(_task_id(sampled=True))

    assert load_judgement(result_path) is None
    written = save_judgement(record, result_path)

    assert written == judgements_path(result_path) == tmp_path / 'results' / 'cell-cand.judgements.json'
    assert load_judgement(result_path) == record

    written.write_text('{not json')
    with pytest.raises(JudgementLoadError) as raised:
        load_judgement(result_path)
    assert str(written) in str(raised.value)
    assert raised.value.path == written
