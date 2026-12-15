"""The side-by-side judging report (evals/shadow_judge_report.py), over PairJudgement values built directly."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from _shadow_judge_seed import CANDIDATE, CONTROL, OTHER_CANDIDATE, task_ids

from orchestrator.evals.measurement import MeasurementStage, Unmeasured, UnmeasuredCause
from orchestrator.evals.paired_stats import bootstrap_mean_ci
from orchestrator.evals.shadow_judge_records import (
    FLIP_CEILING,
    JudgeName,
    PairJudgement,
    SeatJudgement,
    SeatVerdict,
    Side,
    UnjudgedArm,
    UnreadableArm,
    swap_sampled,
)
from orchestrator.evals.shadow_judge_report import (
    BOTH_PASSED_TITLE,
    JUDGING_TITLE,
    JudgeTag,
    build_judging_report,
    render_judging,
)
from orchestrator.shadow_scoring import CellVerdict

COLUMNS = (
    'candidate', 'control', 'tasks', 'opus W/L/T/U', 'opus win [95% CI]', 'sol W/L/T/U', 'sol win [95% CI]',
    'opus-sol', 'agree', 'tags',
)
_REFUSED = Unmeasured(MeasurementStage.PAIRWISE_JUDGE, UnmeasuredCause.CAP_HIT, 'capped', cost_usd=0.0)


def _verdict(winner: Side | None, *, first: bool = True) -> SeatVerdict:
    if winner is None:
        return SeatVerdict.from_unmeasured(_REFUSED, candidate_first=first)
    return SeatVerdict(winner=winner, confidence=0.8, reasoning='r', candidate_first=first, cost_usd=0.1)


def _judged(
    task_id: str, opus: Side | None, sol: Side | None, *, candidate: str = CANDIDATE,
    candidate_verdict: CellVerdict = CellVerdict.USABLE,
    opus_swap: Side | None | str = 'none', sol_swap: Side | None | str = 'none',
) -> PairJudgement:
    def seat(judge: JudgeName, winner: Side | None, swap: Side | None | str) -> SeatJudgement:
        check = None if swap == 'none' else _verdict(swap if isinstance(swap, Side) else None, first=False)
        return SeatJudgement(judge, _verdict(winner), swap_check=check)

    return PairJudgement(
        project_id='demo', task_id=task_id, candidate_cell_id=f'cell-{candidate}-{task_id}',
        control_cell_id=f'cell-control-{task_id}', candidate=candidate, control=CONTROL,
        candidate_tip='a' * 40, control_tip='b' * 40, candidate_verdict=candidate_verdict,
        control_verdict=CellVerdict.USABLE,
        seats=(seat(JudgeName.OPUS, opus, opus_swap), seat(JudgeName.SOL, sol, sol_swap)),
    )


def _unsampled(count: int, candidate: str = CANDIDATE) -> list[str]:
    return task_ids(candidate, count, sampled=False)


def _first_candidate_records() -> list[PairJudgement]:
    one, two, three = _unsampled(3)
    return [
        _judged(one, Side.CANDIDATE, Side.CANDIDATE),
        _judged(two, Side.CONTROL, Side.CANDIDATE),
        _judged(three, Side.TIE, None),
    ]


def _second_candidate_records() -> list[PairJudgement]:
    return [_judged(task_id, Side.CONTROL, Side.CONTROL, candidate=OTHER_CANDIDATE)
            for task_id in _unsampled(3, OTHER_CANDIDATE)]


def _line(report, candidate: str = CANDIDATE):
    [line] = [line for line in report.lines if line.candidate == candidate]
    return line


def _rows(text: str, title: str) -> dict[str, dict[str, str]]:
    lines = text.splitlines()
    start = lines.index(title)
    header = re.split(r'\s{2,}', lines[start + 1].strip())
    rows = {}
    for line in lines[start + 3:]:
        if not line.strip():
            break
        cells = re.split(r'\s{2,}', line.strip())
        rows[cells[0]] = dict(zip(header, cells, strict=True))
    return rows


def test_wins_losses_ties_and_unmeasured_are_tallied_per_candidate_per_judge():
    report = build_judging_report([*_first_candidate_records(), *_second_candidate_records()])

    line = _line(report)
    opus, sol = line.tallies[JudgeName.OPUS], line.tallies[JudgeName.SOL]
    assert (opus.wins, opus.losses, opus.ties, opus.unmeasured) == (1, 1, 1, 0)
    assert (sol.wins, sol.losses, sol.ties, sol.unmeasured) == (2, 0, 0, 1)
    assert (line.control, line.tasks) == (CONTROL, 3)
    other = _line(report, OTHER_CANDIDATE).tallies[JudgeName.OPUS]
    assert (other.wins, other.losses, other.ties, other.unmeasured) == (0, 3, 0, 0)


def test_win_rate_is_the_mean_task_score_with_a_bootstrap_interval():
    report = build_judging_report(_first_candidate_records())

    rate = _line(report).tallies[JudgeName.OPUS].win_rate
    assert rate.mean == 0.5
    assert rate == bootstrap_mean_ci([1.0, 0.0, 0.5])

    [single_task] = _unsampled(1)
    single = _line(build_judging_report([_judged(single_task, Side.CANDIDATE, None)])).tallies[JudgeName.OPUS].win_rate
    assert (single.n, single.mean, single.ci_low, single.ci_high) == (1, 1.0, None, None)


def test_agreement_is_over_comparisons_both_judges_measured():
    agreement = _line(build_judging_report(_first_candidate_records())).agreement

    assert (agreement.both_measured, agreement.agreed, agreement.rate) == (2, 1, 0.5)


def test_the_opus_minus_sol_gap_is_shown_per_line():
    line = _line(build_judging_report(_first_candidate_records()))
    assert line.gap == pytest.approx(0.5 - 1.0)

    [task_id] = _unsampled(1)
    only_opus = _line(build_judging_report([_judged(task_id, Side.CANDIDATE, None)]))
    assert only_opus.gap is None


def test_both_passed_split_keeps_only_pairs_where_both_cells_were_usable():
    one, two, three = _unsampled(3)
    records = [
        _judged(one, Side.CANDIDATE, Side.CANDIDATE),
        _judged(two, Side.CANDIDATE, Side.CANDIDATE),
        _judged(three, Side.CONTROL, Side.CONTROL, candidate_verdict=CellVerdict.NOT_USABLE),
    ]

    report = build_judging_report(records)

    assert _line(report).tallies[JudgeName.OPUS].losses == 1
    [both] = report.both_passed_lines
    assert (both.tasks, both.tallies[JudgeName.OPUS].wins, both.tallies[JudgeName.OPUS].losses) == (2, 2, 0)


def _swap_records(flips: int, shifts: int, *, checks: int = 10) -> list[PairJudgement]:
    sampled = task_ids(CANDIDATE, checks, sampled=True)
    records = []
    for index, task_id in enumerate(sampled):
        swap = Side.CONTROL if index < flips else Side.TIE if index < flips + shifts else Side.CANDIDATE
        records.append(_judged(task_id, Side.CANDIDATE, Side.CANDIDATE, opus_swap=swap, sol_swap=Side.CANDIDATE))
    return records


def test_a_judge_flipping_on_more_than_the_ceiling_of_its_swap_checks_is_unreliable():
    two_flips = build_judging_report(_swap_records(flips=2, shifts=0)).swap
    assert (two_flips[JudgeName.OPUS].checked, two_flips[JudgeName.OPUS].flips) == (10, 2)
    assert two_flips[JudgeName.OPUS].flip_share == pytest.approx(0.2)
    assert two_flips[JudgeName.OPUS].tag is JudgeTag.UNRELIABLE
    assert two_flips[JudgeName.SOL].tag is None

    assert build_judging_report(_swap_records(flips=1, shifts=0)).swap[JudgeName.OPUS].tag is None
    shifted = build_judging_report(_swap_records(flips=1, shifts=5)).swap[JudgeName.OPUS]
    assert (shifted.flips, shifted.shifts, shifted.tag) == (1, 5, None)

    unchecked = build_judging_report(_first_candidate_records()).swap
    assert unchecked[JudgeName.OPUS].tag is JudgeTag.UNCHECKED
    assert FLIP_CEILING == 0.10


def test_render_text_shows_the_two_judges_side_by_side():
    records = [*_swap_records(flips=2, shifts=1), *_second_candidate_records()]
    report = build_judging_report(records)

    text = render_judging(report)

    lines = text.splitlines()
    assert lines[0] == JUDGING_TITLE
    header = next(line for line in lines if line.startswith('candidate'))
    assert tuple(re.split(r'\s{2,}', header.strip())) == COLUMNS
    rows = _table(text)
    assert rows[CANDIDATE]['opus W/L/T/U'] == '10/0/0/0'
    assert rows[CANDIDATE]['sol W/L/T/U'] == '10/0/0/0'
    assert rows[CANDIDATE]['agree'].startswith('10/10')
    assert rows[OTHER_CANDIDATE]['opus W/L/T/U'] == '0/3/0/0'
    assert rows[OTHER_CANDIDATE]['opus win [95% CI]'].startswith('0.00')
    for row in rows.values():
        assert 'opus:UNRELIABLE' in row['tags']
    both = _rows(text, BOTH_PASSED_TITLE)
    assert set(both) == {CANDIDATE, OTHER_CANDIDATE}
    assert tuple(both[CANDIDATE]) == COLUMNS
    assert 'Blind side-by-side judging (task 11771)' in text
    assert '10%' in text
    assert 'no decision rule' in text
    opus_swap_line = next(line for line in lines if line.startswith('swap check opus:'))
    for figure in ('10 checked', '2 flips', '1 shifts', '20%', 'UNRELIABLE'):
        assert figure in opus_swap_line


def _table(text: str) -> dict[str, dict[str, str]]:
    lines = text.splitlines()
    start = next(index for index, line in enumerate(lines) if line.startswith('candidate'))
    rows = {}
    for line in lines[start + 2:]:
        if not line.strip():
            break
        cells = re.split(r'\s{2,}', line.strip())
        rows[cells[0]] = dict(zip(COLUMNS, cells, strict=True))
    return rows


def test_incomplete_when_any_verdict_is_unmeasured_or_a_record_is_unreadable(tmp_path):
    assert build_judging_report(_second_candidate_records()).complete
    assert not build_judging_report(_first_candidate_records()).complete

    broken = UnreadableArm('cell-broken', '9999', tmp_path / 'cell-broken.judgements.json', 'JSONDecodeError: bad')
    report = build_judging_report(_second_candidate_records(), unreadable=(broken,))
    assert not report.complete
    text = render_judging(report)
    assert 'cell-broken' in text and 'JSONDecodeError: bad' in text
    assert 'unmeasured verdicts: 1' in render_judging(build_judging_report(_first_candidate_records()))


def test_an_unjudged_pair_makes_the_report_incomplete_and_is_named_in_both_forms():
    gap = UnjudgedArm('cell-gap', '9998', CANDIDATE)

    report = build_judging_report(_second_candidate_records(), unjudged=(gap,))

    assert report.complete is False
    named = [line for line in render_judging(report).splitlines() if line.startswith('unjudged:')]
    assert len(named) == 1
    assert 'cell-gap' in named[0] and '9998' in named[0] and CANDIDATE in named[0]
    data = json.loads(json.dumps(report.to_dict()))
    assert data['unjudged'] == [{'cell_id': 'cell-gap', 'task_id': '9998', 'candidate': CANDIDATE}]
    assert data['complete'] is False
    whole = build_judging_report(_second_candidate_records())
    assert whole.to_dict()['unjudged'] == []
    assert whole.complete


def test_to_dict_is_json_serialisable_and_mirrors_the_lines(tmp_path):
    broken = UnreadableArm('cell-broken', '9999', Path(tmp_path / 'x.judgements.json'), 'bad')
    report = build_judging_report([*_first_candidate_records(), *_second_candidate_records()], unreadable=(broken,))

    data = json.loads(json.dumps(report.to_dict()))

    assert [line['candidate'] for line in data['lines']] == [line.candidate for line in report.lines]
    first = data['lines'][[line.candidate for line in report.lines].index(CANDIDATE)]
    rate = _line(report).tallies[JudgeName.OPUS].win_rate
    assert first['tallies']['opus'] == {
        'wins': 1, 'losses': 1, 'ties': 1, 'unmeasured': 0,
        'win_rate': {'n': 3, 'mean': 0.5, 'ci_low': rate.ci_low, 'ci_high': rate.ci_high},
    }
    assert first['gap'] == pytest.approx(-0.5)
    assert first['agreement'] == {'both_measured': 2, 'agreed': 1, 'rate': 0.5}
    assert data['swap']['opus']['tag'] == 'UNCHECKED'
    assert data['unreadable'] == [{'cell_id': 'cell-broken', 'task_id': '9999', 'path': str(broken.path), 'detail': 'bad'}]
    assert data['complete'] is False
    assert data['flip_ceiling'] == FLIP_CEILING


def test_two_records_for_one_candidate_task_are_refused():
    [task_id] = _unsampled(1)
    record = _judged(task_id, Side.TIE, Side.TIE)
    twin = PairJudgement.from_dict({**record.to_dict(), 'candidate_cell_id': 'cell-twin'})

    with pytest.raises(ValueError) as raised:
        build_judging_report([record, twin])

    assert record.candidate_cell_id in str(raised.value) and 'cell-twin' in str(raised.value)
    assert not swap_sampled(task_id, CANDIDATE)
