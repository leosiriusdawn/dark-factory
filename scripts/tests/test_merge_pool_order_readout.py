"""Tests for scripts/merge_pool_order_readout.py, the ι1 merge pool order readout.

The fixture is nine real ``merge_dequeued`` rows exported verbatim from the
dark_factory runs.db. Replayed as they are, they exercise the skip path, which
is what the live store prints today.
"""
from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import merge_pool_order_readout as readout
import pytest
from shared.project_layout import runs_db

pytestmark = pytest.mark.medium

FIXTURE = Path(__file__).parent / 'fixtures' / 'merge_pool_order_readout' / 'merge_dequeued_rows.json'

# Copied from orchestrator/src/orchestrator/task_priority.py::GATE_RANK.
GATE_RANK = ('pinned', 'critical', 'high', 'medium', 'low', 'polish')


def fixture_rows() -> list[dict[str, Any]]:
    return json.loads(FIXTURE.read_text())['rows']


def fixture_row(row_id: int) -> dict[str, Any]:
    return next(row for row in fixture_rows() if row['id'] == row_id)


def _rank(tier: object) -> int:
    return GATE_RANK.index(tier) if tier in GATE_RANK else GATE_RANK.index('medium')


def ranked(row_id: int, *, picked_age_secs: float = 0.0) -> dict[str, Any]:
    """A copy of fixture row *row_id*'s payload carrying the standings task 9935 records.

    No recorded row carries ``rank``/``age_secs`` yet (see the fixture's
    ``exported_at``), so they are overlaid here as task 9935 would record them
    with no promotion and no pin anchor: rank from the recorded tier, a waiting
    entry's age as the row's time minus its ``first_enqueued_at``. A pick row
    does not record the picked request's first enqueue, so its age is stated.
    """
    row = fixture_row(row_id)
    data = copy.deepcopy(row['data'])
    picked_at = datetime.fromisoformat(row['timestamp']).timestamp()
    data['rank'] = _rank(data.get('tier'))
    data['age_secs'] = picked_age_secs
    for entry in data.get('waiting', []):
        entry['rank'] = _rank(entry.get('tier'))
        entry['age_secs'] = picked_at - entry['first_enqueued_at']
    return data


def waiting_entry(payload: Mapping[str, Any], request_id: str) -> dict[str, Any]:
    return next(entry for entry in payload['waiting'] if entry['request_id'] == request_id)


WINDOW = (datetime(2026, 11, 15, tzinfo=UTC), datetime(2026, 12, 12, tzinfo=UTC))


# ---------------------------------------------------------------------------
# The skip path
# ---------------------------------------------------------------------------


def test_verbatim_fixture_rows_are_all_skipped() -> None:
    result = readout.replay(row['data'] for row in fixture_rows())
    assert (result.picks, result.skipped) == (0, 9)


def test_no_rows_is_no_picks_and_no_skips() -> None:
    result = readout.replay([])
    assert (result.picks, result.skipped) == (0, 0)


def _without_waiting_age(payload: dict[str, Any]) -> None:
    del payload['waiting'][0]['age_secs']


def _bool_rank(payload: dict[str, Any]) -> None:
    payload['rank'] = True


def _string_rank(payload: dict[str, Any]) -> None:
    payload['rank'] = '4'


def _nan_waiting_age(payload: dict[str, Any]) -> None:
    payload['waiting'][0]['age_secs'] = float('nan')


def _float_overflowing_waiting_age(payload: dict[str, Any]) -> None:
    # json.loads turns a huge integer literal into an int beyond float range.
    payload['waiting'][0]['age_secs'] = json.loads('1' + '0' * 400)


@pytest.mark.parametrize(
    'spoil', [_without_waiting_age, _bool_rank, _string_rank, _nan_waiting_age, _float_overflowing_waiting_age],
)
def test_a_row_with_incomplete_or_mistyped_standings_is_skipped(spoil) -> None:
    payload = ranked(970248)
    spoil(payload)
    result = readout.replay([payload])
    assert (result.picks, result.skipped) == (0, 1)


def test_render_of_no_picks_says_so_and_prints_no_figures() -> None:
    lines = readout.render(readout.Readout(skipped=9), window=WINDOW, source='X').splitlines()
    assert 'no pick records yet' in lines
    assert 'rows skipped, no rank/age_secs: 9' in lines
    assert not any(line.startswith('picks that would differ') for line in lines)


# ---------------------------------------------------------------------------
# The replayed order
# ---------------------------------------------------------------------------

PICK_ROW_IDS = (734046, 771256, 779430, 784070, 819879, 874746, 962479, 970248)


def whole_fixture_payloads() -> list[dict[str, Any]]:
    return [ranked(row_id) for row_id in PICK_ROW_IDS] + [fixture_row(604142)['data']]


def test_pins_highs_and_mediums_all_place_ahead_of_a_low_pick() -> None:
    result = readout.replay([ranked(970248)])
    assert result.positions == ((6, 1),)
    assert (result.differ, result.higher_ranked_waited, result.with_others_waiting) == (1, 1, 1)


def test_a_high_lane_pick_stays_first_over_normal_lane_pins() -> None:
    # Lane precedence is PRD D10: the high lane is taken before any normal-lane request.
    result = readout.replay([ranked(779430)])
    assert result.positions == ((0, 1),)
    assert (result.differ, result.higher_ranked_waited) == (0, 0)


@pytest.mark.parametrize('row_id', [784070, 874746])
def test_a_reserved_waiting_entry_is_not_a_candidate(row_id: int) -> None:
    result = readout.replay([ranked(row_id)])
    assert result.positions == ((0, 1),)
    assert result.with_others_waiting == 0


def test_an_in_scan_waiting_entry_is_not_a_candidate() -> None:
    data = ranked(784070)
    entry = next(entry for entry in data['waiting'] if entry['reserved'] is True)
    entry['reserved'] = False
    entry['in_scan'] = True

    result = readout.replay([data])

    assert result.positions == ((0, 1),)
    assert result.with_others_waiting == 0


def test_an_empty_waiting_set_is_position_zero() -> None:
    assert readout.replay([ranked(962479)]).positions == ((0, 1),)


def test_an_older_same_rank_entry_differs_without_a_higher_rank_waiting() -> None:
    result = readout.replay([ranked(734046)])
    assert result.positions == ((1, 1),)
    assert (result.differ, result.higher_ranked_waited) == (1, 0)


@pytest.mark.parametrize(('picked_age_secs', 'position'), [(0.0, 9), (1e9, 7)])
def test_age_orders_within_a_tier(picked_age_secs: float, position: int) -> None:
    # The two older low-tier entries fall behind a picked request older than both.
    result = readout.replay([ranked(819879, picked_age_secs=picked_age_secs)])
    assert result.positions == ((position, 1),)


@pytest.mark.parametrize(('tier', 'higher_ranked_waited'), [('high', 1), ('polish', 0)])
def test_an_earlier_lane_entry_places_ahead_and_counts_only_when_higher_ranked(
    tier: str, higher_ranked_waited: int,
) -> None:
    # No pre-flip row holds an admitted earlier-lane entry, so one is staged on a real
    # row. An old pick would keep the entry behind it in its own lane; the high lane
    # puts it ahead whatever its rank, and only a smaller rank counts as higher-ranked.
    payload = ranked(734046, picked_age_secs=1e9)
    assert readout.replay([payload]).positions == ((0, 1),)
    entry = waiting_entry(payload, 'mr-16389d28')
    entry['lane'], entry['rank'] = 'high', _rank(tier)
    result = readout.replay([payload])
    assert result.positions == ((1, 1),)
    assert result.higher_ranked_waited == higher_ranked_waited


def test_a_waiting_entry_in_a_halted_lane_is_not_a_candidate() -> None:
    # No fixture row records a halt, so one is staged on a real row.
    payload = ranked(970248)
    waiting_entry(payload, 'mr-90ae220f')['lane'] = 'high'
    payload['halted_lanes'] = ['high']
    assert readout.replay([payload]).positions == ((5, 1),)


def test_a_cut_waiting_set_is_counted() -> None:
    payload = ranked(962479)
    payload['waiting_dropped'] = 3
    assert readout.replay([payload]).truncated == 1


def test_the_recorded_promoted_rank_is_what_orders() -> None:
    payload = ranked(734046)
    entry = waiting_entry(payload, 'mr-16389d28')
    entry['rank'], entry['base_rank'] = 2, 3
    assert readout.replay([payload]).higher_ranked_waited == 1


def test_the_whole_fixture_replays_eight_picks_and_skips_the_bare_row() -> None:
    result = readout.replay(whole_fixture_payloads())
    assert (result.picks, result.skipped) == (8, 1)
    assert result.positions == ((0, 4), (1, 1), (2, 1), (6, 1), (9, 1))
    assert (result.differ, result.higher_ranked_waited) == (4, 3)
    assert (result.with_others_waiting, result.truncated) == (5, 0)


# ---------------------------------------------------------------------------
# Would-be overtakes and their conflict class
# ---------------------------------------------------------------------------


def overtakes(result: readout.Readout) -> tuple[int, int, int]:
    return (result.overtakes_conflict, result.overtakes_unknown, result.overtakes_clear)


@pytest.mark.parametrize(('picked_age_secs', 'expected'), [(0.0, (1, 3, 5)), (1e9, (1, 2, 4))])
def test_overtakes_split_into_conflict_unknown_and_clear(
    picked_age_secs: float, expected: tuple[int, int, int],
) -> None:
    # mr-482c2886 is the recorded conflict pair; mr-daa94719, mr-70ab5be8 and
    # mr-8b78057a are not in_graph. An old pick keeps the young low-tier mr-70ab5be8 behind it.
    assert overtakes(readout.replay([ranked(819879, picked_age_secs=picked_age_secs)])) == expected


def test_a_picked_request_not_in_graph_makes_every_overtake_unknown() -> None:
    assert overtakes(readout.replay([ranked(771256)])) == (0, 2, 0)


def test_overtakes_by_in_graph_requests_with_no_pair_are_clear() -> None:
    assert overtakes(readout.replay([ranked(970248)])) == (0, 0, 6)


def test_a_recorded_conflict_pair_is_a_conflict_whatever_in_graph_says() -> None:
    payload = ranked(819879)
    waiting_entry(payload, 'mr-482c2886')['in_graph'] = False
    assert readout.replay([payload]).overtakes_conflict == 1


def test_the_whole_fixture_overtakes_sum_to_the_positions() -> None:
    result = readout.replay(whole_fixture_payloads())
    assert overtakes(result) == (1, 6, 11)
    assert sum(overtakes(result)) == sum(place * count for place, count in result.positions) == 18


# ---------------------------------------------------------------------------
# The CLI over a project root's runs.db
# ---------------------------------------------------------------------------

NOW = datetime(2026, 12, 11, 18, 30, tzinfo=UTC)
FIXTURE_WINDOW = '2026-11-15T00:00:00+00:00..2026-12-12T00:00:00+00:00'


def pick_event(row: Mapping[str, Any], data: Mapping[str, Any]) -> dict[str, Any]:
    return {'event_type': 'merge_dequeued', 'timestamp': row['timestamp'], 'task_id': row['task_id'], 'data': data}


def seeded_root(tmp_path: Path, make_runs_db, events: list[dict[str, Any]]) -> Path:
    root = tmp_path / 'project'
    runs_db(root).parent.mkdir(parents=True)
    make_runs_db(events, directory=runs_db(root).parent)
    return root


def verbatim_root(tmp_path: Path, make_runs_db) -> Path:
    return seeded_root(tmp_path, make_runs_db, [pick_event(row, row['data']) for row in fixture_rows()])


def run(capsys, *argv: str) -> tuple[int, list[str], str]:
    code = readout.main(list(argv), now=NOW)
    out, err = capsys.readouterr()
    return code, out.splitlines(), err


def test_cli_over_the_verbatim_rows_prints_no_pick_records(tmp_path: Path, make_runs_db, capsys) -> None:
    root = verbatim_root(tmp_path, make_runs_db)
    code, lines, _ = run(capsys, '--window', FIXTURE_WINDOW, '--project-root', str(root))
    assert code == 0
    assert 'rows skipped, no rank/age_secs: 9' in lines
    assert 'no pick records yet' in lines


def test_cli_over_an_empty_window_prints_no_pick_records(tmp_path: Path, make_runs_db, capsys) -> None:
    root = verbatim_root(tmp_path, make_runs_db)
    window = '2026-10-01T00:00:00+00:00..2026-10-02T00:00:00+00:00'
    code, lines, _ = run(capsys, '--window', window, '--project-root', str(root))
    assert code == 0
    assert 'no pick records yet' in lines
    assert 'rows skipped, no rank/age_secs: 0' in lines
    assert not any(line.startswith(('picks ', 'would-be overtakes')) for line in lines)


def test_cli_prints_the_figures_for_the_picks_inside_its_window(tmp_path: Path, make_runs_db, capsys) -> None:
    events = [pick_event(fixture_row(row_id), ranked(row_id)) for row_id in PICK_ROW_IDS]
    events.insert(0, pick_event(fixture_row(604142), fixture_row(604142)['data']))
    events.append(pick_event({**fixture_row(970248), 'timestamp': '2026-12-12T00:00:00+00:00'}, ranked(970248)))
    root = seeded_root(tmp_path, make_runs_db, events)
    window = '2026-11-20T00:00:00+00:00..2026-12-12T00:00:00+00:00'
    code, lines, _ = run(capsys, '--window', window, '--project-root', str(root))
    assert code == 0
    for expected in (
        'rows skipped, no rank/age_secs: 0',
        'picks replayed: 8 (5 with another eligible request waiting, 0 with waiting entries cut from the record)',
        'picks that would differ under order_key: 4 of 8',
        'picks taken while a higher-ranked request waited: 3 of 8',
        "picked request's place in the priority order (0 = first): 0: 4, 1: 1, 2: 1, 6: 1, 9: 1",
        'would-be overtakes: 18; crossing a recorded confirmed conflict: 1; '
        'unknown (a request not in_graph): 6; no recorded conflict: 11',
    ):
        assert expected in lines
    assert 'no pick records yet' not in lines


def test_cli_refuses_a_root_with_no_runs_db_and_creates_none(tmp_path: Path, capsys) -> None:
    root = tmp_path / 'empty'
    root.mkdir()
    code, _, err = run(capsys, '--window', FIXTURE_WINDOW, '--project-root', str(root))
    assert code == 2
    assert str(runs_db(root).resolve()) in err
    assert not runs_db(root).exists()


def test_cli_refuses_a_malformed_window(tmp_path: Path, make_runs_db, capsys) -> None:
    root = verbatim_root(tmp_path, make_runs_db)
    code, _, _ = run(capsys, '--window', 'abc', '--project-root', str(root))
    assert code == 2
