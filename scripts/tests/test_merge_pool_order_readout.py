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


@pytest.mark.parametrize('spoil', [_without_waiting_age, _bool_rank, _string_rank, _nan_waiting_age])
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
