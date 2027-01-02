"""The journal of unawaited landings whose task row is not settled yet (task 15904)."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from orchestrator.merge_lane import UnawaitedLanding, UnawaitedLandingKind
from orchestrator.unsettled_landings import UnsettledLandings

NOTED_AT = datetime(2027, 1, 2, 5, 24, tzinfo=UTC)

LANDED = UnawaitedLanding(
    task_id='7201', request_id='mr-landed', branch='task/7201',
    kind=UnawaitedLandingKind.LANDED, merge_sha='a' * 40,
)
ALREADY_ON_MAIN = UnawaitedLanding(
    task_id='7202', request_id='mr-found', branch='task/7202',
    kind=UnawaitedLandingKind.ALREADY_ON_MAIN, merge_sha=None,
)


@dataclass
class Clock:
    at: datetime = NOTED_AT

    def __call__(self) -> datetime:
        return self.at


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / 'guards' / 'unsettled_landings.json'


@pytest.mark.parametrize('landing', [LANDED, ALREADY_ON_MAIN], ids=lambda landing: landing.kind.value)
def test_a_noted_landing_is_listed_as_it_was_noted(
    path: Path, clock: Clock, landing: UnawaitedLanding,
) -> None:
    journal = UnsettledLandings(path, now=clock)

    noted = journal.note(landing)

    assert (noted.landing, noted.noted_at, noted.record_id) == (landing, NOTED_AT, None)
    assert journal.all() == (noted,)


def test_noting_a_landing_again_keeps_when_it_was_first_noted(path: Path, clock: Clock) -> None:
    journal = UnsettledLandings(path, now=clock)
    journal.note(LANDED)
    clock.at += timedelta(minutes=20)

    again = journal.note(LANDED)

    assert again.noted_at == NOTED_AT
    assert journal.age(again) == timedelta(minutes=20)
    assert journal.all() == (again,)


def test_a_restarted_process_lists_the_same_landings(path: Path, clock: Clock) -> None:
    before = UnsettledLandings(path, now=clock)
    before.record_filed(before.note(LANDED), 'esc-7201-1')
    before.note(ALREADY_ON_MAIN)
    clock.at += timedelta(hours=1)

    after = UnsettledLandings(path, now=clock)

    assert after.all() == before.all()
    assert [(u.landing, u.noted_at, u.record_id) for u in after.all()] == [
        (LANDED, NOTED_AT, 'esc-7201-1'), (ALREADY_ON_MAIN, NOTED_AT, None),
    ]


def test_a_settled_landing_is_forgotten_across_a_restart(path: Path, clock: Clock) -> None:
    journal = UnsettledLandings(path, now=clock)
    journal.note(LANDED)
    kept = journal.note(ALREADY_ON_MAIN)

    journal.settled(LANDED)

    assert journal.all() == (kept,)
    assert (journal.holds(LANDED), journal.holds(ALREADY_ON_MAIN)) == (False, True)
    assert UnsettledLandings(path, now=clock).all() == (kept,)


def test_settling_an_unknown_landing_changes_nothing(path: Path, clock: Clock) -> None:
    journal = UnsettledLandings(path, now=clock)
    kept = journal.note(LANDED)

    journal.settled(ALREADY_ON_MAIN)

    assert journal.all() == (kept,)


def test_a_landing_noted_a_year_ago_is_still_listed(path: Path, clock: Clock) -> None:
    noted = UnsettledLandings(path, now=clock).note(LANDED)
    clock.at += timedelta(days=365)

    journal = UnsettledLandings(path, now=clock)

    assert journal.all() == (noted,)
    assert journal.age(noted) == timedelta(days=365)


def _with_unknown_kind(path: Path) -> None:
    """Rewrite the stored LANDED row so its kind is one this version does not know."""
    rows = json.loads(path.read_text())
    rows[LANDED.request_id]['value']['kind'] = 'teleported'
    path.write_text(json.dumps(rows))


def test_a_row_that_does_not_decode_is_dropped_and_named(
    path: Path, clock: Clock, caplog: pytest.LogCaptureFixture,
) -> None:
    before = UnsettledLandings(path, now=clock)
    before.note(LANDED)
    kept = before.note(ALREADY_ON_MAIN)
    _with_unknown_kind(path)
    journal = UnsettledLandings(path, now=clock)

    with caplog.at_level(logging.WARNING):
        listed = journal.all()

    assert listed == (kept,)
    assert LANDED.request_id in caplog.text
    assert UnsettledLandings(path, now=clock).all() == (kept,)


def test_noting_over_a_row_that_does_not_decode_notes_it_afresh(path: Path, clock: Clock) -> None:
    UnsettledLandings(path, now=clock).note(LANDED)
    _with_unknown_kind(path)
    clock.at += timedelta(minutes=5)

    noted = UnsettledLandings(path, now=clock).note(LANDED)

    assert (noted.landing, noted.noted_at) == (LANDED, clock.at)


def test_without_a_path_the_journal_works_in_memory(clock: Clock) -> None:
    journal = UnsettledLandings(None, now=clock)
    noted = journal.note(LANDED)
    assert journal.all() == (noted,)

    journal.settled(LANDED)

    assert journal.all() == ()


def test_a_projects_journal_lives_with_its_other_guards(tmp_path: Path, clock: Clock) -> None:
    UnsettledLandings.for_project(tmp_path, now=clock).note(LANDED)

    path = tmp_path / 'data' / 'orchestrator' / 'guards' / 'unsettled_landings.json'
    assert [u.landing for u in UnsettledLandings(path, now=clock).all()] == [LANDED]
