"""The capstone's anchor, found in main's first-parent history, and the capstone's progress since it (PRD A7.10)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from _scene_git import git
from _stage1_figures_fixtures import FixtureRepo, observed_pass_at, plain_pass_at
from _stage1_report_fixtures import PassSpec, observed_test

from orchestrator.verify_cache.observation_store import ObservationStore
from orchestrator.verify_cache.stage1.capstone_anchor import (
    ANCHOR_AFTER_LIVE,
    CAPSTONE_PASSES,
    CAPSTONE_WAIT,
    CONFIG_FILE,
    AnchorKind,
    AnchorUnreadable,
    CapstoneAnchor,
    NoAnchor,
    SwitchDay,
    anchor_line,
    capstone_progress,
    find_capstone_anchor,
)
from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD

pytestmark = pytest.mark.medium

COMMENT_ONLY = '# verify-cache-observe is coming as its own lane command\ngit:\n  offline_lane_commands: []\n'
LIVE = (
    'git:\n  offline_lane_commands:\n'
    '    - name: verify-cache-observe\n      command: orchestrator verify-cache observe-run\n'
)
COMMENT_DAY = datetime(2026, 12, 10, 9, 0, tzinfo=UTC)
#: 22:30 at UTC-5 is 03:30 UTC the next day: the live day is the merge's UTC date.
MERGE_AT = datetime(2026, 12, 12, 22, 30, tzinfo=timezone(timedelta(hours=-5)))
LIVE_DAY = date(2026, 12, 13)
GUARD = {HOME_SWITCH_GUARD: 'def test_masked():\n    pass\n'}


def _at(day: date, hour: int = 12) -> datetime:
    return datetime(day.year, day.month, day.day, hour, tzinfo=UTC)


@pytest.fixture
def repo(tmp_path: Path) -> FixtureRepo:
    return FixtureRepo.create(tmp_path)


def _main(repo: FixtureRepo) -> str:
    return git(repo.checkout, 'symbolic-ref', '--short', 'HEAD')


def _gone_live(repo: FixtureRepo) -> str:
    repo.commit_on_main_at({CONFIG_FILE: COMMENT_ONLY}, 'a comment names the entry', COMMENT_DAY)
    return repo.merge_on_main_at({CONFIG_FILE: LIVE}, 'Merge task/13326', MERGE_AT)


async def _anchor(repo: FixtureRepo) -> CapstoneAnchor:
    found = await find_capstone_anchor(repo.checkout, _main(repo))
    assert isinstance(found, CapstoneAnchor), found
    return found


class TestFindAnchor:
    @pytest.mark.asyncio
    async def test_observation_goes_live_on_the_merge_that_lands_the_entry_not_a_comment_naming_it(
        self, repo: FixtureRepo,
    ) -> None:
        merge = _gone_live(repo)

        anchor = await _anchor(repo)

        assert anchor.observation_live is not None
        assert (anchor.observation_live.commit, anchor.observation_live.day) == (merge, LIVE_DAY)

    @pytest.mark.asyncio
    async def test_without_the_home_switch_the_anchor_is_21_days_after_observation_went_live(
        self, repo: FixtureRepo,
    ) -> None:
        _gone_live(repo)

        anchor = await _anchor(repo)

        assert (anchor.day, anchor.kind, anchor.home_switch) == (
            LIVE_DAY + ANCHOR_AFTER_LIVE, AnchorKind.AFTER_OBSERVATION_LIVE, None,
        )
        assert anchor.both_switches_in is False

    @pytest.mark.asyncio
    async def test_a_home_switch_landing_first_is_the_anchor_with_both_switches_in(self, repo: FixtureRepo) -> None:
        _gone_live(repo)
        guard_merge = repo.merge_on_main_at(GUARD, 'Merge the home switch', _at(LIVE_DAY + timedelta(days=5)))

        anchor = await _anchor(repo)

        assert (anchor.day, anchor.kind) == (LIVE_DAY + timedelta(days=5), AnchorKind.HOME_SWITCH)
        assert anchor.home_switch is not None and anchor.home_switch.commit == guard_merge
        assert anchor.both_switches_in is True

    @pytest.mark.asyncio
    async def test_a_home_switch_landing_after_21_days_leaves_the_anchor_after_observation_went_live(
        self, repo: FixtureRepo,
    ) -> None:
        _gone_live(repo)
        repo.merge_on_main_at(GUARD, 'Merge the home switch', _at(LIVE_DAY + timedelta(days=30)))

        anchor = await _anchor(repo)

        assert (anchor.day, anchor.kind) == (LIVE_DAY + ANCHOR_AFTER_LIVE, AnchorKind.AFTER_OBSERVATION_LIVE)
        assert anchor.home_switch is not None
        assert anchor.both_switches_in is False

    @pytest.mark.asyncio
    async def test_with_neither_switch_there_is_no_anchor(self, repo: FixtureRepo) -> None:
        repo.commit_on_main_at({CONFIG_FILE: COMMENT_ONLY}, 'a comment names the entry', COMMENT_DAY)

        found = await find_capstone_anchor(repo.checkout, _main(repo))

        assert isinstance(found, NoAnchor)
        assert 'no anchor yet' in anchor_line(found)

    @pytest.mark.asyncio
    async def test_a_main_ref_git_cannot_resolve_is_unreadable(self, repo: FixtureRepo) -> None:
        found = await find_capstone_anchor(repo.checkout, 'no-such-branch')

        assert isinstance(found, AnchorUnreadable)
        assert 'no-such-branch' in found.error


class TestAnchorLine:
    @pytest.mark.asyncio
    async def test_the_line_names_the_anchor_that_applies_and_whether_both_switches_were_in(
        self, repo: FixtureRepo,
    ) -> None:
        _gone_live(repo)
        after_live = anchor_line(await _anchor(repo))
        repo.merge_on_main_at(GUARD, 'Merge the home switch', _at(LIVE_DAY + timedelta(days=2)))
        home = anchor_line(await _anchor(repo))

        assert str(LIVE_DAY + ANCHOR_AFTER_LIVE) in after_live
        assert 'not taken with both test-environment switches in' in after_live
        assert str(LIVE_DAY + timedelta(days=2)) in home
        assert 'home switch' in home
        assert 'taken with both test-environment switches in' in home
        assert 'not taken' not in home


def _anchor_on(day: date) -> CapstoneAnchor:
    return CapstoneAnchor(day, AnchorKind.AFTER_OBSERVATION_LIVE, None, SwitchDay('c' * 40, day - ANCHOR_AFTER_LIVE))


ANCHOR_DAY = date(2027, 1, 3)
ANCHOR_START = datetime(2027, 1, 3, tzinfo=UTC)
USABLE = PassSpec(observations={'alpha': [observed_test('tests/test_t.py::test_t')]})


def _store_with(tmp_path: Path, usable_since: int) -> ObservationStore:
    store = ObservationStore(tmp_path / 'store')
    for n in range(usable_since):
        observed_pass_at(store, USABLE, 'a' * 40, ANCHOR_START + timedelta(hours=n))
    return store


class TestProgress:
    def test_ready_only_with_fourteen_days_gone_and_ten_usable_observed_passes_since(self, tmp_path: Path) -> None:
        store = _store_with(tmp_path, CAPSTONE_PASSES)
        due = ANCHOR_START + CAPSTONE_WAIT

        ready = capstone_progress(_anchor_on(ANCHOR_DAY), store.passes(), due)
        early = capstone_progress(_anchor_on(ANCHOR_DAY), store.passes(), due - timedelta(seconds=1))

        assert (ready.ready, ready.due, ready.passes_since) == (True, due, CAPSTONE_PASSES)
        assert ready.anchor.day == ANCHOR_DAY
        assert (early.ready, early.passes_since) == (False, CAPSTONE_PASSES)

    def test_plain_unusable_and_earlier_observed_passes_are_not_counted(self, tmp_path: Path) -> None:
        store = _store_with(tmp_path, CAPSTONE_PASSES - 1)
        plain_pass_at(store, 'a' * 40, ANCHOR_START + timedelta(days=1), ['alpha'])
        observed_pass_at(
            store, PassSpec(observations=USABLE.observations, incomplete=frozenset({'alpha'})), 'a' * 40,
            ANCHOR_START + timedelta(days=2),
        )
        observed_pass_at(store, USABLE, 'a' * 40, ANCHOR_START - timedelta(seconds=1))

        progress = capstone_progress(_anchor_on(ANCHOR_DAY), store.passes(), ANCHOR_START + 20 * CAPSTONE_WAIT)

        assert (progress.ready, progress.passes_since) == (False, CAPSTONE_PASSES - 1)
