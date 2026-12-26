"""The task selector's governor: the demotion that caps an `on` selector at log, and its resume (task 8396)."""
from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import pytest

from orchestrator.task_selector_governor import (
    Demotion,
    DemotionStore,
    ResumeRefused,
    effective_mode,
)
from orchestrator.verify_selection import SelectorMode

_NOW = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)
_METRICS = {'escapes_per_100_landings': [12.5, 11.0], 'threshold': 10.0}


@pytest.fixture
def store(tmp_path) -> DemotionStore:
    return DemotionStore(tmp_path / 'runs.db')


class TestDemotionStore:
    def test_nothing_is_demoted_initially(self, store):
        assert store.active() is None

    def test_a_demotion_reads_back_with_its_reason_metrics_and_time(self, store):
        assert store.demote('escapes', _METRICS, _NOW) is True

        assert store.active() == Demotion(demoted_at=_NOW, reason='escapes', metrics=_METRICS)

    def test_a_demotion_survives_a_new_store_on_the_same_file(self, tmp_path):
        DemotionStore(tmp_path / 'runs.db').demote('recall', {}, _NOW)

        demotion = DemotionStore(tmp_path / 'runs.db').active()

        assert demotion is not None
        assert demotion.reason == 'recall'

    def test_a_second_demotion_while_one_is_active_keeps_the_first(self, store):
        store.demote('escapes', _METRICS, _NOW)

        assert store.demote('drift', {}, _NOW + timedelta(hours=1)) is False

        assert store.active() == Demotion(demoted_at=_NOW, reason='escapes', metrics=_METRICS)

    def test_resume_before_the_minimum_days_is_refused_naming_both_times(self, store):
        store.demote('escapes', _METRICS, _NOW)

        refusal = store.resume(_NOW + timedelta(days=2, hours=23), min_days=3)

        assert refusal == ResumeRefused(demoted_at=_NOW, earliest_resume=_NOW + timedelta(days=3))
        assert _NOW.isoformat() in str(refusal)
        assert (_NOW + timedelta(days=3)).isoformat() in str(refusal)
        assert store.active() is not None

    def test_resume_after_the_minimum_days_clears_the_demotion(self, store):
        store.demote('escapes', _METRICS, _NOW)

        assert store.resume(_NOW + timedelta(days=3), min_days=3) is True

        assert store.active() is None

    def test_a_cleared_demotion_lets_a_new_one_be_written(self, store):
        store.demote('escapes', _METRICS, _NOW)
        store.resume(_NOW + timedelta(days=3), min_days=3)

        assert store.demote('drift', {}, _NOW + timedelta(days=4)) is True

        demotion = store.active()
        assert demotion is not None
        assert demotion.reason == 'drift'

    def test_resume_with_nothing_demoted_succeeds(self, store):
        assert store.resume(_NOW, min_days=3) is True

    def test_a_naive_time_is_refused(self, store):
        with pytest.raises(ValueError, match='timezone'):
            store.demote('escapes', {}, datetime(2026, 12, 26, 9, 0))


class TestStoreFailure:
    """A database path that is a directory cannot be opened: every entry point logs and degrades."""

    @pytest.fixture
    def broken(self, tmp_path) -> DemotionStore:
        directory = tmp_path / 'runs.db'
        directory.mkdir()
        return DemotionStore(directory)

    def test_active_is_none(self, broken, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            assert broken.active() is None
        assert 'runs.db' in caplog.text

    def test_demote_is_false(self, broken, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            assert broken.demote('escapes', {}, _NOW) is False
        assert 'runs.db' in caplog.text

    def test_resume_is_false(self, broken, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            assert broken.resume(_NOW, min_days=0) is False
        assert 'runs.db' in caplog.text


class TestEffectiveMode:
    _DEMOTION = Demotion(demoted_at=_NOW, reason='escapes', metrics={})

    def test_an_active_demotion_caps_on_at_log(self):
        assert effective_mode(SelectorMode.ON, self._DEMOTION) is SelectorMode.LOG

    def test_on_without_a_demotion_stays_on(self):
        assert effective_mode(SelectorMode.ON, None) is SelectorMode.ON

    @pytest.mark.parametrize('configured', [SelectorMode.LOG, SelectorMode.OFF])
    @pytest.mark.parametrize('demotion', [None, _DEMOTION], ids=['none', 'demoted'])
    def test_log_and_off_are_unchanged(self, configured, demotion):
        assert effective_mode(configured, demotion) is configured
