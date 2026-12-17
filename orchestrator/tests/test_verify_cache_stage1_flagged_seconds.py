"""The memo of an older observed pass's flagged seconds, one file per pass, as the stage-1 report keeps it."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.stage1.flagged_seconds import MEMO_FORMAT, FlaggedSecondsMemo

PASS = '20261216T135716-b926db'
OTHER_PASS = '20261217T104053-69ef5e'
ONE = TestRef('alpha', 'tests/test_a.py::test_one')
TWO = TestRef('alpha', 'tests/test_a.py::test_two')
BETA = TestRef('beta', 'tests/test_b.py::test_b')


@pytest.fixture
def memo(tmp_path: Path) -> FlaggedSecondsMemo:
    return FlaggedSecondsMemo(tmp_path / 'memo')


def _file(memo: FlaggedSecondsMemo, pass_name: str) -> Path:
    return memo.directory / f'{pass_name}.json'


class TestKeepAndHeld:
    def test_kept_seconds_are_held_back_equal(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5, TWO: 0.25})
        assert memo.held(PASS, 'alpha') == {ONE: 2.5, TWO: 0.25}

    def test_an_empty_mapping_is_held_as_empty_not_as_absent(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {})
        assert memo.held(PASS, 'alpha') == {}

    def test_keeping_a_second_module_of_a_pass_leaves_the_first_held(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5})
        memo.keep(PASS, 'beta', {BETA: 4.0})
        assert memo.held(PASS, 'alpha') == {ONE: 2.5}
        assert memo.held(PASS, 'beta') == {BETA: 4.0}

    def test_passes_are_held_apart(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5})
        memo.keep(OTHER_PASS, 'alpha', {ONE: 7.0})
        assert memo.held(PASS, 'alpha') == {ONE: 2.5}
        assert memo.held(OTHER_PASS, 'alpha') == {ONE: 7.0}


class TestNothingHeld:
    def test_a_pass_never_kept_holds_nothing(self, memo: FlaggedSecondsMemo) -> None:
        assert memo.held(PASS, 'alpha') is None

    def test_a_module_never_kept_of_a_kept_pass_holds_nothing(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5})
        assert memo.held(PASS, 'beta') is None

    def test_a_file_that_is_not_json_holds_nothing_and_the_next_keep_overwrites_it(
        self, memo: FlaggedSecondsMemo,
    ) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5})
        _file(memo, PASS).write_text('not json\n')
        assert memo.held(PASS, 'alpha') is None
        memo.keep(PASS, 'beta', {BETA: 4.0})
        assert memo.held(PASS, 'beta') == {BETA: 4.0}
        assert memo.held(PASS, 'alpha') is None

    def test_a_file_of_another_format_holds_nothing(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5})
        path = _file(memo, PASS)
        payload = json.loads(path.read_text())
        payload['format'] = MEMO_FORMAT + 1
        path.write_text(json.dumps(payload))
        assert memo.held(PASS, 'alpha') is None


class TestPrune:
    def test_prune_deletes_every_pass_not_named_and_keeps_the_named_ones(self, memo: FlaggedSecondsMemo) -> None:
        memo.keep(PASS, 'alpha', {ONE: 2.5})
        memo.keep(OTHER_PASS, 'alpha', {ONE: 7.0})
        memo.prune({OTHER_PASS})
        assert not _file(memo, PASS).exists()
        assert memo.held(PASS, 'alpha') is None
        assert memo.held(OTHER_PASS, 'alpha') == {ONE: 7.0}

    def test_pruning_a_directory_that_does_not_exist_is_not_an_error(self, memo: FlaggedSecondsMemo) -> None:
        memo.prune({PASS})
        assert not memo.directory.exists()
