"""What a test may rely on of the process it runs in (``df_test_environment``): today its
working directory (plans/verify-result-cache-prd-a7-per-test.md A7.7, leaf W1).

The switch and the working-directory context manager are pure seams tested here directly.
"""
from __future__ import annotations

import os
from pathlib import Path

import pytest

from df_test_environment import TEMP_WORKDIR_ENV, temp_workdir, temp_workdir_requested


def test_the_switch_is_the_variable_the_census_sets() -> None:
    assert TEMP_WORKDIR_ENV == 'DF_TEST_TEMP_WORKDIR'


@pytest.mark.parametrize(('environ', 'requested'), [
    ({}, False),
    ({'DF_TEST_TEMP_WORKDIR': '0'}, False),
    ({'DF_TEST_TEMP_WORKDIR': '1'}, True),
])
def test_the_switch_reads_0_and_1(environ: dict[str, str], requested: bool) -> None:
    assert temp_workdir_requested(environ) is requested


@pytest.mark.parametrize('value', ['yes', 'true', ''])
def test_the_switch_refuses_any_other_value(value: str) -> None:
    with pytest.raises(pytest.UsageError) as refused:
        temp_workdir_requested({TEMP_WORKDIR_ENV: value})
    assert 'DF_TEST_TEMP_WORKDIR' in str(refused.value)
    assert repr(value) in str(refused.value)


def test_the_body_runs_in_a_fresh_empty_directory_under_the_parent(tmp_path: Path) -> None:
    before = Path.cwd()
    with temp_workdir(tmp_path) as workdir:
        assert Path.cwd().resolve() == workdir.resolve()
        assert workdir.parent == tmp_path
        assert workdir.is_dir()
        assert list(workdir.iterdir()) == []
    assert Path.cwd() == before


def test_each_entry_gets_its_own_directory(tmp_path: Path) -> None:
    with temp_workdir(tmp_path) as first:
        pass
    with temp_workdir(tmp_path) as second:
        pass
    assert first != second


def test_a_body_that_changes_directory_still_ends_where_it_started(tmp_path: Path) -> None:
    before = Path.cwd()
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir()
    with temp_workdir(tmp_path):
        os.chdir(elsewhere)
    assert Path.cwd() == before


def test_a_body_that_raises_still_ends_where_it_started(tmp_path: Path) -> None:
    before = Path.cwd()
    with pytest.raises(RuntimeError, match='body failed'), temp_workdir(tmp_path):
        raise RuntimeError('body failed')
    assert Path.cwd() == before
