"""What a test may rely on of its home and git configuration (``df_test_environment``):
behind DF_TEST_EMPTY_HOME, an empty home directory and a masked git configuration for every
test session (plans/verify-result-cache-prd-a7-per-test.md A7.7, leaf H1).

The switch and the toolchain lookup are pure seams tested here directly. The session mask is
driven through in-process inner sessions (``medium``), so row 47 runs in the merge gate; only
the ``uv run`` check spawns a nested session (``large``), because it must inherit the real
environment.
"""
from __future__ import annotations

import pytest

from df_test_environment import EMPTY_HOME_ENV, empty_home_requested


@pytest.mark.parametrize(('environ', 'requested'), [
    ({}, False),
    ({'DF_TEST_EMPTY_HOME': '0'}, False),
    ({'DF_TEST_EMPTY_HOME': '1'}, True),
])
def test_the_switch_reads_0_and_1(environ: dict[str, str], requested: bool) -> None:
    assert empty_home_requested(environ) is requested


@pytest.mark.parametrize('value', ['yes', 'true', ''])
def test_the_switch_refuses_any_other_value(value: str) -> None:
    with pytest.raises(pytest.UsageError) as refused:
        empty_home_requested({EMPTY_HOME_ENV: value})
    assert 'DF_TEST_EMPTY_HOME' in str(refused.value)
    assert repr(value) in str(refused.value)
