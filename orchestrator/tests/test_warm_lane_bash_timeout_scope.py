"""The warm-lane bash driver's pytest-timeout budget covers only the test function.

``test_warm_lane_bash_suite.py`` kills a bash suite at ``SUBPROC_TIMEOUT`` and
fails its item.  That failure must reach the report as one failed item however
long pytest takes to format it, so the driver's timeout mark must not time
pytest's own report phase.  The driver is read by AST, never imported: a test
file never imports another, and the driver asserts at module scope.
"""
from __future__ import annotations

import ast
import tomllib
from pathlib import Path

import pytest
from _orch_helpers import ORCH_PYPROJECT
from _probe_session import run_probe_session
from shared.pytest_mark_grammar import marker_name, pytestmark_elements

_DRIVER = Path(__file__).resolve().with_name('test_warm_lane_bash_suite.py')

_PROBE_BUDGET_SECS = 2
_PROBE_REPORT_DELAY_SECS = 6


def _driver_timeout_keywords() -> dict[str, object]:
    tree = ast.parse(_DRIVER.read_text(), filename=str(_DRIVER))
    timeout_marks = [
        element for element in pytestmark_elements(tree.body)
        if isinstance(element, ast.Call) and marker_name(element) == 'timeout'
    ]
    assert len(timeout_marks) == 1, (
        f'{_DRIVER} must carry exactly one pytest.mark.timeout(...) call in its '
        f'module-level pytestmark; found {len(timeout_marks)}'
    )
    keywords: dict[str, object] = {}
    for keyword in timeout_marks[0].keywords:
        source = ast.unparse(keyword)
        if keyword.arg is None:
            raise AssertionError(f'{_DRIVER}: a ** splat in the timeout mark is unreadable: {source}')
        if keyword.arg == 'timeout':
            continue
        try:
            keywords[keyword.arg] = ast.literal_eval(keyword.value)
        except ValueError as exc:
            raise AssertionError(f'{_DRIVER}: timeout-mark keyword is not a literal: {source}') from exc
    return keywords


def test_the_bash_items_timeout_covers_only_the_test_function() -> None:
    assert _driver_timeout_keywords().get('func_only') is True, (
        f'{_DRIVER.name}: the timeout mark must set func_only=True. Without it the '
        'alarm also covers pytest report formatting, so under load it can fire while '
        "pytest formats the kill path's failure, killing the xdist worker with "
        'INTERNALERROR instead of failing the item. Proof: '
        'test_a_failure_slower_to_report_than_the_budget_is_still_one_failed_item.'
    )


_SLOW_REPORT_CONFTEST = f'''\
import time

import pytest


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    if call.when == 'call':
        time.sleep({_PROBE_REPORT_DELAY_SECS})
    return (yield)
'''


def _ini_timeout_method() -> str:
    ini = tomllib.loads(ORCH_PYPROJECT.read_text())['tool']['pytest']['ini_options']
    return ini['timeout_method']


@pytest.mark.large
@pytest.mark.timing(
    reason='the pytest-timeout alarm firing during report formatting is the behaviour under test',
)
def test_a_failure_slower_to_report_than_the_budget_is_still_one_failed_item(
    tmp_path: Path,
) -> None:
    probe_dir = tmp_path / 'probe'
    probe_dir.mkdir()
    (probe_dir / 'conftest.py').write_text(_SLOW_REPORT_CONFTEST)
    mark_keywords = {**_driver_timeout_keywords(), 'timeout': _PROBE_BUDGET_SECS}
    rendered = ', '.join(f'{name}={value!r}' for name, value in mark_keywords.items())
    probe_test = probe_dir / 'test_slow_to_report.py'
    probe_test.write_text(
        'import pytest\n\n'
        f'pytestmark = pytest.mark.timeout({rendered})\n\n\n'
        'def test_fails_at_once():\n'
        "    pytest.fail('the kill path failed this item')\n"
    )

    run = run_probe_session(
        probe_test, basetemp=tmp_path / 'basetemp', kill_secs=60, backstop_secs=240,
        cwd=probe_dir,
        extra=(f'--confcutdir={probe_dir}', f'--timeout-method={_ini_timeout_method()}'),
    )

    output = f'--- stdout ---\n{run.stdout[-3000:]}\n--- stderr ---\n{run.stderr[-2000:]}'
    assert run.returncode == pytest.ExitCode.TESTS_FAILED, output
    assert '1 failed' in run.stdout, output
    assert 'INTERNALERROR' not in run.stdout, output
    assert 'INTERNALERROR' not in run.stderr, output
