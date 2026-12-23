"""shared.pytest_timeout_delivery, through in-process inner pytest sessions.

Each inner session arms the plugin from its own conftest, as a test root does,
and runs under ``timeout_method = signal``. A spinning sibling task, a spinning
``call_soon`` callback, or a sync ``except BaseException`` makes the alarm land
outside the test's own coroutine deterministically: the main thread is
executing that spin when SIGALRM arrives, whatever the host load.

The inner session re-arms SIGALRM in this process, so ``_keep_outer_alarm``
restores the outer test's own hang guard afterwards.
"""

from __future__ import annotations

import signal
from collections.abc import Iterator
from pathlib import Path

import pytest

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timing(reason="pytest-timeout's alarm delivery is the behaviour under test"),
]
pytest_plugins = ('pytester',)

_ARMING_CONFTEST = (
    'from shared.pytest_timeout_delivery import arm_timeout_delivery\n'
    '\n'
    '\n'
    'def pytest_configure(config):\n'
    '    arm_timeout_delivery(config)\n'
)
_INI = (
    '[pytest]\n'
    'asyncio_mode = auto\n'
    'asyncio_default_fixture_loop_scope = function\n'
    'timeout_method = signal\n'
)
_ALARM_BUDGET = 0.5
_UNHURRIED_BUDGET = 60
_TIMEOUT_VERDICT = '* test_inner.py::* - Failed: Timeout (>*'
_SIBLING_SPIN = (
    'async def spin_a_sibling():\n'
    '    released = asyncio.Event()\n'
    '\n'
    '    async def spin():\n'
    '        try:\n'
    '            while True:\n'
    '                pass\n'
    '        finally:\n'
    '            released.set()\n'
    '\n'
    '    asyncio.create_task(spin())\n'
    '    await released.wait()\n'
    '\n'
    '\n'
)


@pytest.fixture(autouse=True)
def _keep_outer_alarm() -> Iterator[None]:
    handler = signal.getsignal(signal.SIGALRM)
    delay, interval = signal.getitimer(signal.ITIMER_REAL)
    yield
    signal.signal(signal.SIGALRM, handler)
    signal.setitimer(signal.ITIMER_REAL, delay, interval)


@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    pytester.makeconftest(_ARMING_CONFTEST)
    pytester.makeini(_INI)
    return pytester


def _module(marker: Path, body: str, budget: float = _ALARM_BUDGET) -> str:
    return (
        'import asyncio\nimport pathlib\n\nimport pytest\n\n'
        f'MARKER = pathlib.Path({str(marker)!r})\n'
        f'pytestmark = pytest.mark.timeout({budget})\n\n\n'
        f'{body}\n'
    )


def _assert_timed_out(result: pytest.RunResult) -> None:
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines([_TIMEOUT_VERDICT])


def test_an_alarm_landing_in_a_sibling_task_fails_the_test_as_a_timeout(
    inner: pytest.Pytester, tmp_path: Path,
) -> None:
    marker = tmp_path / 'resumed'
    inner.makepyfile(test_inner=_module(marker, (
        'async def test_sibling_spins():\n'
        '    released = asyncio.Event()\n'
        '\n'
        '    async def spin():\n'
        '        try:\n'
        '            while True:\n'
        '                pass\n'
        '        finally:\n'
        '            released.set()\n'
        '\n'
        '    task = asyncio.create_task(spin())\n'
        '    await released.wait()\n'
        '    MARKER.touch()\n'
        '    assert task.done()\n'
    )))
    _assert_timed_out(inner.runpytest_inprocess())
    assert not marker.exists()


def test_an_alarm_landing_in_a_loop_callback_fails_the_test_as_a_timeout(
    inner: pytest.Pytester, tmp_path: Path,
) -> None:
    marker = tmp_path / 'resumed'
    inner.makepyfile(test_inner=_module(marker, (
        'async def test_callback_spins():\n'
        '    released = asyncio.Event()\n'
        '\n'
        '    def spin():\n'
        '        try:\n'
        '            while True:\n'
        '                pass\n'
        '        finally:\n'
        '            released.set()\n'
        '\n'
        '    asyncio.get_running_loop().call_soon(spin)\n'
        '    await released.wait()\n'
        '    MARKER.touch()\n'
    )))
    _assert_timed_out(inner.runpytest_inprocess())
    assert not marker.exists()


def test_an_alarm_swallowed_by_sync_code_under_test_still_fails_the_test_as_a_timeout(
    inner: pytest.Pytester, tmp_path: Path,
) -> None:
    inner.makepyfile(test_inner=_module(tmp_path / 'unused', (
        'def test_swallows():\n'
        '    try:\n'
        '        while True:\n'
        '            pass\n'
        '    except BaseException:\n'
        '        pass\n'
    )))
    _assert_timed_out(inner.runpytest_inprocess())


def test_an_alarm_landing_in_the_selector_fails_the_test_once_as_a_timeout(
    inner: pytest.Pytester, tmp_path: Path,
) -> None:
    inner.makepyfile(test_inner=_module(tmp_path / 'unused', (
        'async def test_waits_forever():\n'
        '    await asyncio.Event().wait()\n'
    )))
    _assert_timed_out(inner.runpytest_inprocess())


def test_an_alarm_landing_in_a_fixture_setup_errors_the_test_as_a_timeout(
    inner: pytest.Pytester, tmp_path: Path,
) -> None:
    marker = tmp_path / 'ran'
    inner.makepyfile(test_inner=_module(marker, _SIBLING_SPIN + (
        '@pytest.fixture\n'
        'async def spun():\n'
        '    await spin_a_sibling()\n'
        '    yield\n'
        '\n'
        '\n'
        'async def test_after_a_spinning_setup(spun):\n'
        '    MARKER.touch()\n'
    )))
    result = inner.runpytest_inprocess()
    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines([_TIMEOUT_VERDICT])
    assert not marker.exists()


def test_an_alarm_landing_in_a_fixture_teardown_errors_the_test_as_a_timeout(
    inner: pytest.Pytester, tmp_path: Path,
) -> None:
    marker = tmp_path / 'resumed'
    inner.makepyfile(test_inner=_module(marker, _SIBLING_SPIN + (
        '@pytest.fixture\n'
        'async def spun():\n'
        '    yield\n'
        '    await spin_a_sibling()\n'
        '    MARKER.touch()\n'
        '\n'
        '\n'
        'async def test_before_a_spinning_teardown(spun):\n'
        '    pass\n'
    )))
    result = inner.runpytest_inprocess()
    result.assert_outcomes(passed=1, errors=1)
    result.stdout.fnmatch_lines([_TIMEOUT_VERDICT])
    assert not marker.exists()


@pytest.mark.parametrize('stop', ['raise KeyboardInterrupt', 'pytest.exit("operator stop")'])
def test_a_session_ending_exception_after_a_swallowed_alarm_still_ends_the_session(
    inner: pytest.Pytester, tmp_path: Path, stop: str,
) -> None:
    marker = tmp_path / 'later_test_ran'
    inner.makepyfile(test_inner=_module(marker, (
        'def test_stopped():\n'
        '    try:\n'
        '        while True:\n'
        '            pass\n'
        '    except BaseException:\n'
        '        pass\n'
        f'    {stop}\n'
        '\n'
        '\n'
        'def test_later():\n'
        '    MARKER.touch()\n'
    )))
    result = inner.runpytest_inprocess(no_reraise_ctrlc=True)
    assert result.ret == pytest.ExitCode.INTERRUPTED
    assert not marker.exists()


def test_a_test_inside_its_budget_passes(inner: pytest.Pytester, tmp_path: Path) -> None:
    inner.makepyfile(test_inner=_module(tmp_path / 'unused', (
        'async def test_fast():\n'
        '    await asyncio.sleep(0)\n'
    ), budget=_UNHURRIED_BUDGET))
    inner.runpytest_inprocess().assert_outcomes(passed=1)
