"""Loop-safe delivery of pytest-timeout's signal-method alarm.

pytest-timeout raises its ``Failed`` from the SIGALRM handler in whatever frame
the main thread is running. In an asyncio test that is often a sibling task's
step or a plain loop callback, and asyncio's ``Task`` and ``Handle`` catch
BaseException there: the timeout becomes that task's unretrieved exception, and
the test runs on with its one alarm spent (task 13477). It then hangs on the
dead task, or passes with its body resumed after the timeout.

This plugin takes over pytest-timeout's ``pytest_timeout_set_timer`` /
``pytest_timeout_cancel_timer`` hooks for the signal method on the main thread.
Its handler records the alarm and stops the running loop before delegating to
pytest-timeout's own handler. Stopping is public API that never raises into loop
internals, so the loop returns at the end of its iteration wherever the raise
landed. Because the raise itself can still be swallowed, the verdict is enforced
at the end of the setup, call or teardown phase: once the alarm has fired, the
phase fails with pytest-timeout's own message whatever it raised or returned.

The signal-vs-thread trade is decided in tests/scripts/test_timeout_method_policy.py.
A root arms this from its tests/conftest.py ``pytest_configure`` with
``arm_timeout_delivery(config)``.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import threading
from collections.abc import Generator
from typing import Any

import pytest
import pytest_timeout

__all__ = ['PLUGIN_NAME', 'arm_timeout_delivery']

PLUGIN_NAME = 'shared-pytest-timeout-delivery'

_ARMED = pytest.StashKey[bool]()
_FIRED_TIMEOUT = pytest.StashKey[float]()


def arm_timeout_delivery(config: pytest.Config) -> None:
    if not config.pluginmanager.has_plugin(PLUGIN_NAME):
        config.pluginmanager.register(_TimeoutDelivery(), PLUGIN_NAME)


def _stop_running_loop() -> None:
    with contextlib.suppress(RuntimeError):
        asyncio.get_running_loop().stop()


def _fire(item: pytest.Item, settings: Any) -> None:
    __tracebackhide__ = True
    if not settings.disable_debugger_detection and pytest_timeout.is_debugging():
        return
    item.stash[_FIRED_TIMEOUT] = settings.timeout
    _stop_running_loop()
    pytest_timeout.timeout_sigalrm(item, settings)


def _enforce_fired_timeout(item: pytest.Item) -> Generator[None, Any, Any]:
    try:
        result = yield
    except BaseException as exc:
        message = _pop_fired_message(item)
        if message is None or _is_timeout_failure(exc, message):
            raise
        raise pytest.fail.Exception(message, pytrace=True) from exc
    message = _pop_fired_message(item)
    if message is not None:
        pytest.fail(message)
    return result


def _pop_fired_message(item: pytest.Item) -> str | None:
    timeout = item.stash.get(_FIRED_TIMEOUT, None)
    if timeout is None:
        return None
    del item.stash[_FIRED_TIMEOUT]
    return pytest_timeout.PYTEST_FAILURE_MESSAGE % timeout


def _is_timeout_failure(exc: BaseException, message: str) -> bool:
    return isinstance(exc, pytest.fail.Exception) and str(exc) == message


class _TimeoutDelivery:
    @pytest.hookimpl(tryfirst=True, optionalhook=True)
    def pytest_timeout_set_timer(self, item: pytest.Item, settings: Any) -> bool | None:
        if settings.method != 'signal' or threading.current_thread() is not threading.main_thread():
            return None

        def handler(signum: int, frame: object) -> None:
            __tracebackhide__ = True
            _fire(item, settings)

        signal.signal(signal.SIGALRM, handler)
        signal.setitimer(signal.ITIMER_REAL, settings.timeout)
        item.stash[_ARMED] = True
        return True

    @pytest.hookimpl(tryfirst=True, optionalhook=True)
    def pytest_timeout_cancel_timer(self, item: pytest.Item) -> bool | None:
        if not item.stash.get(_ARMED, False):
            return None
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        del item.stash[_ARMED]
        return True

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_setup(self, item: pytest.Item) -> Generator[None, Any, Any]:
        return (yield from _enforce_fired_timeout(item))

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_call(self, item: pytest.Item) -> Generator[None, Any, Any]:
        return (yield from _enforce_fired_timeout(item))

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_teardown(self, item: pytest.Item) -> Generator[None, Any, Any]:
        return (yield from _enforce_fired_timeout(item))
