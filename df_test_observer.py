"""The function tracer: which first-party functions each test item ran, recorded on the
interpreter's monitoring hook (``sys.monitoring``, PEP 669); leaf O2 of
plans/verify-result-cache-prd-a7-per-test.md.

``arm`` takes a monitoring tool id for one pytest session. Each item opens a window,
and so does each setup or teardown of a fixture scoped wider than a test while it
runs during an item. The monitoring callbacks add each code object that starts to
run to the window on top. When the item ends its windows are frozen into an
``ItemFunctions``, which ``FunctionTracer.take`` drains. A code object is named only then, lexically, so the
tracer makes no filesystem call once armed. Importing this module has no side effect.
"""
from __future__ import annotations

import functools
import operator
import os
import sys
import threading
from collections.abc import Callable, Generator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import CodeType, FrameType, MappingProxyType
from typing import Any

import pytest

TOOL_NAME = PLUGIN_NAME = 'df-test-observer'
#: The monitoring tool ids sys.monitoring leaves unnamed: the named ones stay free for the tools that expect them.
TOOL_IDS = (3, 4)

#: The code objects a window saw, keyed by identity: equal code objects from two files must both stay.
_Codes = dict[int, CodeType]


@dataclass(frozen=True)
class FunctionId:
    """A first-party function: its repository-relative POSIX path, qualified name and def line."""

    path: str
    qualname: str
    firstlineno: int


class Phase(StrEnum):
    SETUP = 'setup'
    TEARDOWN = 'teardown'


@dataclass(frozen=True)
class FixtureWork:
    """One phase of a fixture scoped wider than a test, by pytest's baseid and argname."""

    baseid: str
    argname: str
    scope: str
    phase: Phase


@dataclass(frozen=True)
class ItemFunctions:
    """What one test item ran, by pytest's rootdir-relative node id: its own functions, those on
    other threads' stacks when it started, and each wider fixture's work done during it."""

    nodeid: str
    functions: frozenset[FunctionId]
    thread_functions: frozenset[FunctionId]
    fixtures: Mapping[FixtureWork, frozenset[FunctionId]]


@dataclass(frozen=True)
class NotObserving:
    """The tracer did not start, and why."""

    reason: str


def arm(config: pytest.Config, repo_root: str | os.PathLike[str]) -> FunctionTracer | NotObserving:
    """Start tracing first-party code under *repo_root* for *config*'s session, until its cleanup.
    When it cannot start, nothing stays taken or registered, and one stderr line says why."""
    if config.pluginmanager.has_plugin(PLUGIN_NAME):
        return _not_observing(f'this session already has a {PLUGIN_NAME} plugin, which keeps observing')
    monitoring: Any = getattr(sys, 'monitoring', None)
    if monitoring is None:
        return _not_observing('this interpreter has no sys.monitoring')
    free = [tool for tool in TOOL_IDS if monitoring.get_tool(tool) is None]
    if not free:
        held = ', '.join(f'{tool} is held by {monitoring.get_tool(tool)!r}' for tool in TOOL_IDS)
        return _not_observing(f'no monitoring tool id of {TOOL_IDS} is free: {held}')
    tracer = FunctionTracer(monitoring, free[0], _FirstParty(repo_root))
    try:
        tracer._start()
    except (ValueError, RuntimeError) as exc:
        return _not_observing(f'sys.monitoring refused tool id {free[0]}: {type(exc).__name__}: {exc}')
    config.pluginmanager.register(tracer, PLUGIN_NAME)
    config.add_cleanup(tracer.stop)
    return tracer


def _not_observing(reason: str) -> NotObserving:
    print(f'{PLUGIN_NAME}: not observing: {reason}', file=sys.stderr)
    return NotObserving(reason)


class FunctionTracer:
    """The armed tracer, registered with pytest under PLUGIN_NAME."""

    def __init__(self, monitoring: Any, tool_id: int, first_party: _FirstParty) -> None:
        self._monitoring = monitoring
        self._tool_id = tool_id
        self._first_party = first_party
        self._disable = monitoring.DISABLE
        events = monitoring.events
        self._callbacks: Mapping[int, Callable[..., object]] = MappingProxyType({
            events.PY_START: self._on_start, events.PY_RESUME: self._on_start, events.PY_THROW: self._on_throw,
        })
        self._current: _Codes | None = None
        self._item: _OpenItem | None = None
        self._finished: list[ItemFunctions] = []
        self._armed = False

    def take(self) -> tuple[ItemFunctions, ...]:
        """Every item finished since the last take, in the order they finished."""
        finished, self._finished = tuple(self._finished), []
        return finished

    def stop(self) -> None:
        """Release the tool id and its callbacks; a second stop does nothing."""
        if not self._armed:
            return
        self._armed = False
        self._current = None
        try:
            self._monitoring.set_events(self._tool_id, 0)
            for event in self._callbacks:
                self._monitoring.register_callback(self._tool_id, event, None)
        finally:
            self._monitoring.free_tool_id(self._tool_id)

    def _start(self) -> None:
        """Take the tool id and set the callbacks; a refusal after the id is taken releases it."""
        self._monitoring.use_tool_id(self._tool_id, TOOL_NAME)
        self._armed = True
        try:
            for event, callback in self._callbacks.items():
                self._monitoring.register_callback(self._tool_id, event, callback)
            self._monitoring.set_events(self._tool_id, functools.reduce(operator.or_, self._callbacks))
        except BaseException:
            self.stop()
            raise

    def _on_start(self, code: CodeType, offset: int) -> object:
        current = self._current
        if current is not None:
            current[id(code)] = code
        return self._disable

    def _on_throw(self, code: CodeType, offset: int, exception: BaseException) -> None:
        """Never returns DISABLE: PY_THROW cannot be disabled, and asking raises ValueError into the
        monitored code (the test's own ``close()`` or ``cancel()``) and removes the callback."""
        self._on_start(code, offset)

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None) -> Generator[None, object, object]:
        open_item = self._item = _OpenItem(item.nodeid, _other_threads_code())
        self._switch(open_item.own)
        try:
            return (yield)
        finally:
            self._item = self._current = None
            self._finished.append(self._freeze(open_item))

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_fixture_setup(
        self, fixturedef: pytest.FixtureDef[Any], request: pytest.FixtureRequest,
    ) -> Generator[None, object, object]:
        """The finalizer this adds enters the teardown, and ``FixtureDef.finish`` runs finalizers
        last first. tryfirst puts this wrapper outside every other but a tryfirst one registered
        later (say by a conftest below the rootdir); a finalizer such a wrapper adds after its
        yield runs before the teardown is entered, so its work goes to the window below."""
        open_item = self._item
        if open_item is None or fixturedef.scope == 'function':
            return (yield)
        self._switch(open_item.push(_work(fixturedef, Phase.SETUP)))
        try:
            return (yield)
        finally:
            request.addfinalizer(functools.partial(self._enter_teardown, fixturedef))
            self._switch(open_item.pop())

    def pytest_fixture_post_finalizer(self, fixturedef: pytest.FixtureDef[Any], request: pytest.FixtureRequest) -> None:
        """pytest calls this at the end of every finish, a dependent's repeated finish included;
        only the one that ends the teardown window on top leaves it."""
        open_item = self._item
        if open_item is not None and open_item.tearing_down(fixturedef):
            self._switch(open_item.pop())

    def _enter_teardown(self, fixturedef: pytest.FixtureDef[Any]) -> None:
        open_item = self._item
        if open_item is not None:
            self._switch(open_item.push(_work(fixturedef, Phase.TEARDOWN), teardown_of=fixturedef))

    def _switch(self, codes: _Codes) -> None:
        """restart_events re-enables what every tool disabled, not only this one: a sys.monitoring
        coverage tool in the process pays again for each line it sees after every switch."""
        self._current = codes
        self._monitoring.restart_events()

    def _freeze(self, open_item: _OpenItem) -> ItemFunctions:
        return ItemFunctions(
            open_item.nodeid, self._functions(open_item.own), self._functions(open_item.threads),
            MappingProxyType({work: self._functions(codes) for work, codes in open_item.fixtures.items()}),
        )

    def _functions(self, codes: _Codes) -> frozenset[FunctionId]:
        named = (self._first_party.function(code) for code in codes.copy().values())
        return frozenset(function for function in named if function is not None)


@dataclass(frozen=True, eq=False)
class _Window:
    codes: _Codes
    teardown_of: pytest.FixtureDef[Any] | None = None


class _OpenItem:
    """An item while its protocol runs: its own window at the bottom of the stack, and the
    window of a wider fixture's setup or teardown above it while that runs."""

    def __init__(self, nodeid: str, threads: _Codes) -> None:
        self.nodeid = nodeid
        self.threads = threads
        self.own: _Codes = {}
        self.fixtures: dict[FixtureWork, _Codes] = {}
        self._stack = [_Window(self.own)]

    def push(self, work: FixtureWork, teardown_of: pytest.FixtureDef[Any] | None = None) -> _Codes:
        window = _Window(self.fixtures.setdefault(work, {}), teardown_of)
        self._stack.append(window)
        return window.codes

    def pop(self) -> _Codes:
        self._stack.pop()
        return self._stack[-1].codes

    def tearing_down(self, fixturedef: pytest.FixtureDef[Any]) -> bool:
        return self._stack[-1].teardown_of is fixturedef


def _work(fixturedef: pytest.FixtureDef[Any], phase: Phase) -> FixtureWork:
    return FixtureWork(fixturedef.baseid, fixturedef.argname, fixturedef.scope, phase)


def _other_threads_code() -> _Codes:
    """The code of every frame on every other live thread's stack: a function a thread is parked
    in never starts or resumes again, so only its stack shows it."""
    this_thread = threading.get_ident()
    codes: _Codes = {}
    for thread, top in sys._current_frames().items():
        if thread == this_thread:
            continue
        frame: FrameType | None = top
        while frame is not None:
            codes[id(frame.f_code)] = frame.f_code
            frame = frame.f_back
    return codes


class _FirstParty:
    """Names a code object's function when its file is first-party: under the repository
    root, outside the interpreter's install, and not this module. Lexical, so naming makes
    no filesystem call, and one FunctionId per function serves every item that ran it."""

    def __init__(self, repo_root: str | os.PathLike[str]) -> None:
        given = os.path.normpath(os.path.abspath(repo_root))
        self._roots = tuple(dict.fromkeys((given, os.path.realpath(given))))
        prefixes = {os.path.normpath(sys.prefix), os.path.normpath(sys.exec_prefix)}
        self._installs = tuple(
            prefix for prefix in prefixes if not any(_within(root, prefix) for root in self._roots)
        )
        self._own = os.path.normpath(__file__)
        self._functions: dict[tuple[str, str, int], FunctionId | None] = {}

    def function(self, code: CodeType) -> FunctionId | None:
        key = (code.co_filename, code.co_qualname, code.co_firstlineno)
        if key not in self._functions:
            path = self._repo_path(os.path.normpath(code.co_filename))
            self._functions[key] = None if path is None else FunctionId(path, code.co_qualname, code.co_firstlineno)
        return self._functions[key]

    def _repo_path(self, filename: str) -> str | None:
        if filename == self._own or any(_within(filename, install) for install in self._installs):
            return None
        for root in self._roots:
            if filename != root and _within(filename, root):
                return filename[len(root.rstrip(os.sep)) + 1:].replace(os.sep, '/')
        return None


def _within(path: str, directory: str) -> bool:
    return path == directory or path.startswith(directory.rstrip(os.sep) + os.sep)
