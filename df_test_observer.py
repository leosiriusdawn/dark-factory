"""The test observer: what each test item ran and accessed and what loading a module did,
recorded on the interpreter's monitoring hook (``sys.monitoring``, PEP 669) and the interception
layer (df_pytest_interception.py); leaves O2, O3 and O4 of plans/verify-result-cache-prd-a7-per-test.md.

``start`` takes a monitoring tool id, and ``arm`` attaches the started observer to one pytest
session, or starts one when none was. Each item opens a window,
and so does each setup or teardown of a fixture scoped wider than a test while it
runs during an item. The monitoring callbacks add each code object that starts to
run to the window on top, and each intercepted call becomes an access (df_access_classes.py)
there, with its site: the innermost first-party frame that is not a declared entry-point
wrapper. When the item ends its windows are frozen into a ``TestObservation``, which
``Observer.take`` drains: a code object is named only then, lexically, and an access is
classified only then, against the layout read once at the session's start.
Importing this module has no side effect.

Loading a module opens a load window on the loading thread, owned by the module when it is
first-party and by its top-level package when it is a library, from its body's start to
its return or unwind, and what that thread runs or accesses meanwhile is the load's, not the
item's, with the owner as its site; ``Observer.take_loads`` drains the finished loads as
``LoadObservation`` values. Naming a loaded file's content there is the only file the observer
reads, and it is read between tests. The first-party modules already loaded at the start are
``Observer.loaded_before``. An item's observation also names the loads that started during it
and the modules it imported by name through ``importlib.import_module`` or an explicit
``__import__`` call.

Each child process a window or a load starts is recorded there with its site (leaf O5): a
subprocess child through the child tracer's hook (df_child_trace.py), traced when the observer
was given a Tracer, and a child of a route the tracer cannot wrap (``os.fork``, ``os.exec*``,
``os.system``, ``os.posix_spawn[p]``, a direct ``_posixsubprocess.fork_exec``) from the
interception layer, untraced. A child's trace is
finished, read and classified when its window is frozen, between tests.
"""
from __future__ import annotations

import builtins
import functools
import hashlib
import importlib
import io
import operator
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Generator, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from types import CodeType, FrameType, MappingProxyType
from typing import Any, get_args

import pytest

import df_child_trace
import df_pytest_interception as interception
from df_access_classes import (
    Access,
    Connection,
    Layout,
    PathAccess,
    PathAccessKind,
    ProcessTree,
    TrackedTree,
    UnixSocket,
    classify,
)
from df_observation_file import (
    FORMAT,
    ChildAccess,
    ChildObservation,
    ChildRoute,
    ChildTrace,
    DynamicImport,
    FixtureObservation,
    FixtureWork,
    FunctionId,
    Header,
    LoadObservation,
    ModuleOwner,
    ObservationWriter,
    ObservedAccess,
    Outcome,
    PackageOwner,
    Phase,
    Site,
    TestObservation,
    UnplacedAccess,
)

TOOL_NAME = PLUGIN_NAME = 'df-test-observer'
#: The monitoring tool ids sys.monitoring leaves unnamed: the named ones stay free for the tools that expect them.
TOOL_IDS = (3, 4)

#: The code objects a window saw, keyed by identity: equal code objects from two files must both stay.
_Codes = dict[int, CodeType]

#: Where a load happened when no item's protocol was open.
COLLECTION = 'collection'
#: Every kind of intercepted call that reaches outside the process's memory: all but a sleep.
ACCESS_KINDS: frozenset[type[interception.Call]] = frozenset(get_args(interception.Call)) - {interception.Sleep}
_NOT_A_WORKER = 'master'
#: The variables that would point git away from the repository root it is asked about.
_GIT_REDIRECTS = frozenset({'GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE', 'GIT_COMMON_DIR'})
_GITLINK_MODE = '160000'
#: The tracer an observer has when none was given: children are recorded, untraced, saying so.
NOT_ASKED = df_child_trace.NotTracing('no tracer was given to the observer')
_SPAWN_ROUTES: Mapping[interception.SpawnEntry, ChildRoute] = MappingProxyType({
    interception.SpawnEntry.SYSTEM: ChildRoute.SYSTEM,
    interception.SpawnEntry.POSIX_SPAWN: ChildRoute.POSIX_SPAWN,
    interception.SpawnEntry.POSIX_SPAWNP: ChildRoute.POSIX_SPAWNP,
})


@dataclass(frozen=True)
class _Unplaced:
    """A call that could not be made an access, described, and why."""

    described: str
    reason: str


#: What an intercepted call is recorded as, before its site is known.
_Recorded = Access | _Unplaced
#: A child process as recorded during a test: its route, what the tracer handed over, its site.
_Child = tuple[ChildRoute, df_child_trace.Child, 'FunctionId | None']


@dataclass(frozen=True)
class NotObserving:
    """The observer did not start, and why."""

    reason: str


def arm(
    config: pytest.Config, repo_root: str | os.PathLike[str], *, started: Observer | NotObserving | None = None,
    observations: Path | None = None, tracer: df_child_trace.Tracer | df_child_trace.NotTracing = NOT_ASKED,
) -> Observer | NotObserving:
    """Attach *started* to *config*'s session until its cleanup, or, when it is None or another
    session already holds it, start an observer of first-party code under *repo_root*, tracing
    children with *tracer*, and attach that. A NotObserving is returned unchanged; one this
    session cannot use is stopped. With *observations*, the attached observer writes its worker's
    observation file there between tests."""
    attachable = started if isinstance(started, Observer) and started._attachable() else None
    if config.pluginmanager.has_plugin(PLUGIN_NAME):
        if attachable is not None:
            attachable.stop()
        return _not_observing(f'this session already has a {PLUGIN_NAME} plugin, which keeps observing')
    if isinstance(started, NotObserving):
        return started
    observer = start(repo_root, tracer=tracer) if attachable is None else attachable
    if isinstance(observer, Observer):
        observer._attach(config, observations)
    return observer


def start(
    repo_root: str | os.PathLike[str], *, tracer: df_child_trace.Tracer | df_child_trace.NotTracing = NOT_ASKED,
) -> Observer | NotObserving:
    """Start observing first-party code under *repo_root*, with the loads in progress on this
    thread open and child processes traced with *tracer*. When it cannot start, nothing stays
    taken or registered, and one stderr line says why."""
    monitoring: Any = getattr(sys, 'monitoring', None)
    if monitoring is None:
        return _not_observing('this interpreter has no sys.monitoring')
    free = [tool for tool in TOOL_IDS if monitoring.get_tool(tool) is None]
    if not free:
        held = ', '.join(f'{tool} is held by {monitoring.get_tool(tool)!r}' for tool in TOOL_IDS)
        return _not_observing(f'no monitoring tool id of {TOOL_IDS} is free: {held}')
    observer = Observer(monitoring, free[0], _FirstParty(repo_root), tracer)
    try:
        observer._start()
    except (ValueError, RuntimeError) as exc:
        return _not_observing(f'sys.monitoring refused tool id {free[0]}: {type(exc).__name__}: {exc}')
    return observer


def _not_observing(reason: str) -> NotObserving:
    print(f'{PLUGIN_NAME}: not observing: {reason}', file=sys.stderr)
    return NotObserving(reason)


class Observer:
    """The started observer, registered with pytest under PLUGIN_NAME once attached to a session."""

    def __init__(
        self, monitoring: Any, tool_id: int, first_party: _FirstParty,
        tracer: df_child_trace.Tracer | df_child_trace.NotTracing = NOT_ASKED,
    ) -> None:
        self._monitoring = monitoring
        self._tracer = tracer
        self.tracer_failure = tracer.reason if isinstance(tracer, df_child_trace.NotTracing) else None
        self._uninstall_tracer: Callable[[], None] | None = None
        self._tool_id = tool_id
        self._first_party = first_party
        self.loaded_before = first_party.loaded(tuple(sys.modules.values()))
        self._disable = monitoring.DISABLE
        events = monitoring.events
        self._global_callbacks: Mapping[int, Callable[..., object]] = MappingProxyType({
            events.PY_START: self._on_start, events.PY_RESUME: self._on_resume, events.PY_THROW: self._on_throw,
            events.PY_UNWIND: self._on_unwind,
        })
        self._local_callbacks: Mapping[int, Callable[..., object]] = MappingProxyType({
            events.PY_RETURN: self._on_return, events.CALL: self._on_call, events.C_RETURN: self._on_c_return,
        })
        self._load_end = events.PY_RETURN
        self._calls = events.CALL
        self._import_module = importlib.import_module.__code__
        self._dunder_import = builtins.__import__
        self._import_callers: _Codes = {}
        self._worker = os.environ.get('PYTEST_XDIST_WORKER') or _NOT_A_WORKER
        self._current: _Window | None = None
        self._item: _OpenItem | None = None
        self._finished: list[TestObservation] = []
        self._sites: dict[int, tuple[CodeType, FunctionId | None]] = {}
        self._bound_ports: set[int] = set()
        self._layout: Layout | None = None
        self.layout_failure: str | None = None
        self._observations: Path | None = None
        self._writer: ObservationWriter | None = None
        self._loads = _Loads()
        self._stop_listening: Callable[[], None] | None = None
        self._arming = threading.RLock()
        self._armed = False
        self._attached = False

    def take(self) -> tuple[TestObservation, ...]:
        """Every item finished since the last take, in the order they finished."""
        finished, self._finished = tuple(self._finished), []
        return finished

    def take_loads(self) -> tuple[LoadObservation, ...]:
        """Every load finished since the last take, in the order they finished. It reads each
        first-party module's file to name its content, so it is called between tests (I14)."""
        deadline = time.monotonic() + df_child_trace.FINAL_WAIT_SECONDS
        return tuple(self._load_observation(load, deadline) for load in self._loads.take())

    def stop(self) -> None:
        """Release the tool id, its callbacks and the local events it set; a second stop does nothing.
        A callback on another thread sets or clears local events only while armed and under
        ``_arming``, so once disarmed under it no callback touches the id, and the codes listed
        then are every code still holding a local event."""
        with self._arming:
            if not self._armed:
                return
            self._armed = False
            open_loads = [load.code for load in self._loads.still_open()]
            evented = (self._import_module, *self._import_callers.values(), *open_loads)
        self._current = None
        try:
            if self._stop_listening is not None:
                self._stop_listening()
            self._monitoring.set_events(self._tool_id, 0)
            for code in evented:
                self._monitoring.set_local_events(self._tool_id, code, 0)
            for event in (*self._global_callbacks, *self._local_callbacks):
                self._monitoring.register_callback(self._tool_id, event, None)
        finally:
            self._monitoring.free_tool_id(self._tool_id)
            try:
                self._drain()
            finally:
                if self._uninstall_tracer is not None:
                    self._uninstall_tracer()

    def _start(self) -> None:
        """Take the tool id, set the callbacks, open the loads in progress on this thread and listen
        for accesses; a refusal after the id is taken releases it."""
        self._monitoring.use_tool_id(self._tool_id, TOOL_NAME)
        self._armed = True
        try:
            for event, callback in (*self._global_callbacks.items(), *self._local_callbacks.items()):
                self._monitoring.register_callback(self._tool_id, event, callback)
            self._open_loads_in_progress()
            self._monitoring.set_local_events(self._tool_id, self._import_module, self._load_end)
            self._monitoring.set_events(self._tool_id, functools.reduce(operator.or_, self._global_callbacks))
            self._stop_listening = interception.listen(ACCESS_KINDS, self._on_access)
            installed = df_child_trace.install(self._tracer, self._claim_child)
            self._uninstall_tracer = installed.uninstall
            if isinstance(installed.tracer, df_child_trace.NotTracing):
                self.tracer_failure = installed.tracer.reason
        except BaseException:
            self.stop()
            raise

    def _attachable(self) -> bool:
        return self._armed and not self._attached

    def _attach(self, config: pytest.Config, observations: Path | None) -> None:
        self._attached = True
        self._observations = observations
        config.pluginmanager.register(self, PLUGIN_NAME)
        config.add_cleanup(self.stop)

    def _open_loads_in_progress(self) -> None:
        """Opens, outermost first, every load this thread is running: its stack's module bodies."""
        bodies: list[FrameType] = []
        frame: FrameType | None = sys._getframe()
        while frame is not None:
            if frame.f_code.co_name == '<module>':
                bodies.append(frame)
            frame = frame.f_back
        for body in reversed(bodies):
            self._open_load(body.f_code, body.f_globals)

    def _on_start(self, code: CodeType, offset: int) -> object:
        if code.co_name == '<module>':
            self._open_load(code, sys._getframe(1).f_globals)
        if '__import__' in code.co_names and id(code) not in self._import_callers:
            with self._arming:
                if self._armed:
                    self._import_callers[id(code)] = code
                    self._change_local_events(code, add=self._calls)
        return self._on_resume(code, offset)

    def _on_resume(self, code: CodeType, offset: int) -> object:
        load = self._loads.innermost()
        window = self._current
        if load is not None:
            load.codes[id(code)] = code
        elif window is not None:
            window.codes[id(code)] = code
        return self._disable

    def _on_throw(self, code: CodeType, offset: int, exception: BaseException) -> None:
        """Never returns DISABLE: PY_THROW cannot be disabled, and asking raises ValueError into the
        monitored code (the test's own ``close()`` or ``cancel()``) and removes the callback."""
        self._on_resume(code, offset)

    def _on_return(self, code: CodeType, offset: int, value: object) -> None:
        if code is self._import_module:
            self._note_dynamic_import(value)
        else:
            self._end_load(code)

    def _on_call(self, code: CodeType, offset: int, callable: object, arg0: object) -> None:
        """Set on a code naming ``__import__`` only so that its C_RETURN fires; never DISABLE,
        which would silence that C_RETURN too."""

    def _on_c_return(self, code: CodeType, offset: int, callable: object, arg0: object) -> None:
        """A C call returns no value to the hook, so the module is the one the name asked for is
        bound to; the hook does not see a relative call's level, so its bare name finds none."""
        if callable is self._dunder_import and isinstance(arg0, str):
            self._note_dynamic_import(sys.modules.get(arg0))

    def _note_dynamic_import(self, module: object) -> None:
        """Only a test's own: an import made by a module's body while it loads is load work."""
        item = self._item
        if item is None or self._loads.innermost() is not None:
            return
        namespace = _namespace(module)
        name = namespace.get('__name__')
        if isinstance(name, str):
            item.dynamic_imports.append((name, namespace.get('__file__')))

    def _on_unwind(self, code: CodeType, offset: int, exception: BaseException) -> None:
        """Never returns DISABLE, as PY_UNWIND cannot be disabled either (see ``_on_throw``)."""
        self._end_load(code)

    def _on_access(self, call: interception.Call, frame: FrameType | None) -> None:
        """Runs with the layer's dispatching flag set, so the metadata calls of the conversion
        deliver nothing, and never raises into the test: the layer re-raises a listener's exception."""
        if isinstance(call, interception.Bind):
            endpoint = call.endpoint
            if endpoint is not None:
                self._bound_ports.add(endpoint[1])
            return
        load = self._loads.innermost()
        window = self._current
        if load is None and window is None:
            return
        untraced = _untraced_route(call)
        recorded = _recorded(call)
        if load is not None:
            if untraced is not None:
                load.children.append((*untraced, self._site(frame)))
            if recorded is not None:
                load.accesses[recorded] = None
        elif window is not None:
            if untraced is not None:
                window.children.append((*untraced, self._site(frame)))
            if recorded is not None:
                window.accesses[recorded, self._site(frame)] = None

    def _claim_child(self, frame: FrameType | None) -> df_child_trace.Sink | None:
        """The child tracer's claim: a subprocess child started inside a load or a window is
        recorded there with its site; one started outside both (the observer's own git) is not."""
        load = self._loads.innermost()
        window = self._current
        children = load.children if load is not None else None if window is None else window.children
        if children is None:
            return None
        site = self._site(frame)
        return lambda child: children.append((ChildRoute.SUBPROCESS, child, site))

    def _site(self, frame: FrameType | None) -> FunctionId | None:
        """The innermost frame whose code is first-party and not a declared entry-point wrapper."""
        while frame is not None:
            code = frame.f_code
            cached = self._sites.get(id(code))
            if cached is None or cached[0] is not code:
                named = None if interception.is_entry_point_wrapper(code) else self._first_party.function(code)
                cached = self._sites[id(code)] = (code, named)
            if cached[1] is not None:
                return cached[1]
            frame = frame.f_back
        return None

    def _open_load(self, code: CodeType, namespace: Mapping[str, Any]) -> None:
        """A module's own body, run with a spec and not as the script, is an import; a string
        exec'd or eval'd with a module's globals is not."""
        if not _is_module_load(code, namespace):
            return
        module = str(namespace.get('__name__'))
        item = self._item
        if item is not None:
            item.loads_started.append(module)
        owner = self._load_owner(code, module)
        if owner is None:
            return
        with self._arming:
            if self._armed:
                self._loads.push(_Load(code, owner, self._triggered_in()))
                self._change_local_events(code, add=self._load_end)
        self._monitoring.restart_events()

    def _load_owner(self, code: CodeType, module: str) -> _FirstPartyFile | PackageOwner | None:
        """A first-party module's load is always its own. A library's is its top-level package's,
        unless it runs inside a package's load on this thread, whose work it then is."""
        path = self._first_party.repo_path(code.co_filename)
        if path is not None:
            return _FirstPartyFile(path, code.co_filename)
        innermost = self._loads.innermost()
        if innermost is not None and isinstance(innermost.owner, PackageOwner):
            return None
        return PackageOwner(module.partition('.')[0])

    def _end_load(self, code: CodeType) -> None:
        load = self._loads.innermost()
        if load is None or load.code is not code:
            return
        finished = _FinishedLoad(
            load.owner, load.triggered_in, self._functions(load.codes), tuple(load.accesses), tuple(load.children),
        )
        with self._arming:
            self._loads.end(finished)
            if self._armed:
                self._change_local_events(code, remove=self._load_end)
        self._monitoring.restart_events()

    def _change_local_events(self, code: CodeType, add: int = 0, remove: int = 0) -> None:
        """Called armed and under ``_arming`` only, so the tool id is this observer's throughout."""
        events = self._monitoring.get_local_events(self._tool_id, code)
        self._monitoring.set_local_events(self._tool_id, code, (events | add) & ~remove)

    def _triggered_in(self) -> str:
        item = self._item
        return COLLECTION if item is None else item.nodeid

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None) -> Generator[None, object, object]:
        open_item = self._item = _OpenItem(item.nodeid, _other_threads_code())
        self._switch(open_item.own)
        try:
            return (yield)
        finally:
            self._item = self._current = None
            self._finished.append(self._freeze(open_item))
            self._drain()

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

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        open_item = self._item
        if open_item is not None and report.nodeid == open_item.nodeid:
            open_item.reports.append((report.outcome, report.duration))

    def pytest_sessionstart(self, session: pytest.Session) -> None:
        """Reads the session's layout once; one that cannot be read leaves every row None (I20)."""
        try:
            self._layout = _session_layout(self._first_party.root, session.config)
        except Exception as exc:
            self.layout_failure = f'{type(exc).__name__}: {exc}'
            print(f'{PLUGIN_NAME}: no layout, so no access is classified: {self.layout_failure}', file=sys.stderr)
        if self._observations is not None:
            header = Header(FORMAT, self._worker, self.loaded_before, self.layout_failure, self.tracer_failure)
            self._writer = ObservationWriter(self._observations, header)

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        self._drain()

    def _drain(self) -> None:
        """With a directory, takes what finished since the last drain and appends it to the file;
        called only between tests (I14). The first failure is one stderr line, after which what
        finishes is still taken but no longer written; nothing reaches pytest (I20)."""
        if self._observations is None:
            return
        records = (*self.take(), *self.take_loads())
        writer = self._writer
        if writer is None or not records:
            return
        try:
            writer.append(records)
        except OSError as exc:
            self._writer = None
            print(f'{PLUGIN_NAME}: observations not written: {_unwritten(writer, exc)}', file=sys.stderr)

    def _switch(self, window: _Window) -> None:
        """restart_events re-enables what every tool disabled, not only this one: a sys.monitoring
        coverage tool in the process pays again for each line it sees after every switch."""
        self._current = window
        self._monitoring.restart_events()

    def _freeze(self, open_item: _OpenItem) -> TestObservation:
        deadline = time.monotonic() + df_child_trace.FINAL_WAIT_SECONDS
        accesses, unplaced = self._classified(open_item.own.accesses.copy())
        return TestObservation(
            open_item.nodeid, _outcome(open_item.reports), sum(seconds for _, seconds in open_item.reports),
            self._functions(open_item.own.codes), self._functions(open_item.threads),
            MappingProxyType({work: self._fixture(window, deadline) for work, window in open_item.fixtures.items()}),
            accesses, unplaced, tuple(open_item.loads_started),
            tuple(DynamicImport(name, self._repo_path(file)) for name, file in open_item.dynamic_imports),
            self._children(open_item.own.children.copy(), deadline),
        )

    def _fixture(self, window: _Window, deadline: float) -> FixtureObservation:
        return FixtureObservation(
            self._functions(window.codes), *self._classified(window.accesses.copy()),
            self._children(window.children.copy(), deadline),
        )

    def _repo_path(self, file: object) -> str | None:
        return self._first_party.repo_path(file) if isinstance(file, str) else None

    def _load_observation(self, load: _FinishedLoad, deadline: float) -> LoadObservation:
        owner = load.owner
        if isinstance(owner, _FirstPartyFile):
            owner = ModuleOwner(owner.path, _blob_id(owner.filename))
        accesses, unplaced = self._classified((recorded, owner) for recorded in load.accesses)
        return LoadObservation(
            owner, load.triggered_in, self._worker, load.functions, accesses, unplaced,
            self._children(list(load.children), deadline),
        )

    def _children(self, children: list[_Child], deadline: float) -> tuple[ChildObservation, ...]:
        """Called between tests only: a traced child's trace is waited for, read and classified."""
        return tuple(self._child(route, child, site, deadline) for route, child, site in children)

    def _child(
        self, route: ChildRoute, child: df_child_trace.Child, site: FunctionId | None, deadline: float,
    ) -> ChildObservation:
        if isinstance(child, df_child_trace.UntracedChild):
            return ChildObservation(route, site, child.command, ChildTrace.UNTRACED, child.reason, (), ())
        finished = df_child_trace.finish(child, deadline=deadline)
        parsed = finished.parsed
        if parsed is None:
            return ChildObservation(route, site, child.command, finished.trace, None, (), ())
        accesses, notes = self._classified_child(parsed, child.oldpwd)
        return ChildObservation(route, site, child.command, finished.trace, None, accesses, (*parsed.unparsed, *notes))

    def _classified_child(
        self, parsed: df_child_trace.ParsedTrace, oldpwd: PurePosixPath | None,
    ) -> tuple[tuple[ChildAccess, ...], tuple[str, ...]]:
        """A child tree's accesses by the one table, its own bound ports counting as the test's."""
        layout = self._layout
        process_tree = ProcessTree(frozenset(self._bound_ports.copy()) | parsed.bound_ports, oldpwd)
        accesses: list[ChildAccess] = []
        notes: list[str] = []
        for access, program in parsed.accesses:
            try:
                row = None if layout is None else classify(access, layout, process_tree)
            except Exception as exc:
                row = None
                notes.append(f'not classified: {access!r}: {type(exc).__name__}: {exc}')
            accesses.append(ChildAccess(access, program, row))
        return tuple(accesses), tuple(notes)

    def _classified(
        self, recorded: Iterable[tuple[_Recorded, Site | None]],
    ) -> tuple[tuple[ObservedAccess, ...], tuple[UnplacedAccess, ...]]:
        """Called between tests only: classification is pure, but it is not free."""
        layout = self._layout
        process_tree = ProcessTree(frozenset(self._bound_ports.copy()), None)
        observed: list[ObservedAccess] = []
        unplaced: list[UnplacedAccess] = []
        for access, site in recorded:
            if isinstance(access, _Unplaced):
                unplaced.append(UnplacedAccess(access.described, site, access.reason))
                continue
            try:
                row = None if layout is None else classify(access, layout, process_tree)
            except Exception as exc:
                unplaced.append(UnplacedAccess(repr(access), site, f'not classified: {type(exc).__name__}: {exc}'))
            else:
                observed.append(ObservedAccess(access, site, row))
        return tuple(observed), tuple(unplaced)

    def _functions(self, codes: _Codes) -> frozenset[FunctionId]:
        named = (self._first_party.function(code) for code in codes.copy().values())
        return frozenset(function for function in named if function is not None)


@dataclass(frozen=True, eq=False)
class _Window:
    """What ran during one window, and what it accessed from which site, each once, in first-seen order."""

    codes: _Codes = field(default_factory=dict)
    accesses: dict[tuple[_Recorded, FunctionId | None], None] = field(default_factory=dict)
    children: list[_Child] = field(default_factory=list)


@dataclass(frozen=True, eq=False)
class _OpenWindow:
    """A window on the stack, and the wider fixture it is the teardown of, if it is one."""

    window: _Window
    teardown_of: pytest.FixtureDef[Any] | None = None


class _OpenItem:
    """An item while its protocol runs: its own window at the bottom of the stack, the window of
    a wider fixture's setup or teardown above it while that runs, and its phase reports."""

    def __init__(self, nodeid: str, threads: _Codes) -> None:
        self.nodeid = nodeid
        self.threads = threads
        self.own = _Window()
        self.fixtures: dict[FixtureWork, _Window] = {}
        self.loads_started: list[str] = []
        self.dynamic_imports: list[tuple[str, object]] = []
        self.reports: list[tuple[str, float]] = []
        self._stack = [_OpenWindow(self.own)]

    def push(self, work: FixtureWork, teardown_of: pytest.FixtureDef[Any] | None = None) -> _Window:
        opened = _OpenWindow(self.fixtures.setdefault(work, _Window()), teardown_of)
        self._stack.append(opened)
        return opened.window

    def pop(self) -> _Window:
        self._stack.pop()
        return self._stack[-1].window

    def tearing_down(self, fixturedef: pytest.FixtureDef[Any]) -> bool:
        return self._stack[-1].teardown_of is fixturedef


@dataclass(frozen=True)
class _FirstPartyFile:
    path: str
    filename: str


@dataclass(frozen=True, eq=False)
class _Load:
    """A module load while its body runs: the body, its owner, and what the loading thread ran."""

    code: CodeType
    owner: _FirstPartyFile | PackageOwner
    triggered_in: str
    codes: _Codes = field(default_factory=dict)
    accesses: dict[_Recorded, None] = field(default_factory=dict)
    children: list[_Child] = field(default_factory=list)


@dataclass(frozen=True)
class _FinishedLoad:
    """A load whose body returned or unwound, its functions named and its codes let go; only
    its first-party file's content is left to name."""

    owner: _FirstPartyFile | PackageOwner
    triggered_in: str
    functions: frozenset[FunctionId]
    accesses: tuple[_Recorded, ...]
    children: tuple[_Child, ...]


class _Loads:
    """Which load, if any, the calling thread's work belongs to: the loads open on each thread,
    innermost last, and those finished since the last take, in the order they finished."""

    def __init__(self) -> None:
        self._open: dict[int, list[_Load]] = {}
        self._finished: list[_FinishedLoad] = []

    def innermost(self) -> _Load | None:
        stack = self._open.get(threading.get_ident())
        return None if stack is None else stack[-1]

    def push(self, load: _Load) -> None:
        self._open.setdefault(threading.get_ident(), []).append(load)

    def end(self, finished: _FinishedLoad) -> None:
        """Ends this thread's innermost load, which *finished* stands for from now on."""
        thread = threading.get_ident()
        stack = self._open[thread]
        stack.pop()
        if not stack:
            del self._open[thread]
        self._finished.append(finished)

    def take(self) -> list[_FinishedLoad]:
        finished, self._finished = self._finished, []
        return finished

    def still_open(self) -> list[_Load]:
        return [load for stack in tuple(self._open.values()) for load in tuple(stack)]


def _is_module_load(code: CodeType, namespace: Mapping[str, Any]) -> bool:
    """Whether *code*, run with *namespace* as its globals, is that module's own body being
    imported: a frozen module's code is named for it rather than for its file. Lexical."""
    if namespace.get('__spec__') is None or namespace.get('__name__') == '__main__':
        return False
    if code.co_filename.startswith('<frozen '):
        return True
    file = namespace.get('__file__')
    return isinstance(file, str) and os.path.normpath(code.co_filename) == os.path.normpath(file)


def _recorded(call: interception.Call) -> _Recorded | None:
    """The access *call* makes, an unplaced value naming why it is none, or None for a call that
    is not recorded: a walk lists through calls of its own, a fork or an exec is recorded as a
    child, and a bind or sleep accesses nothing."""
    try:
        return _access(call)
    except Exception as exc:
        return _Unplaced(_described(call), f'{type(exc).__name__}: {exc}')


def _access(call: interception.Call) -> _Recorded | None:
    match call:
        case interception.Read(path=path, base=base):
            return _path_access(path, base, PathAccessKind.READ)
        case interception.Probe(path=path, base=base) | interception.Stat(path=path, base=base):
            return _path_access(path, base, PathAccessKind.PROBE)
        case interception.Listing(path=path):
            return _path_access(path, None, PathAccessKind.LISTING)
        case interception.SourceLines(filename=filename):
            return _path_access(filename, None, PathAccessKind.READ) if os.path.isabs(filename) else None
        case interception.Spawn():
            return _program(call)
        case interception.Connect():
            return _connection(call)
        case _:
            return None


def _untraced_route(call: interception.Call) -> tuple[ChildRoute, df_child_trace.UntracedChild] | None:
    """The route and record of a child the tracer cannot wrap, or None for any other call."""
    match call:
        case interception.Fork():
            return _untraced(ChildRoute.FORK, ())
        case interception.Exec(args=(), path=str() as path):
            return _untraced(ChildRoute.EXEC, (path,))
        case interception.Exec(args=args):
            return _untraced(ChildRoute.EXEC, args)
        case interception.ForkExec(args=args, executables=executables):
            return _untraced(ChildRoute.FORK_EXEC, args or executables[:1])
        case interception.Spawn(entry=entry, args=args) if entry in _SPAWN_ROUTES:
            return _untraced(_SPAWN_ROUTES[entry], (args,) if isinstance(args, str) else args)
        case _:
            return None


def _untraced(route: ChildRoute, command: tuple[str, ...]) -> tuple[ChildRoute, df_child_trace.UntracedChild]:
    return route, df_child_trace.UntracedChild(command, f'route {route.value} cannot be wrapped by the tracer')


def _path_access(path: interception.RawPath, base: str | None, kind: PathAccessKind) -> PathAccess:
    """*path* anchored at *base* or the working directory; whether something is there is asked
    now, with one metadata call that opens nothing, since the test may create or remove it."""
    anchored = _anchored(os.fsdecode(path), base)
    return PathAccess(PurePosixPath(anchored), kind, os.path.lexists(anchored))


def _anchored(path: str, base: str | None = None) -> str:
    if not os.path.isabs(path):
        path = os.path.join(os.getcwd() if base is None else base, path)
    return os.path.normpath(path)


def _program(spawn: interception.Spawn) -> _Recorded:
    """A read of the program the child executes, resolved as the child's exec resolves it: a name
    with a slash at the child's working directory, a bare name on the spawn's own PATH."""
    if spawn.executable is not None:
        name = spawn.executable
    elif spawn.shell:
        name = '/bin/sh'
    elif isinstance(spawn.args, str):
        name = spawn.args
    elif spawn.args:
        name = spawn.args[0]
    else:
        return _Unplaced(_described(spawn), 'the spawn names no program')
    if os.sep in name:
        return _path_access(name, None if spawn.cwd is None else _anchored(spawn.cwd), PathAccessKind.READ)
    environ = os.environ if spawn.env is None else spawn.env
    found = shutil.which(name, path=environ.get('PATH', os.defpath))
    if found is None:
        return _Unplaced(_described(spawn), f"{name!r} resolves to no program on the spawn's PATH")
    return _path_access(found, None, PathAccessKind.READ)


def _connection(connect: interception.Connect) -> _Recorded:
    if connect.family in (socket.AF_INET, socket.AF_INET6):
        endpoint = connect.endpoint
        if endpoint is None:
            return _Unplaced(_described(connect), 'the internet address has no host and port')
        return Connection(*endpoint)
    if connect.family == getattr(socket, 'AF_UNIX', None):
        address = connect.address
        if isinstance(address, (bytes, bytearray)):
            address = os.fsdecode(bytes(address))
        if not isinstance(address, str):
            return _Unplaced(_described(connect), 'the unix address is not a path')
        if not address or address.startswith('\0'):
            return UnixSocket(None)
        return UnixSocket(PurePosixPath(_anchored(address)))
    return _Unplaced(_described(connect), f'address family {connect.family} is neither internet nor unix')


def _described(call: interception.Call) -> str:
    match call:
        case interception.Spawn():
            return f'spawn of {call.args!r}'
        case interception.Connect():
            return f'connect in address family {call.family} to {call.address!r}'
        case interception.SourceLines():
            return f'source lines of {call.filename!r}'
        case interception.Read() | interception.Probe() | interception.Stat() | interception.Listing():
            return f'{type(call).__name__.lower()} of {call.path!r}'
        case _:
            return repr(call)


def _unwritten(writer: ObservationWriter, exc: OSError) -> str:
    if isinstance(exc, FileExistsError):
        return f"the directory already holds this worker's file {writer.path}"
    return f'{type(exc).__name__}: {exc}'


def _outcome(reports: Iterable[tuple[str, float]]) -> Outcome:
    outcomes = {outcome for outcome, _ in reports}
    if not outcomes:
        return Outcome.UNREPORTED
    if 'failed' in outcomes:
        return Outcome.FAILED
    if 'skipped' in outcomes:
        return Outcome.SKIPPED
    return Outcome.PASSED


def _session_layout(root: str, config: pytest.Config) -> Layout:
    """The repository's layout, from git and the interpreter. A toolchain root is kept only if a
    Layout accepts it alone, so Layout stays the one definition of what one may cover.

    The test temp is the base directory of ``config._tmp_path_factory``, the factory pytest's own
    tmp_path fixtures draw from. ``getbasetemp`` makes that directory now rather than at the
    first test asking for one, since its numbered name exists only once made; it is made
    under pytest's own temp root, as an unobserved session's first tmp_path makes it."""
    git_common_dir = PurePosixPath(os.path.normpath(
        _git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir').strip(),
    ))
    files: set[PurePosixPath] = set()
    gitlinks: set[PurePosixPath] = set()
    for entry in _git(root, 'ls-files', '-s', '-z').split('\0'):
        if entry:
            stage, _, path = entry.partition('\t')
            (gitlinks if stage.partition(' ')[0] == _GITLINK_MODE else files).add(PurePosixPath(path))
    tree = TrackedTree(frozenset(files), frozenset(gitlinks))
    factory = getattr(config, '_tmp_path_factory', None)
    if not isinstance(factory, pytest.TempPathFactory):
        raise RuntimeError('the session has no tmp_path_factory to name its temp directory')
    test_temp = PurePosixPath(os.fspath(factory.getbasetemp()))
    system_temp = PurePosixPath(tempfile.gettempdir())

    def layout(toolchain_roots: tuple[PurePosixPath, ...]) -> Layout:
        return Layout(PurePosixPath(root), git_common_dir, tree, toolchain_roots, test_temp, system_temp)

    prefixes = dict.fromkeys(
        PurePosixPath(os.path.normpath(prefix))
        for prefix in (sys.prefix, sys.exec_prefix, sys.base_prefix, sys.base_exec_prefix)
    )
    return layout(tuple(prefix for prefix in prefixes if _accepted(layout, prefix)))


def _accepted(layout: Callable[[tuple[PurePosixPath, ...]], Layout], toolchain_root: PurePosixPath) -> bool:
    try:
        layout((toolchain_root,))
    except ValueError:
        return False
    return True


def _git(root: str, *args: str) -> str:
    environ = {name: value for name, value in os.environ.items() if name not in _GIT_REDIRECTS}
    done = subprocess.run(['git', '-C', root, *args], env=environ, capture_output=True, check=False)
    if done.returncode != 0:
        raise RuntimeError(f'git {" ".join(args)} exited {done.returncode}: {os.fsdecode(done.stderr).strip()}')
    return os.fsdecode(done.stdout)


def _blob_id(filename: str) -> str | None:
    """Git's blob id of the file, None when it cannot be read. ``io.open_code`` is the import
    system's own reader and no entry point of df_pytest_interception, so no listener sees it."""
    try:
        with io.open_code(filename) as source:
            data = source.read()
    except OSError:
        return None
    return hashlib.sha1(b'blob %d\0' % len(data) + data, usedforsecurity=False).hexdigest()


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
        given = self.root = os.path.normpath(os.path.abspath(repo_root))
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
            path = self.repo_path(code.co_filename)
            self._functions[key] = None if path is None else FunctionId(path, code.co_qualname, code.co_firstlineno)
        return self._functions[key]

    def loaded(self, modules: Iterable[object]) -> frozenset[str]:
        """The repository paths of the first-party *modules*, read from each one's own namespace,
        so a lazily loaded module is not loaded by asking for its file."""
        files = (_namespace(module).get('__file__') for module in modules)
        return frozenset(path for file in files if isinstance(file, str) and (path := self.repo_path(file)) is not None)

    def repo_path(self, filename: str) -> str | None:
        """*filename*'s repository-relative POSIX path when the file is first-party, else None."""
        filename = os.path.normpath(filename)
        if filename == self._own or any(_within(filename, install) for install in self._installs):
            return None
        for root in self._roots:
            if filename != root and _within(filename, root):
                return filename[len(root.rstrip(os.sep)) + 1:].replace(os.sep, '/')
        return None


def _namespace(module: object) -> Mapping[str, object]:
    try:
        return object.__getattribute__(module, '__dict__')
    except AttributeError:
        return {}


def _within(path: str, directory: str) -> bool:
    return path == directory or path.startswith(directory.rstrip(os.sep) + os.sep)
