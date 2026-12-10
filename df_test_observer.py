"""The test observer: what each test item ran and what loading a module did, recorded on the
interpreter's monitoring hook (``sys.monitoring``, PEP 669); leaves O2 and O3 of
plans/verify-result-cache-prd-a7-per-test.md.

``start`` takes a monitoring tool id, and ``arm`` attaches the started observer to one pytest
session, or starts one when none was. Each item opens a window,
and so does each setup or teardown of a fixture scoped wider than a test while it
runs during an item. The monitoring callbacks add each code object that starts to
run to the window on top. When the item ends its windows are frozen into an
``ItemTrace``, which ``Observer.take`` drains. A code object is named only then, lexically.
Importing this module has no side effect.

Loading a module opens a load window on the loading thread, owned by the module when it is
first-party and by its top-level package when it is a library, from its body's start to
its return or unwind, and what that thread runs or accesses meanwhile is the load's, not the
item's; ``Observer.take_loads`` drains the finished loads as ``LoadRecord`` values. Naming a loaded
file's content there is the only file the observer reads, and it is read between tests. The
first-party modules already loaded at the start are ``Observer.loaded_before``. An item's trace
also names the loads that started during it and the modules it imported by name through
``importlib.import_module`` or an explicit ``__import__`` call.
"""
from __future__ import annotations

import builtins
import functools
import hashlib
import importlib
import io
import operator
import os
import sys
import threading
from collections.abc import Callable, Generator, Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import CodeType, FrameType, MappingProxyType
from typing import Any, get_args

import pytest

import df_pytest_interception as interception

TOOL_NAME = PLUGIN_NAME = 'df-test-observer'
#: The monitoring tool ids sys.monitoring leaves unnamed: the named ones stay free for the tools that expect them.
TOOL_IDS = (3, 4)

#: The code objects a window saw, keyed by identity: equal code objects from two files must both stay.
_Codes = dict[int, CodeType]

#: Where a load happened when no item's protocol was open.
COLLECTION = 'collection'
#: Every kind of intercepted call that reaches outside the process's memory: all but a sleep.
LOAD_ACCESS_KINDS: frozenset[type[interception.Call]] = frozenset(get_args(interception.Call)) - {interception.Sleep}
_NOT_A_WORKER = 'master'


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
class DynamicImport:
    """A module a test imported by name, by the name the module itself carries (``os.path``
    gives ``posixpath``), with its repository path when it is first-party."""

    name: str
    path: str | None


@dataclass(frozen=True)
class ItemTrace:
    """What one test item ran, by pytest's rootdir-relative node id: its own functions, those on
    other threads' stacks when it started, each wider fixture's work done during it, the modules
    whose loads started during it, on any thread, in start order, and its dynamic imports."""

    nodeid: str
    functions: frozenset[FunctionId]
    thread_functions: frozenset[FunctionId]
    fixtures: Mapping[FixtureWork, frozenset[FunctionId]]
    loads_started: tuple[str, ...]
    dynamic_imports: tuple[DynamicImport, ...]


@dataclass(frozen=True)
class ModuleOwner:
    """A first-party module, by its repository-relative POSIX path and git's blob id of its file."""

    path: str
    object_id: str | None


@dataclass(frozen=True)
class PackageOwner:
    """A library package, by its top-level import name."""

    name: str


@dataclass(frozen=True)
class LoadAccess:
    """An intercepted call made during a load, with the working directory it was made in
    (None when that directory no longer existed), which a relative path is resolved against."""

    call: interception.Call
    cwd: str | None


@dataclass(frozen=True)
class LoadRecord:
    """What one load of a module ran and accessed, the item it happened in (or COLLECTION),
    and the xdist worker it happened on."""

    owner: ModuleOwner | PackageOwner
    triggered_in: str
    worker: str
    functions: frozenset[FunctionId]
    accesses: tuple[LoadAccess, ...]


@dataclass(frozen=True)
class NotObserving:
    """The observer did not start, and why."""

    reason: str


def arm(
    config: pytest.Config, repo_root: str | os.PathLike[str], *, started: Observer | NotObserving | None = None,
) -> Observer | NotObserving:
    """Attach *started* to *config*'s session until its cleanup, or, when it is None or another
    session already holds it, start an observer of first-party code under *repo_root* and attach
    that. A NotObserving is returned unchanged; one this session cannot use is stopped."""
    attachable = started if isinstance(started, Observer) and started._attachable() else None
    if config.pluginmanager.has_plugin(PLUGIN_NAME):
        if attachable is not None:
            attachable.stop()
        return _not_observing(f'this session already has a {PLUGIN_NAME} plugin, which keeps observing')
    if isinstance(started, NotObserving):
        return started
    observer = start(repo_root) if attachable is None else attachable
    if isinstance(observer, Observer):
        observer._attach(config)
    return observer


def start(repo_root: str | os.PathLike[str]) -> Observer | NotObserving:
    """Start observing first-party code under *repo_root*, with the loads in progress on this
    thread open. When it cannot start, nothing stays taken or registered, and one stderr line says why."""
    monitoring: Any = getattr(sys, 'monitoring', None)
    if monitoring is None:
        return _not_observing('this interpreter has no sys.monitoring')
    free = [tool for tool in TOOL_IDS if monitoring.get_tool(tool) is None]
    if not free:
        held = ', '.join(f'{tool} is held by {monitoring.get_tool(tool)!r}' for tool in TOOL_IDS)
        return _not_observing(f'no monitoring tool id of {TOOL_IDS} is free: {held}')
    observer = Observer(monitoring, free[0], _FirstParty(repo_root))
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

    def __init__(self, monitoring: Any, tool_id: int, first_party: _FirstParty) -> None:
        self._monitoring = monitoring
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
        self._current: _Codes | None = None
        self._item: _OpenItem | None = None
        self._finished: list[ItemTrace] = []
        self._loads = _Loads()
        self._stop_listening: Callable[[], None] | None = None
        self._arming = threading.RLock()
        self._armed = False
        self._attached = False

    def take(self) -> tuple[ItemTrace, ...]:
        """Every item finished since the last take, in the order they finished."""
        finished, self._finished = tuple(self._finished), []
        return finished

    def take_loads(self) -> tuple[LoadRecord, ...]:
        """Every load finished since the last take, in the order they finished. It reads each
        first-party module's file to name its content, so it is called between tests (I14)."""
        return tuple(self._load_record(load) for load in self._loads.take())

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
            self._stop_listening = interception.listen(LOAD_ACCESS_KINDS, self._on_access)
        except BaseException:
            self.stop()
            raise

    def _attachable(self) -> bool:
        return self._armed and not self._attached

    def _attach(self, config: pytest.Config) -> None:
        self._attached = True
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
        codes = self._current if load is None else load.codes
        if codes is not None:
            codes[id(code)] = code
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
        load = self._loads.innermost()
        if load is not None:
            load.accesses.append(LoadAccess(call, _cwd()))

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
        finished = _FinishedLoad(load.owner, load.triggered_in, self._functions(load.codes), tuple(load.accesses))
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

    def _freeze(self, open_item: _OpenItem) -> ItemTrace:
        return ItemTrace(
            open_item.nodeid, self._functions(open_item.own), self._functions(open_item.threads),
            MappingProxyType({work: self._functions(codes) for work, codes in open_item.fixtures.items()}),
            tuple(open_item.loads_started),
            tuple(DynamicImport(name, self._repo_path(file)) for name, file in open_item.dynamic_imports),
        )

    def _repo_path(self, file: object) -> str | None:
        return self._first_party.repo_path(file) if isinstance(file, str) else None

    def _load_record(self, load: _FinishedLoad) -> LoadRecord:
        owner = load.owner
        if isinstance(owner, _FirstPartyFile):
            owner = ModuleOwner(owner.path, _blob_id(owner.filename))
        return LoadRecord(owner, load.triggered_in, self._worker, load.functions, load.accesses)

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
        self.loads_started: list[str] = []
        self.dynamic_imports: list[tuple[str, object]] = []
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
    accesses: list[LoadAccess] = field(default_factory=list)


@dataclass(frozen=True)
class _FinishedLoad:
    """A load whose body returned or unwound, its functions named and its codes let go; only
    its first-party file's content is left to name."""

    owner: _FirstPartyFile | PackageOwner
    triggered_in: str
    functions: frozenset[FunctionId]
    accesses: tuple[LoadAccess, ...]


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


def _cwd() -> str | None:
    try:
        return os.getcwd()
    except OSError:
        return None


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
