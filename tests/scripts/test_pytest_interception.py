"""The shared interception layer's contract, through its public seam.

Every listener here is a recorder of ``(call, frame)``, removed when its
``listening`` scope exits. The calls are real (a spawn of ``true``, loopback
binds, a sleep), so the module is medium; every tree it builds is under
tmp_path, so the outer session's cost-class raiser charges no walk.
"""

from __future__ import annotations

import asyncio
import glob
import linecache
import multiprocessing.util
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from types import CodeType, FrameType

import pytest

import df_pytest_interception as interception

pytestmark = pytest.mark.medium

Recorded = list[tuple[object, FrameType | None]]


def _recorder(recorded: Recorded) -> interception.Listener:
    def record(call: object, frame: FrameType | None) -> None:
        recorded.append((call, frame))
    return record


def _calls(recorded: Recorded, kind: type) -> list[object]:
    return [call for call, _ in recorded if isinstance(call, kind)]


def _executable_script(directory: Path) -> Path:
    script = directory / 'succeed.sh'
    script.write_text('#!/bin/sh\nexit 0\n', encoding='utf-8')
    script.chmod(0o755)
    return script


class TestKindsAndFields:
    def test_os_system_is_one_shell_spawn_seen_from_the_callers_frame(self) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Spawn}, _recorder(recorded)):
            os.system('true')
        assert [call for call, _ in recorded] == [
            interception.Spawn(
                args='true', shell=True, executable=None, cwd=None, env=None, entry=interception.SpawnEntry.SYSTEM,
            ),
        ]
        frame = recorded[0][1]
        assert frame is not None
        assert frame.f_code is sys._getframe().f_code

    def test_a_popen_spawn_is_delivered_once_with_its_cwd(self, tmp_path: Path) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Spawn}, _recorder(recorded)):
            subprocess.run(['true'], cwd=tmp_path, check=False)
        spawns = _calls(recorded, interception.Spawn)
        assert len(spawns) == 1
        (spawn,) = spawns
        assert isinstance(spawn, interception.Spawn)
        assert spawn.args == ('true',)
        assert spawn.shell is False
        assert spawn.cwd == str(tmp_path)

    def test_each_spawn_names_the_entry_point_it_came_through(self, tmp_path: Path) -> None:
        script = _executable_script(tmp_path)
        recorded: Recorded = []
        with interception.listening({interception.Spawn}, _recorder(recorded)):
            os.system('true')
            subprocess.run([str(script)], check=True)
            os.waitpid(os.posix_spawn(str(script), [str(script)], dict(os.environ)), 0)
            os.waitpid(os.posix_spawnp(str(script), [str(script)], dict(os.environ)), 0)
        entries = [call.entry for call in _calls(recorded, interception.Spawn) if isinstance(call, interception.Spawn)]
        assert entries == [
            interception.SpawnEntry.SYSTEM, interception.SpawnEntry.POPEN,
            interception.SpawnEntry.POSIX_SPAWN, interception.SpawnEntry.POSIX_SPAWNP,
        ]

    @pytest.mark.parametrize('with_env', [False, True], ids=['execv', 'execve'])
    def test_a_failed_exec_is_one_exec_seen_from_the_callers_frame(self, tmp_path: Path, with_env: bool) -> None:
        missing = str(tmp_path / 'missing-program')
        recorded: Recorded = []
        spawns: Recorded = []
        with (
            interception.listening({interception.Exec}, _recorder(recorded)),
            interception.listening({interception.Spawn}, _recorder(spawns)),
            pytest.raises(FileNotFoundError),
        ):
            if with_env:
                os.execve(missing, [missing, '--flag'], {'A': '1'})
            else:
                os.execv(missing, [missing, '--flag'])
        assert [call for call, _ in recorded] == [interception.Exec(path=missing, args=(missing, '--flag'))]
        frame = recorded[0][1]
        assert frame is not None
        assert frame.f_code is sys._getframe().f_code
        assert spawns == []

    def test_a_direct_fork_exec_is_one_fork_exec_and_no_spawn(self, tmp_path: Path) -> None:
        script = str(_executable_script(tmp_path))
        recorded: Recorded = []
        spawns: Recorded = []
        with (
            interception.listening({interception.ForkExec}, _recorder(recorded)),
            interception.listening({interception.Spawn}, _recorder(spawns)),
        ):
            pid = multiprocessing.util.spawnv_passfds(os.fsencode(script), [script, '--flag'], [])
            _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0
        assert [call for call, _ in recorded] == [interception.ForkExec(args=(script, '--flag'), executables=(script,))]
        assert spawns == []

    def test_a_popen_spawn_is_no_fork_exec(self, tmp_path: Path) -> None:
        recorded: Recorded = []
        with interception.listening({interception.ForkExec}, _recorder(recorded)):
            subprocess.run([str(_executable_script(tmp_path))], check=True)
        assert recorded == []

    def test_an_exec_of_an_open_descriptor_is_delivered_and_fails_as_it_does_unintercepted(self, tmp_path: Path) -> None:
        def refusal() -> tuple[type[OSError], int | None]:
            descriptor = os.open(tmp_path, os.O_RDONLY)
            try:
                with pytest.raises(OSError) as raised:
                    os.execve(descriptor, ['program'], {})
            finally:
                os.close(descriptor)
            return type(raised.value), raised.value.errno

        unintercepted = refusal()
        recorded: Recorded = []
        with interception.listening({interception.Exec}, _recorder(recorded)):
            intercepted = refusal()

        assert intercepted == unintercepted
        [call] = [call for call, _ in recorded]
        assert isinstance(call, interception.Exec) and isinstance(call.path, int) and call.args == ('program',)

    def test_arguments_the_original_refuses_are_delivered_to_no_one(self) -> None:
        recorded: Recorded = []
        exists: Callable[..., bool] = os.path.exists
        with interception.listening({interception.Probe}, _recorder(recorded)), pytest.raises(TypeError):
            exists()
        assert recorded == []

    def test_a_probe_listener_hears_nothing_of_a_spawn(self, tmp_path: Path) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Probe}, _recorder(recorded)):
            os.system('true')
            subprocess.run(['true'], cwd=tmp_path, check=False)
        assert recorded == []


class TestNesting:
    def test_a_recursive_glob_is_one_walk(self, tmp_path: Path) -> None:
        (tmp_path / 'a').mkdir()
        recorded: Recorded = []
        with interception.listening({interception.Walk}, _recorder(recorded)):
            glob.glob(f'{tmp_path}/**', recursive=True)
        assert [call for call, _ in recorded] == [interception.Walk(root=str(tmp_path))]

    def test_the_listings_inside_a_walk_are_still_delivered(self, tmp_path: Path) -> None:
        (tmp_path / 'a').mkdir()
        recorded: Recorded = []
        with interception.listening({interception.Listing}, _recorder(recorded)):
            glob.glob(f'{tmp_path}/**', recursive=True)
        assert _calls(recorded, interception.Listing)

    def test_path_read_text_is_one_read(self, tmp_path: Path) -> None:
        source = tmp_path / 'f.txt'
        source.write_text('x')
        recorded: Recorded = []
        with interception.listening({interception.Read}, _recorder(recorded)):
            source.read_text()
        reads = [call for call in _calls(recorded, interception.Read)
                 if isinstance(call, interception.Read) and os.fsdecode(call.path) == str(source)]
        assert len(reads) == 1


class TestTheBookkeepingGuard:
    def test_a_listeners_own_calls_are_delivered_to_no_one(self, tmp_path: Path) -> None:
        seen_by_a: Recorded = []
        seen_by_b: Recorded = []

        def bookkeeping(call: object, frame: FrameType | None) -> None:
            seen_by_a.append((call, frame))
            os.path.exists('/')
            subprocess.run(['true'], check=False)

        with (
            interception.listening({interception.Probe}, bookkeeping),
            interception.listening({interception.Probe, interception.Spawn}, _recorder(seen_by_b)),
        ):
            os.path.exists(tmp_path)
        assert len(_calls(seen_by_a, interception.Probe)) == 1
        assert len(_calls(seen_by_b, interception.Probe)) == 1
        assert _calls(seen_by_b, interception.Spawn) == []


class _Refused(Exception):
    pass


class TestRefusal:
    def test_a_refusal_raises_after_every_listener_saw_the_call(self, tmp_path: Path) -> None:
        marker = tmp_path / 'spawned'
        recorded: Recorded = []

        def refuse(call: object, frame: FrameType | None) -> None:
            raise _Refused

        with (
            interception.listening({interception.Spawn}, refuse),
            interception.listening({interception.Spawn}, _recorder(recorded)),
            pytest.raises(_Refused),
        ):
            os.system(f'touch {marker}')
        assert not marker.exists()
        assert len(_calls(recorded, interception.Spawn)) == 1


class TestBind:
    def test_a_bind_is_delivered_after_it_with_the_bound_port(self) -> None:
        recorded: Recorded = []
        with socket.socket() as sock, interception.listening({interception.Bind}, _recorder(recorded)):
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        binds = _calls(recorded, interception.Bind)
        assert len(binds) == 1
        (bind,) = binds
        assert isinstance(bind, interception.Bind)
        assert bind.endpoint is not None
        assert bind.endpoint[1] == port


class TestCoroutines:
    async def test_an_asyncio_sleep_is_one_sleep(self) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Sleep}, _recorder(recorded)):
            await asyncio.sleep(0)
        assert [call for call, _ in recorded] == [interception.Sleep(seconds=0)]

    async def test_an_asyncio_sleep_carries_the_running_loop(self) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Sleep}, _recorder(recorded)):
            await asyncio.sleep(0)
        (sleep,) = _calls(recorded, interception.Sleep)
        assert isinstance(sleep, interception.Sleep)
        assert sleep.loop is asyncio.get_running_loop()

    async def test_a_blocking_sleep_carries_no_loop(self) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Sleep}, _recorder(recorded)):
            time.sleep(0)
        (sleep,) = _calls(recorded, interception.Sleep)
        assert isinstance(sleep, interception.Sleep)
        assert sleep.loop is None

    async def test_sleep_equality_ignores_the_loop(self) -> None:
        assert interception.Sleep(seconds=0, loop=asyncio.get_running_loop()) == interception.Sleep(seconds=0)


class TestLifetimeAndThreads:
    def test_nothing_is_delivered_after_stop(self, tmp_path: Path) -> None:
        recorded: Recorded = []
        stop = interception.listen({interception.Probe}, _recorder(recorded))
        os.path.exists(tmp_path)
        stop()
        os.path.exists(tmp_path)
        assert len(recorded) == 1

    def test_another_threads_call_is_delivered(self, tmp_path: Path) -> None:
        recorded: Recorded = []
        with interception.listening({interception.Probe}, _recorder(recorded)):
            thread = threading.Thread(target=os.path.exists, args=(tmp_path / 'from-a-thread',))
            thread.start()
            thread.join()
        probed = [os.fsdecode(call.path) for call in _calls(recorded, interception.Probe)
                  if isinstance(call, interception.Probe)]
        assert str(tmp_path / 'from-a-thread') in probed

    def test_the_guard_is_per_thread(self, tmp_path: Path) -> None:
        source = tmp_path / 'read-by-a-worker'
        source.write_text('x')
        entered, released = threading.Event(), threading.Event()
        read_while_blocked: list[bool] = []

        def blocking(call: object, frame: FrameType | None) -> None:
            entered.set()
            released.wait()

        def note_the_read(call: object, frame: FrameType | None) -> None:
            if isinstance(call, interception.Read) and os.fsdecode(call.path) == str(source):
                read_while_blocked.append(entered.is_set() and not released.is_set())

        def worker() -> None:
            entered.wait()
            try:
                source.read_text()
            finally:
                released.set()

        thread = threading.Thread(target=worker, daemon=True)
        with (
            interception.listening({interception.Probe}, blocking),
            interception.listening({interception.Read}, note_the_read),
        ):
            thread.start()
            os.path.exists(tmp_path)
            thread.join()
        assert read_while_blocked == [True]


def test_a_wrapped_os_stat_keeps_its_capabilities(tmp_path: Path) -> None:
    recorded: Recorded = []
    with interception.listening({interception.Stat}, _recorder(recorded)):
        os.stat(tmp_path)
        assert os.stat in os.supports_follow_symlinks
        assert os.stat in os.supports_dir_fd
    assert [call for call, _ in recorded if isinstance(call, interception.Stat) and call.path == tmp_path] == [
        interception.Stat(tmp_path),
    ]


class TestConnectEndpoint:
    def test_a_bytes_loopback_host_decodes(self) -> None:
        connect = interception.Connect(socket.AF_INET, (b'127.0.0.1', 80))
        assert connect.endpoint == ('127.0.0.1', 80)
        assert connect.is_loopback

    def test_an_ipv4_mapped_loopback_is_its_ipv4_endpoint(self) -> None:
        connect = interception.Connect(socket.AF_INET6, ('::ffff:127.0.0.1', 80, 0, 0))
        assert connect.endpoint == ('127.0.0.1', 80)
        assert connect.is_loopback

    def test_a_routable_host_is_not_loopback(self) -> None:
        assert not interception.Connect(socket.AF_INET, ('192.0.2.1', 80)).is_loopback

    def test_a_unix_socket_has_no_endpoint(self) -> None:
        assert interception.Connect(socket.AF_UNIX, '/run/x.sock').endpoint is None


class TestSourceLines:
    def test_linecache_is_its_own_kind_with_an_unfiltered_filename(self, tmp_path: Path) -> None:
        source = tmp_path / 'module.py'
        source.write_text('x = 1\n')
        lines: Recorded = []
        reads: Recorded = []
        with (
            interception.listening({interception.SourceLines}, _recorder(lines)),
            interception.listening({interception.Read}, _recorder(reads)),
        ):
            linecache.getlines(str(source))
            linecache.getlines('<string>')
        assert [call for call, _ in lines] == [
            interception.SourceLines(filename=str(source)), interception.SourceLines(filename='<string>'),
        ]
        assert [call for call, _ in reads
                if isinstance(call, interception.Read) and os.fsdecode(call.path) in (str(source), '<string>')] == []


def _code(function: object) -> CodeType:
    """The code of the Python function now bound where a builtin entry point was."""
    code = getattr(function, '__code__', None)
    assert isinstance(code, CodeType), function
    return code


def _guarding_wrapper(original: Callable[..., object]) -> Callable[..., object]:
    def guarded(*args: object, **kwargs: object) -> object:
        return original(*args, **kwargs)
    return guarded


class TestEntryPointWrappers:
    def test_the_wrapper_the_layer_installed_is_an_entry_point_wrapper(self) -> None:
        with interception.listening({interception.Listing}, _recorder([])):
            assert interception.is_entry_point_wrapper(_code(os.listdir))

    async def test_a_coroutine_entry_points_wrapper_is_one_too(self) -> None:
        with interception.listening({interception.Sleep}, _recorder([])):
            assert interception.is_entry_point_wrapper(_code(asyncio.sleep))

    def test_a_declared_wrapper_is_returned_unchanged_and_declared(self) -> None:
        wrapper = _guarding_wrapper(print)

        assert interception.entry_point_wrapper(wrapper) is wrapper
        assert interception.is_entry_point_wrapper(wrapper.__code__)

    def test_the_declaration_covers_every_closure_of_the_same_def(self) -> None:
        interception.entry_point_wrapper(_guarding_wrapper(print))

        assert interception.is_entry_point_wrapper(_guarding_wrapper(len).__code__)

    def test_an_undeclared_function_is_not_a_wrapper(self) -> None:
        def undeclared() -> None:
            pass

        assert not interception.is_entry_point_wrapper(undeclared.__code__)
