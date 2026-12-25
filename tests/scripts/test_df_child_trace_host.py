"""The child tracer (``df_child_trace``) against the real strace and a shim compiled on this host,
through the test observer (``df_test_observer``): rows 32 and 34, the record half of row 33 and
the fire-and-forget shape of leaf O5 of plans/verify-result-cache-prd-a7-per-test.md.

Each case runs a nested pytest session whose conftest arms the observer with the resolved
tracer and writes an observation file, then reads that file back. A host with no C compiler or
with ptrace refused FAILS here, naming why: it never skips, so the check that these tests ran
(scripts/check_lane_entry_green.py) cannot be satisfied by a host that could not run them.
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path, PurePosixPath

import pytest
from nested_pytest_session import run_nested_pytest

import df_child_trace
from df_access_classes import PathAccess, PathAccessKind, Row
from df_observation_file import (
    ChildObservation,
    ChildRoute,
    ChildTrace,
    TestObservation,
    read_observation_dir,
)

pytestmark = pytest.mark.host

#: How long an inner test waits on a child it expects to return at once before calling it hung.
HANG_BREAKER_SECONDS = 60

_CONFTEST = '''\
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

import df_child_trace
import df_test_observer


def pytest_configure(config):
    for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
        subprocess.run(command, cwd=ROOT, check=True, capture_output=True)
    df_test_observer.arm(
        config, ROOT, observations=Path({observations!r}), tracer=df_child_trace.resolve(Path({shim!r})),
    )
'''


@pytest.fixture(scope='module')
def shim(tmp_path_factory: pytest.TempPathFactory) -> Path:
    built = df_child_trace.build_shim(tmp_path_factory.mktemp('shim'))
    assert isinstance(built, df_child_trace.BuiltShim), f'the shim did not build here: {built}'
    resolved = df_child_trace.resolve(built.path)
    assert isinstance(resolved, df_child_trace.Tracer), f'no tracer on this host: {resolved}'
    return built.path


def _observed(
    tmp_path: Path, shim: Path, files: Mapping[str, str],
) -> tuple[subprocess.CompletedProcess[str], Path, dict[str, TestObservation]]:
    """Runs the nested session over *files*; returns its result, its root and its tests by node id."""
    root = tmp_path / 'tree'
    observations = tmp_path / 'observations'
    observations.mkdir()
    conftest = _CONFTEST.format(observations=str(observations), shim=str(shim))
    result = run_nested_pytest(root, {'conftest.py': conftest, **files})
    [observed] = read_observation_dir(observations)
    assert observed.header.tracer_failure is None, observed.header
    return result, root.resolve(), {test.nodeid: test for test in observed.tests}


def _passed(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 0, result.stdout + result.stderr


def _with_command(children: tuple[ChildObservation, ...], command: tuple[str, ...]) -> ChildObservation:
    found = [child for child in children if child.command == command]
    assert len(found) == 1, (command, children)
    return found[0]


def test_row_32_a_script_run_through_sh_is_traced_reading_its_tracked_files(tmp_path: Path, shim: Path) -> None:
    test = 'import subprocess\n\n\ndef test_runs_the_script():\n    subprocess.run(["sh", "run.sh"], check=True)\n'
    result, root, tests = _observed(
        tmp_path, shim, {'run.sh': 'cat data.txt\n', 'data.txt': 'the data\n', 'test_inner.py': test},
    )
    _passed(result)
    child = _with_command(tests['test_inner.py::test_runs_the_script'].children, ('sh', 'run.sh'))
    assert (child.route, child.trace, child.reason) == (ChildRoute.SUBPROCESS, ChildTrace.FINAL, None)
    rows = {access.access: access.row for access in child.accesses}
    for name in ('run.sh', 'data.txt'):
        read = PathAccess(PurePosixPath(root / name), PathAccessKind.READ, True)
        assert rows.get(read) is Row.TRACKED_FILE, (read, child.accesses)


_SEMANTICS_TEST = '''\
import signal
import subprocess

import pytest


def test_the_childs_semantics_hold_under_the_tracer():
    args = ['sh', '-c', 'exit 7']
    exits = subprocess.Popen(args)
    assert exits.args == args
    assert exits.wait() == 7
    sleeper = subprocess.Popen(['sleep', '30'])
    sleeper.send_signal(signal.SIGTERM)
    assert sleeper.wait() == -signal.SIGTERM
    with pytest.raises(subprocess.TimeoutExpired):
        subprocess.run(['sleep', '31'], timeout=0.5)
'''


@pytest.mark.timing(reason='row 34: TimeoutExpired reaches the test under the tracer')
def test_row_34_exit_status_signals_and_timeouts_reach_the_test_unchanged(tmp_path: Path, shim: Path) -> None:
    result, _, tests = _observed(tmp_path, shim, {'test_inner.py': _SEMANTICS_TEST})
    _passed(result)
    children = tests['test_inner.py::test_the_childs_semantics_hold_under_the_tracer'].children
    for command in (('sh', '-c', 'exit 7'), ('sleep', '30'), ('sleep', '31')):
        child = _with_command(children, command)
        assert child.route is ChildRoute.SUBPROCESS, child
        assert child.trace is not ChildTrace.UNTRACED, child


_EXEC_FAILURE_TEST = r'''
import errno
import subprocess

import pytest


def _executable(path, text):
    path.parent.mkdir(exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


def test_a_child_that_cannot_exec_fails_as_it_would_have(tmp_path):
    broken = _executable(tmp_path / 'broken.sh', '#!/nonexistent/interpreter\n')
    plain = _executable(tmp_path / 'plain.exe', 'echo hi\n')
    _executable(tmp_path / 'bin1' / 'prog', '#!/nonexistent/interpreter\n')
    _executable(tmp_path / 'bin2' / 'prog', '#!/bin/sh\necho good\n')
    with pytest.raises(FileNotFoundError):
        subprocess.run([str(broken)])
    with pytest.raises(OSError) as raised:
        subprocess.run([str(plain)])
    assert raised.value.errno == errno.ENOEXEC
    found = subprocess.run(['prog'], env={'PATH': f"{tmp_path / 'bin1'}:{tmp_path / 'bin2'}"}, capture_output=True)
    assert (found.returncode, found.stdout) == (0, b'good\n')
'''


def _named(children: tuple[ChildObservation, ...], name: str) -> ChildObservation:
    found = [child for child in children if PurePosixPath(child.command[0]).name == name]
    assert len(found) == 1, (name, children)
    return found[0]


def test_row_34_a_child_that_cannot_exec_runs_untraced_and_a_later_path_candidate_is_traced(
    tmp_path: Path, shim: Path,
) -> None:
    result, _, tests = _observed(tmp_path, shim, {'test_inner.py': _EXEC_FAILURE_TEST})
    _passed(result)
    children = tests['test_inner.py::test_a_child_that_cannot_exec_fails_as_it_would_have'].children
    broken = _named(children, 'broken.sh')
    assert (broken.trace, broken.reason) == (ChildTrace.UNTRACED, df_child_trace.NO_CANDIDATE), broken
    plain = _named(children, 'plain.exe')
    assert plain.trace is ChildTrace.UNTRACED and plain.command[0] in (plain.reason or ''), plain
    found = _with_command(children, ('prog',))
    assert found.route is ChildRoute.SUBPROCESS and found.trace is not ChildTrace.UNTRACED, found


def test_row_33_a_child_still_running_when_its_test_ends_is_not_final(tmp_path: Path, shim: Path) -> None:
    fifo = tmp_path / 'blocks.fifo'
    os.mkfifo(fifo)
    pidfile = tmp_path / 'child.pid'
    test = (
        'import subprocess\n\n\n'
        'def test_leaves_its_child_running():\n'
        f'    child = subprocess.Popen(["cat", {str(fifo)!r}], stdin=subprocess.DEVNULL,\n'
        '                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n'
        f'    with open({str(pidfile)!r}, "w") as handle:\n'
        '        handle.write(str(child.pid))\n'
    )
    try:
        result, _, tests = _observed(tmp_path, shim, {'test_inner.py': test})
        _passed(result)
        child = _with_command(tests['test_inner.py::test_leaves_its_child_running'].children, ('cat', str(fifo)))
        assert (child.route, child.trace) == (ChildRoute.SUBPROCESS, ChildTrace.NOT_FINAL), child
    finally:
        if pidfile.exists():
            os.kill(int(pidfile.read_text(encoding='utf-8')), signal.SIGKILL)


@pytest.mark.timing(reason="the inner test's hang breaker: communicate() must return before it")
def test_a_fire_and_forget_grandchild_does_not_hold_the_tests_pipes(tmp_path: Path, shim: Path) -> None:
    fifo = tmp_path / 'blocks.fifo'
    os.mkfifo(fifo)
    done = tmp_path / 'grandchild.done'
    detached = f"cat {fifo} > /dev/null; touch {done}"
    starter = f"setsid sh -c '{detached}' < /dev/null > /dev/null 2>&1 &"
    test = (
        'import os\nimport subprocess\n\nimport pytest\n\n\n'
        'def test_communicate_returns_while_the_grandchild_blocks():\n'
        f'    child = subprocess.Popen(["sh", "-c", {starter!r}], stdout=subprocess.PIPE, stderr=subprocess.PIPE)\n'
        '    try:\n'
        '        try:\n'
        f'            child.communicate(timeout={HANG_BREAKER_SECONDS})\n'
        '        except subprocess.TimeoutExpired:\n'
        '            child.kill()\n'
        '            pytest.fail("the tracer held the test\'s pipes")\n'
        f'        assert not os.path.exists({str(done)!r})\n'
        '    finally:\n'
        f'        with open({str(fifo)!r}, "w") as release:\n'
        '            release.write("go")\n'
    )
    result, _, tests = _observed(tmp_path, shim, {'test_inner.py': test})
    _passed(result)
    children = tests['test_inner.py::test_communicate_returns_while_the_grandchild_blocks'].children
    child = _with_command(children, ('sh', '-c', starter))
    assert child.trace is not ChildTrace.UNTRACED, child


def test_the_build_command_prints_the_path_build_shim_returns(tmp_path: Path) -> None:
    built = df_child_trace.build_shim(tmp_path)
    assert isinstance(built, df_child_trace.BuiltShim), f'the shim did not build here: {built}'
    printed = subprocess.run(
        [sys.executable, str(Path(df_child_trace.__file__)), '--build-shim', str(tmp_path)],
        capture_output=True, text=True, check=False,
    )
    assert (printed.returncode, printed.stdout) == (0, f'{built.path}\n'), printed.stderr


def test_a_cpu_report_gives_the_tracers_own_cpu_and_never_reaches_the_traced_program(tmp_path: Path, shim: Path) -> None:
    tracer = df_child_trace.resolve(shim)
    assert isinstance(tracer, df_child_trace.Tracer), tracer
    trace = df_child_trace.TracePaths(tmp_path / 'loop.st', tmp_path / 'loop.st.lock')
    report = tmp_path / 'tracer.cpu'
    loop = b'i=0; while [ $i -lt 3000 ]; do i=$((i+1)); : > /dev/null; done; env'
    argv, added = df_child_trace.strace_command(tracer, trace, [b'/bin/sh', b'-c', loop], preload=None,
                                                cpu_report=report)

    completed = subprocess.run(argv, env={**os.environb, **added}, capture_output=True, check=False,
                               timeout=HANG_BREAKER_SECONDS)
    child = df_child_trace.StartedChild(('/bin/sh',), trace, PurePosixPath(tmp_path), None)
    finished = df_child_trace.finish(child, deadline=time.monotonic() + HANG_BREAKER_SECONDS)

    assert completed.returncode == 0, completed.stderr
    assert finished.trace is ChildTrace.FINAL, finished
    names = {line.partition(b'=')[0] for line in completed.stdout.splitlines()}
    assert df_child_trace.CPU_ENV.encode() not in names
    assert df_child_trace.LOCK_ENV.encode() not in names
    cpu = df_child_trace.read_tracer_cpu(report)
    assert cpu is not None and cpu > 0, report.read_bytes() if report.exists() else 'no report'
