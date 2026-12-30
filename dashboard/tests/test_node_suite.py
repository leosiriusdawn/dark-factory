"""The bounded ``node --test`` runner in ``_node_suite``, exercised against real node.

Each fixture under ``fixtures/node_suite/`` misbehaves in one way a leaking or
hung JS test can, and self-limits, so a dropped bound costs the host little.
"""

from __future__ import annotations

import contextlib
import os
import re
import resource
import signal
import subprocess
import sys
import threading
from pathlib import Path

import pytest
from _dashboard_helpers import node_path
from _node_suite import NodeBounds, run_node_tests
from df_pytest_isolation import wait_pid_gone
from shared.proc_group import pid_running

_FIXTURES = Path(__file__).parent / 'fixtures' / 'node_suite'


def _read_pid(pid_file: Path) -> int | None:
    try:
        return int(pid_file.read_text())
    except (FileNotFoundError, ValueError):
        return None


def _kill_if_running(pid: int | None) -> None:
    if pid is not None and pid_running(pid):
        os.kill(pid, signal.SIGKILL)


@pytest.mark.large
def test_each_per_file_child_runs_under_the_heap_cap_and_the_data_limit() -> None:
    bounds = NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=256, data_limit_mib=1024)

    run = run_node_tests(node_path(), [_FIXTURES / 'reports_bounds.mjs'], cwd=_FIXTURES, bounds=bounds)

    output = run.stdout + run.stderr
    assert run.returncode == 0, output
    assert not run.timed_out, output
    heap = re.search(r'HEAP_LIMIT_MIB (\d+)', output)
    data = re.search(r'DATA_LIMIT_BYTES (\S+)', output)
    assert heap is not None and data is not None, output
    # V8 adds the young generation on top of --max-old-space-size (200 gave 248).
    assert 256 <= int(heap.group(1)) < 512, output
    assert data.group(1) == str(1024 * 2**20), output


@pytest.mark.large
@pytest.mark.timing(reason='the per-file --test-timeout is the behaviour under test')
def test_a_spinning_file_is_killed_at_the_per_file_timeout_and_named(tmp_path: Path) -> None:
    pid_file = tmp_path / 'spinner.pid'
    bounds = NodeBounds(deadline_s=120, file_timeout_s=8, heap_mib=256, data_limit_mib=1024)
    pid = None
    try:
        run = run_node_tests(
            node_path(),
            [_FIXTURES / 'spins.mjs'],
            cwd=_FIXTURES,
            env={'NODE_SUITE_PID_FILE': str(pid_file)},
            bounds=bounds,
        )
        pid = _read_pid(pid_file)

        output = run.stdout + run.stderr
        assert run.returncode != 0, output
        assert not run.timed_out, output
        assert 'test timed out after 8000ms' in output, output
        assert 'spins.mjs' in output, output
        assert pid is not None, f'the spinner never recorded its pid\n{output}'
        assert wait_pid_gone(pid, timeout=5.0), f'spinner pid {pid} survived the run'
    finally:
        _kill_if_running(pid if pid is not None else _read_pid(pid_file))


@pytest.mark.large
def test_unbounded_heap_growth_dies_of_a_heap_out_of_memory() -> None:
    bounds = NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=128, data_limit_mib=1024)

    run = run_node_tests(node_path(), [_FIXTURES / 'grows_heap.mjs'], cwd=_FIXTURES, bounds=bounds)

    output = run.stdout + run.stderr
    assert run.returncode != 0, output
    assert 'JavaScript heap out of memory' in output, output
    assert 'ESCAPED' not in output, output


@pytest.mark.large
def test_off_heap_growth_passes_the_heap_cap_and_stops_at_the_data_limit() -> None:
    """A V8 heap cap alone lets off-heap growth through; the per-process data limit stops it.

    That is the class of the 2026-12-23 orphan that held 48 GB RSS: node's
    assert diff (internal/assert/myers_diff.js) clones an Int32Array per diff
    level, O(N²) bytes for an actual that inspects to N lines, all of it off
    the V8 heap. A failing assertion over a jsdom element, which inspects to
    tens of thousands of lines, grows that way past any heap cap.
    """
    files = [_FIXTURES / 'grows_off_heap.mjs']
    control_bounds = NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=128, data_limit_mib=16384)

    bounded = run_node_tests(
        node_path(), files, cwd=_FIXTURES,
        bounds=NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=128, data_limit_mib=512),
    )

    bounded_output = bounded.stdout + bounded.stderr
    assert bounded.returncode != 0, bounded_output
    assert 'Array buffer allocation failed' in bounded_output, bounded_output
    assert 'ESCAPED' not in bounded_output, bounded_output
    inherited_hard = resource.getrlimit(resource.RLIMIT_DATA)[1]
    if inherited_hard != resource.RLIM_INFINITY and inherited_hard < control_bounds.data_limit_mib * 2**20:
        pytest.skip(
            f'the inherited hard RLIMIT_DATA of {inherited_hard} bytes is below the control run\'s '
            f'{control_bounds.data_limit_mib} MiB, so the control cannot show the growth escaping a heap cap',
        )
    control = run_node_tests(node_path(), files, cwd=_FIXTURES, bounds=control_bounds)
    control_output = control.stdout + control.stderr
    assert 'ESCAPED the data limit' in control_output, control_output


_CLAMP_PROBE = """
import resource, sys
from pathlib import Path
from _node_suite import NodeBounds, run_node_tests

node, fixture, hard = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])
resource.setrlimit(resource.RLIMIT_DATA, (hard, hard))
run = run_node_tests(
    node, [fixture], cwd=fixture.parent,
    bounds=NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=256, data_limit_mib=4096),
)
print(run.report())
"""


@pytest.mark.large
def test_a_tighter_inherited_hard_data_limit_is_kept_rather_than_failing_the_run() -> None:
    """``ulimit -d`` sets the hard limit too, so asking past an inherited hard limit would stop node starting."""
    inherited_hard = 2048 * 2**20

    probe = subprocess.run(
        [sys.executable, '-c', _CLAMP_PROBE, node_path(), str(_FIXTURES / 'reports_bounds.mjs'), str(inherited_hard)],
        capture_output=True, text=True, cwd=Path(__file__).parent, check=False,
        env={**os.environ, 'PYTHONPATH': os.pathsep.join([str(Path(__file__).parent), *sys.path])},
    )

    output = probe.stdout + probe.stderr
    assert probe.returncode == 0, output
    assert 'node --test exited 0' in output, output
    assert f'DATA_LIMIT_BYTES {inherited_hard}' in output, output


@pytest.mark.large
@pytest.mark.timing(reason='a run outliving its wall-clock deadline is the behaviour under test')
def test_a_run_past_its_deadline_is_group_killed_and_leaves_no_per_file_child(tmp_path: Path) -> None:
    """The per-file timeout outlasts the deadline, so only the deadline can stop the spinner.

    The spinner is a per-file child of ``node --test``: the process
    ``subprocess.run``'s own timeout kill never reaches.
    """
    pid_file = tmp_path / 'spinner.pid'
    bounds = NodeBounds(deadline_s=15, file_timeout_s=600, heap_mib=256, data_limit_mib=1024)
    pid = None
    try:
        run = run_node_tests(
            node_path(),
            [_FIXTURES / 'spins.mjs'],
            cwd=_FIXTURES,
            env={'NODE_SUITE_PID_FILE': str(pid_file)},
            bounds=bounds,
        )
        pid = _read_pid(pid_file)

        assert run.timed_out, run.report()
        assert pid is not None, f'the spinner never recorded its pid\n{run.report()}'
        assert wait_pid_gone(pid, timeout=5.0), f'spinner pid {pid} outlived the run\'s deadline'
    finally:
        _kill_if_running(pid if pid is not None else _read_pid(pid_file))


class _Interrupted(Exception):
    """Raised by a signal handler inside the runner's wait, as pytest-timeout's signal method raises."""


@pytest.mark.large
@pytest.mark.timing(reason='a wait interrupted mid-run by a signal-raised exception is the behaviour under test')
def test_an_exception_raised_mid_run_still_kills_the_whole_group(tmp_path: Path) -> None:
    pid_fifo = tmp_path / 'spinner.pid'
    os.mkfifo(pid_fifo)
    bounds = NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=256, data_limit_mib=1024)
    spinner_pids: list[int] = []

    def _raise(signum: int, frame: object) -> None:
        raise _Interrupted

    def _signal_once_the_spinner_writes_its_pid() -> None:
        with open(pid_fifo) as fifo:
            written = fifo.read()
        if written:
            spinner_pids.append(int(written))
            os.kill(os.getpid(), signal.SIGUSR1)

    previous = signal.signal(signal.SIGUSR1, _raise)
    try:
        threading.Thread(target=_signal_once_the_spinner_writes_its_pid, daemon=True).start()
        with pytest.raises(_Interrupted):
            run_node_tests(
                node_path(),
                [_FIXTURES / 'spins.mjs'],
                cwd=_FIXTURES,
                env={'NODE_SUITE_PID_FILE': str(pid_fifo)},
                bounds=bounds,
            )

        assert spinner_pids, 'the spinner never recorded its pid'
        assert wait_pid_gone(spinner_pids[0], timeout=5.0), (
            f'spinner pid {spinner_pids[0]} outlived an exception raised mid-run'
        )
    finally:
        signal.signal(signal.SIGUSR1, previous)
        _release_a_blocked_reader(pid_fifo)
        _kill_if_running(spinner_pids[0] if spinner_pids else None)


def _release_a_blocked_reader(fifo: Path) -> None:
    """Open and close *fifo* for writing, so a reader still blocked in ``open`` sees EOF and ends."""
    with contextlib.suppress(OSError):
        os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))


_ESCAPEE_NODE = """#!/bin/sh
echo started
setsid sleep 120 &
echo $! > "$ESCAPEE_PID_FILE"
exec sleep 600
"""


@pytest.mark.large
@pytest.mark.timing(reason='a deadline whose pipe drain never ends is the behaviour under test')
def test_a_deadline_whose_drain_is_held_open_still_returns_the_partial_output(tmp_path: Path) -> None:
    """A descendant that escaped the group with setsid keeps the pipes open past the group kill.

    The stand-in for node exits only to the kill; its setsid ``sleep`` holds
    stdout, so the drain after the deadline cannot reach EOF.
    """
    fake_node = tmp_path / 'node'
    fake_node.write_text(_ESCAPEE_NODE)
    fake_node.chmod(0o755)
    escapee_pid_file = tmp_path / 'escapee.pid'
    bounds = NodeBounds(deadline_s=2, file_timeout_s=600, heap_mib=256, data_limit_mib=1024)
    try:
        run = run_node_tests(
            str(fake_node), [], cwd=tmp_path, env={'ESCAPEE_PID_FILE': str(escapee_pid_file)}, bounds=bounds,
        )

        assert run.timed_out, run.report()
        assert 'started' in run.stdout, run.report()
    finally:
        _kill_if_running(_read_pid(escapee_pid_file))
