"""The bounded ``node --test`` runner in ``_node_suite``, exercised against real node.

Each fixture under ``fixtures/node_suite/`` misbehaves in one way a leaking or
hung JS test can, and self-limits, so a dropped bound costs the host little.
"""

from __future__ import annotations

import os
import re
import signal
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
    bounds = NodeBounds(deadline_s=120, file_timeout_s=2, heap_mib=256, data_limit_mib=1024)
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
        assert 'test timed out after 2000ms' in output, output
        assert 'spins.mjs' in output, output
        assert pid is not None, f'the spinner never recorded its pid\n{output}'
        assert wait_pid_gone(pid, timeout=5.0), f'spinner pid {pid} outlived its per-file timeout'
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

    control = run_node_tests(
        node_path(), files, cwd=_FIXTURES,
        bounds=NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=128, data_limit_mib=16384),
    )
    bounded = run_node_tests(
        node_path(), files, cwd=_FIXTURES,
        bounds=NodeBounds(deadline_s=120, file_timeout_s=60, heap_mib=128, data_limit_mib=512),
    )

    control_output = control.stdout + control.stderr
    assert 'ESCAPED the data limit' in control_output, control_output
    bounded_output = bounded.stdout + bounded.stderr
    assert bounded.returncode != 0, bounded_output
    assert 'Array buffer allocation failed' in bounded_output, bounded_output
    assert 'ESCAPED' not in bounded_output, bounded_output
