"""Run ``node --test`` with every bound a leaking or hung JS test needs.

Why a data limit stands beside the V8 heap cap:
test_node_suite.py::test_off_heap_growth_passes_the_heap_cap_and_stops_at_the_data_limit.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from shared.proc_group import open_leader_pidfd, sigkill_process_group


@dataclass(frozen=True)
class NodeBounds:
    """The limits one ``node --test`` run is held to."""

    deadline_s: float
    """Wall clock for the whole run."""
    file_timeout_s: float
    """node's ``--test-timeout``: caps each file's total run as well as each test."""
    heap_mib: int
    """``--max-old-space-size`` for every node process, through NODE_OPTIONS."""
    data_limit_mib: int
    """Per-process RLIMIT_DATA, inherited by every per-file child."""


SUITE_BOUNDS = NodeBounds(deadline_s=390, file_timeout_s=300, heap_mib=2048, data_limit_mib=4096)
PYTEST_TIMEOUT_S = int(SUITE_BOUNDS.deadline_s) + 30

# How long to drain the pipes after the deadline's group kill: a descendant that
# escaped the group with setsid and still holds them cannot hang the run.
_DRAIN_S = 10


@dataclass(frozen=True)
class NodeTestRun:
    """What one bounded ``node --test`` run produced."""

    returncode: int
    stdout: str
    stderr: str
    timed_out: bool
    deadline_s: float

    def report(self) -> str:
        header = f'killed at its {self.deadline_s:g}s deadline' if self.timed_out else f'exited {self.returncode}'
        return f'node --test {header}\n--- stdout ---\n{self.stdout}\n--- stderr ---\n{self.stderr}'


def _argv(node: str, files: Sequence[str | Path], bounds: NodeBounds) -> list[str]:
    """``node --test`` behind a ``/bin/sh`` prefix that sets RLIMIT_DATA (dash's ``ulimit -d`` takes KiB).

    The shell sets the limit rather than ``preexec_fn``, which is unsafe in a
    threaded parent (shared/src/shared/testing_sqlite_spill.py::_WRITE_LIMIT_PREFIX).
    """
    return [
        '/bin/sh', '-c', f'ulimit -d {bounds.data_limit_mib * 1024} && exec "$@"', 'sh',
        node, '--test', '--test-reporter=tap', f'--test-timeout={int(bounds.file_timeout_s * 1000)}',
        *map(str, files),
    ]


def _env(env: Mapping[str, str] | None, bounds: NodeBounds) -> dict[str, str]:
    """os.environ plus *env*, with the heap cap appended to any inherited NODE_OPTIONS."""
    merged = {**os.environ, **(env or {})}
    merged['NODE_OPTIONS'] = f"{merged.get('NODE_OPTIONS', '')} --max-old-space-size={bounds.heap_mib}".strip()
    return merged


def run_node_tests(
    node: str,
    files: Sequence[str | Path],
    *,
    cwd: Path,
    env: Mapping[str, str] | None = None,
    bounds: NodeBounds = SUITE_BOUNDS,
) -> NodeTestRun:
    """Run ``node --test`` over *files* in *cwd* under *bounds*, TAP output captured.

    However the run ends (exit, deadline, or an exception raised mid-wait such
    as pytest-timeout's), its whole process group is SIGKILLed on the way out,
    per-file children included, through a leader pidfd held from spawn.
    """
    proc = subprocess.Popen(
        _argv(node, files, bounds),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=cwd,
        env=_env(env, bounds),
        start_new_session=True,
    )
    with open_leader_pidfd(proc) as leader_pidfd:
        try:
            stdout, stderr = proc.communicate(timeout=bounds.deadline_s)
            timed_out = False
        except subprocess.TimeoutExpired:
            sigkill_process_group(proc, proc.pid, leader_pidfd=leader_pidfd)
            stdout, stderr = proc.communicate(timeout=_DRAIN_S)
            timed_out = True
        finally:
            sigkill_process_group(proc, proc.pid, leader_pidfd=leader_pidfd)
            if proc.returncode is None:
                proc.wait()
    return NodeTestRun(
        returncode=proc.returncode, stdout=stdout, stderr=stderr, timed_out=timed_out, deadline_s=bounds.deadline_s,
    )
