"""Run several probe commands at once, and clean up every one however the block exits.

A probe's output is read inside the block. The context manager owns only the
start and the cleanup, so a caller can start slow commands concurrently and
pay for the slowest one rather than their sum.
"""

from __future__ import annotations

import contextlib
import subprocess
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from shared.proc_group import sigkill_process_group


@dataclass(frozen=True)
class ProbeCommand:
    """One command to start, and the directory it runs in."""

    argv: tuple[str, ...]
    cwd: Path


@contextlib.contextmanager
def group_led_probes(
    commands: Mapping[str, ProbeCommand], *, env: Mapping[str, str],
) -> Iterator[dict[str, subprocess.Popen[str]]]:
    """Start every command as the leader of its own process group, and yield the running probes by name.

    When the block exits, each group whose leader is still unreaped is
    SIGKILLed before that leader is reaped, because only an unreaped leader
    keeps the group's id from being recycled. Testing ``returncode`` rather
    than calling ``poll()`` is what keeps that order. The pipes are then closed
    unread, so a descendant that left the group and still holds them cannot
    hold the exit.

    A group rather than a session, for the reason
    ``tests/scripts/process_group_run.py``'s module docstring gives.
    """
    probes: dict[str, subprocess.Popen[str]] = {}
    try:
        for name, command in commands.items():
            probes[name] = subprocess.Popen(
                list(command.argv),
                cwd=command.cwd, env=dict(env), stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, process_group=0,
            )
        yield probes
    finally:
        for probe in probes.values():
            if probe.returncode is None:
                sigkill_process_group(probe, probe.pid)
            probe.wait()
            for stream in (probe.stdout, probe.stderr):
                if stream is not None:
                    stream.close()
