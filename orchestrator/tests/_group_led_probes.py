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

from shared.proc_group import LeaderPidfd, open_leader_pidfd, sigkill_process_group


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

    When the block exits, every probe's group is SIGKILLed, then its leader is
    reaped and its pipes are closed unread, so a descendant that left the group
    and still holds them cannot hold the exit.

    Each leader's pidfd is held from spawn and names its group rather than the
    group's recyclable number, so the kill reaches the group even when the
    block already reaped the leader (``poll()``, ``wait()``, ``communicate()``).
    Where no pidfd can be held, or the kernel cannot signal a group through one,
    only a group whose leader is still unreaped is killed.

    A group rather than a session, for the reason
    ``tests/scripts/process_group_run.py``'s module docstring gives.
    """
    probes: dict[str, subprocess.Popen[str]] = {}
    leader_pidfds: dict[str, LeaderPidfd | None] = {}
    with contextlib.ExitStack() as held_pidfds:
        try:
            for name, command in commands.items():
                probes[name] = subprocess.Popen(
                    list(command.argv),
                    cwd=command.cwd, env=dict(env), stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, process_group=0,
                )
                leader_pidfds[name] = held_pidfds.enter_context(open_leader_pidfd(probes[name]))
            yield probes
        finally:
            for name, probe in probes.items():
                sigkill_process_group(probe, probe.pid, leader_pidfd=leader_pidfds.get(name))
                probe.wait()
                for stream in (probe.stdout, probe.stderr):
                    if stream is not None:
                        stream.close()
