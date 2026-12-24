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


@dataclass(frozen=True)
class ProbeCommand:
    """One command to start, and the directory it runs in."""

    argv: tuple[str, ...]
    cwd: Path


@contextlib.contextmanager
def group_led_probes(
    commands: Mapping[str, ProbeCommand], *, env: Mapping[str, str],
) -> Iterator[dict[str, subprocess.Popen[str]]]:
    """Start every command, yield the running probes by name, and clean up each when the block exits."""
    probes: dict[str, subprocess.Popen[str]] = {}
    try:
        for name, command in commands.items():
            probes[name] = subprocess.Popen(
                list(command.argv),
                cwd=command.cwd, env=dict(env), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
        yield probes
    finally:
        for probe in probes.values():
            if probe.poll() is None:
                probe.kill()
            probe.communicate()
