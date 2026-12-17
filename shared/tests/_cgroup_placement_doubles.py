"""Cgroup placement doubles shared by the runner and cap-retry placement suites.

``FakeCgroupPlacement`` implements ``shared.cgroup_placement.CgroupPlacement``
over plain tmp directories. Each ``before_spawn`` makes ``agent-<n>`` and seeds
it with kernel-format counter files, so a gate-cost test sees the real join
(the runner's ``/bin/sh`` prefix writes the pid into a regular
``cgroup.procs`` file there) and the real reader, with no cgroupfs.

``delegated_service_cgroup`` and ``DelegatedChildPlacement`` are the real
side, for ``host``-class tests only: a transient ``systemd-run --user``
service with ``Delegate=memory`` and ``DelegateSubgroup=holder`` (the PRD's
measured ``delegate_probe2.sh`` layout), and a placement making its children
there. Every refused step skips the test, naming the step.
"""

from __future__ import annotations

import contextlib
import subprocess
import uuid
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

from shared.cgroup_placement import (
    AttemptResources,
    CgroupCapture,
    SpawnPlacement,
    read_attempt_resources,
)

CGROUP_PROCS = 'cgroup.procs'


def _pressure(some: int, full: int) -> str:
    return (
        f'some avg10=0.00 avg60=0.00 avg300=0.00 total={some}\n'
        f'full avg10=0.00 avg60=0.00 avg300=0.00 total={full}\n'
    )


def seeded_cpu_usec(n: int) -> int:
    """The ``usage_usec`` the n-th child (from 1) is seeded with."""
    return 1000 * n


def seeded_memory_peak(n: int) -> int:
    """The ``memory.peak`` the n-th child (from 1) is seeded with."""
    return 1_000_000 * n


def seed_child(directory: Path, n: int) -> None:
    """Write the n-th child's kernel-format counter files into *directory*."""
    directory.mkdir(parents=True)
    (directory / 'cpu.stat').write_text(
        f'usage_usec {seeded_cpu_usec(n)}\nuser_usec {seeded_cpu_usec(n)}\nsystem_usec 0\n'
    )
    (directory / 'memory.peak').write_text(f'{seeded_memory_peak(n)}\n')
    (directory / 'cpu.pressure').write_text(_pressure(10 * n + 1, 10 * n + 2))
    (directory / 'memory.pressure').write_text(_pressure(10 * n + 3, 10 * n + 4))
    (directory / 'io.pressure').write_text(_pressure(10 * n + 5, 10 * n + 6))


def joined_pids(directory: Path) -> list[int]:
    """The pids the join prefix wrote into *directory*'s ``cgroup.procs``."""
    try:
        text = (directory / CGROUP_PROCS).read_text()
    except OSError:
        return []
    return [int(line) for line in text.split()]


class FakeCgroupPlacement:
    """A ``CgroupPlacement`` over plain tmp directories under *root*.

    *env* is handed to every spawn. *raise_before* / *raise_after* make the
    matching method raise; *after_returns* replaces ``after_attempt``'s return
    value (e.g. with a non-record); *cgroup_dir* replaces every placed
    directory, unseeded (e.g. an absolute path that does not exist).
    """

    def __init__(
        self,
        root: Path,
        *,
        env: Mapping[str, str] | None = None,
        raise_before: BaseException | None = None,
        raise_after: BaseException | None = None,
        after_returns: object = None,
        cgroup_dir: Path | None = None,
    ) -> None:
        self.root = root
        self.env = dict(env or {})
        self.raise_before = raise_before
        self.raise_after = raise_after
        self.after_returns = after_returns
        self.cgroup_dir = cgroup_dir
        self.placed: list[SpawnPlacement] = []
        self.after_calls: list[SpawnPlacement] = []
        self.readings: list[AttemptResources] = []
        self.joined: dict[Path, list[int]] = {}

    def before_spawn(self) -> SpawnPlacement:
        if self.raise_before is not None:
            raise self.raise_before
        if self.cgroup_dir is not None:
            directory = self.cgroup_dir
        else:
            directory = self.root / f'agent-{len(self.placed) + 1}'
            seed_child(directory, len(self.placed) + 1)
        placed = SpawnPlacement(cgroup_dir=directory, env=self.env)
        self.placed.append(placed)
        return placed

    def after_attempt(self, placed: SpawnPlacement) -> AttemptResources:
        self.after_calls.append(placed)
        self.joined[placed.cgroup_dir] = joined_pids(placed.cgroup_dir)
        if self.raise_after is not None:
            raise self.raise_after
        if self.after_returns is not None:
            return self.after_returns  # type: ignore[return-value]  # debt: ticket tkt_0RY8JHGQPQTW27HMPKKQM3FS0S
        reading = read_attempt_resources(placed.cgroup_dir, capture=CgroupCapture.EXIT)
        self.readings.append(reading)
        return reading


CGROUP_FS = Path('/sys/fs/cgroup')
_SYSTEMD_CALL_TIMEOUT_SECS = 15


def _systemd_step(step: str, argv: list[str]) -> str:
    """Run one systemd call; skip the test naming *step* if it fails in any way."""
    try:
        done = subprocess.run(
            argv, capture_output=True, text=True, timeout=_SYSTEMD_CALL_TIMEOUT_SECS,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        pytest.skip(f'{step} failed: {type(exc).__name__}: {exc}')
    if done.returncode != 0:
        pytest.skip(f'{step} exited {done.returncode}: {done.stderr.strip()!r}')
    return done.stdout


@contextlib.contextmanager
def delegated_service_cgroup() -> Iterator[Path]:
    """Yield the cgroup dir of a transient user service delegated the memory controller.

    Skips (naming the step) when the host cannot start the unit, name its
    cgroup, or enable ``+memory`` for its children: an agent shell under
    Landlock is refused that write. The unit is stopped at exit.
    """
    unit = f'dftest10461-{uuid.uuid4().hex[:12]}'
    started = False
    try:
        _systemd_step('systemd-run --user', [
            'systemd-run', '--user', '--quiet', '--collect', f'--unit={unit}',
            '-p', 'Delegate=memory', '-p', 'DelegateSubgroup=holder',
            '--', 'sleep', '300',
        ])
        started = True
        control_group = _systemd_step('systemctl --user show ControlGroup', [
            'systemctl', '--user', 'show', '-p', 'ControlGroup', '--value', f'{unit}.service',
        ]).strip()
        if not control_group:
            pytest.skip(f'systemctl --user show ControlGroup named no cgroup for {unit}')
        service_dir = CGROUP_FS / control_group.lstrip('/')
        try:
            (service_dir / 'cgroup.subtree_control').write_text('+memory')
        except OSError as exc:
            pytest.skip(f'writing +memory to {service_dir}/cgroup.subtree_control failed: {exc}')
        yield service_dir
    finally:
        if started:
            with contextlib.suppress(Exception):
                subprocess.run(
                    ['systemctl', '--user', 'stop', f'{unit}.service'],
                    capture_output=True, timeout=_SYSTEMD_CALL_TIMEOUT_SECS,
                )


class DelegatedChildPlacement:
    """A ``CgroupPlacement`` making ``agent-<n>`` children of a real delegated cgroup."""

    def __init__(self, service_dir: Path) -> None:
        self.service_dir = service_dir
        self.placed: list[SpawnPlacement] = []

    def before_spawn(self) -> SpawnPlacement:
        child = self.service_dir / f'agent-{len(self.placed) + 1}'
        try:
            child.mkdir()
        except OSError as exc:
            pytest.skip(f'mkdir of {child} failed: {exc}')
        placed = SpawnPlacement(cgroup_dir=child)
        self.placed.append(placed)
        return placed

    def after_attempt(self, placed: SpawnPlacement) -> AttemptResources:
        capture = CgroupCapture.LINGERING if joined_pids(placed.cgroup_dir) else CgroupCapture.EXIT
        reading = read_attempt_resources(placed.cgroup_dir, capture=capture)
        if capture is CgroupCapture.EXIT:
            placed.cgroup_dir.rmdir()
        return reading
