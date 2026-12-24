"""A fake cgroupfs for the agent cgroup tests: an orchestrator service split into daemon/ and agent children.

Plain tmp directories stand in for cgroupfs. ``seed_attempt`` writes the
kernel-format counter files an attempt's child would expose. A plain directory
holding those files is not removable by ``os.rmdir`` (cgroupfs's control files
are), so ``remove_tree`` is the ``remove_child`` these tests inject.
"""

from __future__ import annotations

import shutil
from pathlib import Path, PurePosixPath

from shared.cgroup_slice import DAEMON_SUBGROUP, project_slice_name

SUBTREE_CONTROL = 'cgroup.subtree_control'


def split_service_tree(
    root: Path,
    project_id: str = 'test',
    service: str = 'orchestrator-test.service',
    controllers: str = 'cpu memory pids',
    *,
    slices: tuple[str, ...] | None = None,
) -> tuple[Path, str]:
    """Build ``<root>/<slices>/<service>/daemon`` and return (service_dir, the daemon's own cgroup path).

    *slices* defaults to ``df.slice`` and the project's slice.
    """
    parents = slices if slices is not None else ('df.slice', project_slice_name(project_id))
    own = PurePosixPath('/', *parents, service, DAEMON_SUBGROUP)
    service_dir = root.joinpath(*own.parent.parts[1:])
    (service_dir / DAEMON_SUBGROUP).mkdir(parents=True)
    (service_dir / 'cgroup.controllers').write_text(f'{controllers}\n')
    (service_dir / SUBTREE_CONTROL).write_text('')
    return service_dir, str(own)


def _pressure(some: int, full: int) -> str:
    return (
        f'some avg10=0.00 avg60=0.00 avg300=0.00 total={some}\n'
        f'full avg10=0.00 avg60=0.00 avg300=0.00 total={full}\n'
    )


def seed_attempt(child: Path, cpu_usec: int, memory_peak: int, populated: bool) -> None:
    """Write an attempt child's counters and its ``cgroup.events`` into *child*."""
    child.mkdir(parents=True, exist_ok=True)
    (child / 'cpu.stat').write_text(f'usage_usec {cpu_usec}\nuser_usec {cpu_usec}\nsystem_usec 0\n')
    (child / 'memory.peak').write_text(f'{memory_peak}\n')
    (child / 'cpu.pressure').write_text(_pressure(11, 12))
    (child / 'memory.pressure').write_text(_pressure(13, 14))
    (child / 'io.pressure').write_text(_pressure(15, 16))
    set_populated(child, populated)


def set_populated(child: Path, populated: bool) -> None:
    """Write *child*'s ``cgroup.events`` as the kernel reports it."""
    (child / 'cgroup.events').write_text(f'populated {int(populated)}\nfrozen 0\n')


def remove_tree(path: Path) -> None:
    shutil.rmtree(path)
